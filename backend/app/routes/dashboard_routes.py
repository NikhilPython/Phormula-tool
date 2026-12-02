from flask import Blueprint, request, jsonify , send_file
from sqlalchemy import create_engine, MetaData, text, inspect
from sqlalchemy.orm import sessionmaker, scoped_session
from zoneinfo import ZoneInfo
from app.utils.token_utils import get_effective_user_id_from_token
from app.utils.dashboard_card_metrics import (
    add_cashflow_summary_fields,
    add_per_unit_fields,
    build_cashflow_card_metrics,
    calculate_card_delta,
    persist_per_unit_fields,
)
import jwt
import os
import base64
import re
import math
import logging
from datetime import datetime
import pandas as pd
from config import Config
SECRET_KEY = Config.SECRET_KEY

from app.models.user_models import User, CountryProfile, UserPnlColumnLayout
from app import db
from dotenv import load_dotenv
from datetime import datetime
from io import BytesIO


load_dotenv()
db_url = os.getenv('DATABASE_URL')
db_url1 = os.getenv('DATABASE_ADMIN_URL')
db_url_amazon = os.getenv('DATABASE_AMAZON_URL')



dashboard_bp = Blueprint('dashboard_bp', __name__)


@dashboard_bp.route('/pnl/column-layout', methods=['GET', 'PUT'])
def pnl_column_layout():
    """Read or save a user's shared P&L column arrangement for a marketplace."""
    auth_header = request.headers.get('Authorization', '')
    if not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    try:
        _, user_id, _ = get_effective_user_id_from_token(auth_header.split(' ', 1)[1])
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401
    except Exception:
        return jsonify({'error': 'Invalid token payload'}), 401

    surface = (request.args.get('surface') or '').strip().lower()
    country = (request.args.get('country') or '').strip().lower()
    if surface not in {'live_dashboard', 'historic_pnl', 'shared'}:
        return jsonify({'error': 'Invalid P&L layout surface'}), 400
    if not re.fullmatch(r'[a-z0-9_-]{2,16}', country):
        return jsonify({'error': 'Invalid country'}), 400

    try:
        # Live Dashboard and Historic P&L use the same column placement
        # preference so a layout saved in either view is shared across the tool.
        canonical_surface = 'shared'
        record = UserPnlColumnLayout.query.filter_by(
            user_id=user_id, surface=canonical_surface, country=country
        ).one_or_none()

        # Adopt existing per-surface preferences the first time the shared
        # preference is read. If both old records exist, the most recently
        # edited arrangement becomes the initial shared layout.
        if record is None:
            legacy_records = UserPnlColumnLayout.query.filter(
                UserPnlColumnLayout.user_id == user_id,
                UserPnlColumnLayout.surface.in_(['live_dashboard', 'historic_pnl']),
                UserPnlColumnLayout.country == country,
            ).all()
            if legacy_records:
                record = max(
                    legacy_records,
                    key=lambda item: item.updated_at.timestamp() if item.updated_at else float('-inf'),
                )
                record.surface = canonical_surface
                migrated_layout = {}
                for key in ('promotions', 'amazonFees'):
                    placement = (record.layout or {}).get(key)
                    if not isinstance(placement, dict) or not placement.get('stage'):
                        continue
                    stage = placement['stage']
                    if key == 'promotions' and stage == 'after_net_sales':
                        stage = 'in_net_sales'
                    elif key == 'amazonFees' and stage == 'after_cm1':
                        stage = 'before_cm1'
                    migrated_layout[key] = {'stage': stage}
                record.layout = migrated_layout
                db.session.commit()

        def shared_layout(source):
            result = {}
            for key in ('promotions', 'amazonFees'):
                placement = (source or {}).get(key)
                if not isinstance(placement, dict) or not placement.get('stage'):
                    continue
                stage = placement['stage']
                if key == 'promotions' and stage == 'after_net_sales':
                    stage = 'in_net_sales'
                elif key == 'amazonFees' and stage == 'after_cm1':
                    stage = 'before_cm1'
                result[key] = {'stage': stage}
            return result

        if request.method == 'GET':
            return jsonify({'layout': shared_layout(record.layout) if record else {}}), 200

        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return jsonify({'error': 'Layout must be an object'}), 400

        layout = shared_layout(record.layout) if record else {}
        allowed_stages = {
            'promotions': {'in_net_sales', 'after_net_sales', 'before_cm1', 'after_cm1', 'in_ads_spend'},
            'amazonFees': {'before_cm1', 'after_cm1', 'in_net_sales'},
        }
        for key, stage_values in allowed_stages.items():
            if key not in payload:
                continue
            placement = payload[key]
            if not isinstance(placement, dict):
                return jsonify({'error': f'{key} placement must be an object'}), 400
            stage = placement.get('stage')
            if stage not in stage_values:
                return jsonify({'error': f'Invalid {key} placement'}), 400
            # Anchor keys differ slightly between the two table components.
            # Persist the shared semantic placement only; each UI maps that
            # stage to its own local anchor when rendering.
            if key == 'promotions' and stage == 'after_net_sales':
                stage = 'in_net_sales'
            elif key == 'amazonFees' and stage == 'after_cm1':
                stage = 'before_cm1'
            layout[key] = {'stage': stage}

        if not any(key in payload for key in allowed_stages):
            return jsonify({'error': 'No supported P&L placements provided'}), 400

        if record:
            record.layout = layout
        else:
            db.session.add(UserPnlColumnLayout(
                user_id=user_id,
                surface=canonical_surface,
                country=country,
                layout=layout,
            ))
        db.session.commit()
        return jsonify({'layout': layout}), 200
    except Exception as exc:
        db.session.rollback()
        logging.exception('Could not load or save P&L column layout')
        return jsonify({'error': 'Could not save P&L column layout'}), 500


@dashboard_bp.route('/dashboard/card-deltas', methods=['POST'])
def dashboard_card_deltas():
    """Return backend-owned deltas for composite dashboard card values."""
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ', 1)[1]
    try:
        get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401
    except Exception:
        return jsonify({'error': 'Invalid token payload'}), 401

    payload = request.get_json(silent=True) or {}
    metrics = payload.get('metrics')
    if not isinstance(metrics, dict):
        return jsonify({'error': 'metrics must be an object'}), 400
    if len(metrics) > 50:
        return jsonify({'error': 'A maximum of 50 metrics is allowed'}), 400

    deltas = {}
    try:
        for key, metric in metrics.items():
            if not isinstance(key, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', key):
                return jsonify({'error': 'Metric keys must be 1-64 safe characters'}), 400
            if not isinstance(metric, dict):
                return jsonify({'error': f'Metric {key} must be an object'}), 400

            deltas[key] = calculate_card_delta(
                metric.get('current'),
                metric.get('previous'),
                metric.get('mode', 'percentage_change'),
                metric.get('basis'),
                metric.get('completion_percentage'),
                bool(metric.get('round_inputs', False)),
            )
    except ValueError as exc:
        return jsonify({'error': str(exc)}), 400

    return jsonify({'deltas': deltas}), 200


engine = create_engine(
    db_url,
    pool_pre_ping=True,
    pool_size=10,
    max_overflow=20,
    pool_recycle=1800
)

conv_engine = create_engine(
    db_url1,
    pool_pre_ping=True,
    pool_size=5,
    max_overflow=10,
    pool_recycle=1800
)

amazon_engine = create_engine(
    db_url_amazon,
    pool_pre_ping=True,
    pool_size=5,
    max_overflow=10,
    pool_recycle=1800
) if db_url_amazon else None

INVENTORY_MARKETPLACE_BY_COUNTRY = {
    'uk': 'A1F83G8C2ARO7P',
    'gb': 'A1F83G8C2ARO7P',
    'us': 'ATVPDKIKX0DER',
    'usa': 'ATVPDKIKX0DER',
}

SessionLocal = scoped_session(sessionmaker(bind=engine))

def exclude_discontinued_sku_rows(df, user_id, country="global",
                                  sku_column="sku", product_name_column="Product Name"):
    """Filter only country-specific discontinued SKU codes, never product names."""
    if df is None or df.empty or sku_column not in df.columns:
        return df
    table_name = f"sku_{user_id}_data_table"
    country = str(country or '').strip().lower()
    country = {'gb': 'uk', 'usa': 'us', 'amazon us': 'us', 'ca': 'canada'}.get(country, country)
    mapping = {'uk': ('sku_uk', 'product_status_uk'),
               'us': ('sku_us', 'product_status_us'),
               'canada': ('sku_canada', 'product_status_canada')}
    inspector = inspect(engine)
    if not inspector.has_table(table_name):
        return df
    columns = {col['name'] for col in inspector.get_columns(table_name)}
    countries = mapping.keys() if country == 'global' else [country]
    pairs = [mapping[c] for c in countries if c in mapping and all(x in columns for x in mapping[c])]
    if not pairs:
        return df
    fields = list(dict.fromkeys(field for pair in pairs for field in pair))
    quoted = ', '.join('"' + field + '"' for field in fields)
    master = pd.read_sql_query(text(f'SELECT {quoted} FROM "{table_name}"'), engine)
    excluded = set()
    for sku_col, status_col in pairs:
        disc = master[master[status_col].fillna('Active').astype(str).str.strip().str.lower()
                      .isin({'discontinued', 'discontinuous'})]
        excluded.update(str(x).strip().upper() for x in disc[sku_col].dropna() if str(x).strip())
    sku = df[sku_column].fillna('').astype(str).str.strip().str.upper()
    return df.loc[~sku.isin(excluded)].copy()


def encode_file_to_base64(file_path):
    with open(file_path, "rb") as file:
        return base64.b64encode(file.read()).decode('utf-8')




@dashboard_bp.route('/check_country_profile/profile-check/<country>', methods=['GET']) 
def check_country_profile(country):
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]
    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    profile = CountryProfile.query.filter_by(user_id=user_id, country=country).first()
    if profile:
        ship_time_weeks = int(profile.ship_time_weeks or 0)
        air_time_weeks = int(profile.air_time_weeks or 0)
        stock_unit_weeks = int(profile.stock_unit_weeks or 0)

        return jsonify({
            'exists': True,
            'ship_time_weeks': ship_time_weeks,
            'air_time_weeks': air_time_weeks,
            'stock_unit_weeks': stock_unit_weeks,
            'sea_alert_threshold_weeks': (
                ship_time_weeks + stock_unit_weeks
            ),
            'air_alert_threshold_weeks': (
                air_time_weeks + stock_unit_weeks
            )
        })
    else:
        return jsonify({'exists': False})




@dashboard_bp.route('/passcountryfromprofiles', methods=['GET'])
def passcountryfromprofiles():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]
    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    user = User.query.get(user_id)
    if not user:
        return jsonify({'error': 'User not found'}), 404

    # Fetch countries from the CountryProfile model where the user_id matches
    country_profiles = CountryProfile.query.filter_by(user_id=user_id).all()
    country_profile_countries = [profile.country for profile in country_profiles]

    # Fetch countries from the User model
    user_countries = []
    if user.country:
        user_countries = [c.strip() for c in user.country.split(',')]

    # Combine both lists and remove duplicates by converting them to a set
    global_countries = set(country_profile_countries + user_countries)

    # Convert the set back to a list and sort it (if needed)
    global_countries = sorted(list(global_countries))

    return jsonify({'countries': global_countries}), 200


@dashboard_bp.route('/getDispatchfile', methods=['GET'])
def getDispatchfile():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)

        country = request.args.get('country')
        month = request.args.get('month')
        year = request.args.get('year')

        if not country or not month or not year:
            return jsonify({'error': 'Missing country, month, or year parameters'}), 400

        requested_month = month.strip().lower()
        requested_year = int(year)

        # Dispatch Planning is period-specific. Always resolve the forecast file
        # from the month requested by the UI, including for the current year.
        def fetch_latest_stored_file(user_id: int, ctry: str):
            """
            Fetch latest matching stored file from public.stored_files.
            Returns (filename, content_type, data_bytes) or None
            """
            q = text("""
                SELECT filename, content_type, data
                FROM public.stored_files
                WHERE user_id = :user_id
                  AND LOWER(country) = LOWER(:country)
                  AND kind = 'inventory_forecast'
                  AND year = :year
                  AND LOWER(month) = LOWER(:month)
                ORDER BY id DESC
                LIMIT 1
            """)

            with engine.connect() as conn:
                row = conn.execute(q, {
                    "user_id": user_id,
                    "country": ctry.lower(),
                    "year": str(requested_year),
                    "month": requested_month
                }).fetchone()

            if not row:
                return None

            # Direct visits to Dispatch must also refresh forecasts missing new SKUs.
            from app.services.forecast_service import generate_forecast_for_user
            refreshed = generate_forecast_for_user(
                user_id=user_id, country=ctry.lower(), mv=requested_month,
                year=requested_year, send_email=False,
            )
            if not refreshed.get("success"):
                raise ValueError(refreshed.get("error", "Unable to refresh inventory forecast"))
            with engine.connect() as conn:
                row = conn.execute(q, {
                    "user_id": user_id, "country": ctry.lower(),
                    "year": str(requested_year), "month": requested_month,
                }).fetchone()

            filename, content_type, data_bytes = row[0], row[1], row[2]

            if isinstance(data_bytes, memoryview):
                data_bytes = data_bytes.tobytes()

            return filename, content_type, data_bytes

        def normalize_col_name(col) -> str:
            cleaned = str(col or '').replace('\u00A0', ' ')
            cleaned = ' '.join(cleaned.split()).strip()

            lower = cleaned.lower()

            header_map = {
                'sku': 'sku',
                'product name': 'Product Name',
                'inventory at month end': 'FBA',
                'total onhand quantity': 'AWD',
                'total_onhand_quantity': 'AWD',
                'fba': 'FBA',
                'fba.1': 'In Transit FBA',
                'awd': 'AWD',
                'awd.1': 'In Transit AWD',
                'in transit fba': 'In Transit FBA',
                'in transit awd': 'In Transit AWD',
                'in stock': 'In stock',
                'in transit': 'In transit',
                'projected sales total': 'Projected Sales Total',
                'last month sales(units)': 'Last Month Sales(Units)',
                'last month sales (units)': 'Last Month Sales(Units)',
                'dispatch': 'Dispatch',
                'current inventory + dispatch': 'Current Inventory + Dispatch',
                'inventory coverage ratio before dispatch': 'Inventory Coverage Ratio Before Dispatch',
                'shortfall unit': 'Shortfall Unit',
                'to be dispatch': 'To be Dispatch',
                'sea': 'SEA',
                'air': 'AIR',
            }

            return header_map.get(lower, cleaned)

        def find_header_row(excel_rows):
            """
            Finds the actual header row in sheet data.
            Looks for Product Name plus at least one dispatch-related column.
            """
            for idx, row in enumerate(excel_rows):
                normalized = [normalize_col_name(cell) for cell in row]
                if (
                    'Product Name' in normalized and
                    (
                        'Dispatch' in normalized or
                        'Inventory at Month End' in normalized or
                        'sku' in normalized
                    )
                ):
                    return idx
            return -1

        def read_dispatch_dataframe(data_bytes: bytes) -> pd.DataFrame:
            """
            Read the Dispatch sheet and merge monthly forecast columns
            from the Inventory sheet internally by SKU.
            """

            excel_file = pd.ExcelFile(BytesIO(data_bytes))

            # ---------------------------------------------------------
            # Helper to read a formatted sheet
            # ---------------------------------------------------------
            def read_formatted_sheet(sheet_name: str) -> pd.DataFrame:

                preview_df = pd.read_excel(
                    BytesIO(data_bytes),
                    sheet_name=sheet_name,
                    header=None
                )

                excel_rows = preview_df.fillna('').values.tolist()
                header_row_index = find_header_row(excel_rows)

                if header_row_index == -1:
                    raise ValueError(
                        f"Could not find header row in sheet '{sheet_name}'."
                    )

                sheet_df = pd.read_excel(
                    BytesIO(data_bytes),
                    sheet_name=sheet_name,
                    header=header_row_index
                )

                sheet_df.columns = [
                    normalize_col_name(c)
                    for c in sheet_df.columns
                ]

                sheet_df = sheet_df.loc[
                    :,
                    [
                        str(c).strip() != ''
                        and not str(c).startswith('Unnamed:')
                        for c in sheet_df.columns
                    ]
                ]

                return sheet_df

            # ---------------------------------------------------------
            # 1. Find and read Dispatch sheet
            # ---------------------------------------------------------
            dispatch_sheet_name = next(
                (
                    s for s in excel_file.sheet_names
                    if s.strip().lower() == 'dispatch'
                ),
                None
            )

            if not dispatch_sheet_name:
                raise ValueError(
                    "Dispatch sheet not found in inventory forecast workbook."
                )

            dispatch_df = read_formatted_sheet(
                dispatch_sheet_name
            )

            # ---------------------------------------------------------
            # 2. Find and read Inventory sheet
            # ---------------------------------------------------------
            inventory_sheet_name = next(
                (
                    s for s in excel_file.sheet_names
                    if s.strip().lower() == 'inventory'
                ),
                None
            )

            if not inventory_sheet_name:
                raise ValueError(
                    "Inventory sheet not found in inventory forecast workbook."
                )

            inventory_df = read_formatted_sheet(
                inventory_sheet_name
            )

            # ---------------------------------------------------------
            # 3. Find forecast columns from Inventory sheet
            # Example:
            # Aug'26, Sep'26, Oct'26, ...
            # ---------------------------------------------------------
            forecast_cols = []

            for col in inventory_df.columns:

                normalized = str(col or "").strip()

                normalized = (
                    normalized
                    .replace("’", "'")
                    .replace("‘", "'")
                    .replace("`", "'")
                )

                normalized = re.sub(
                    r"\s+",
                    "",
                    normalized
                )

                if re.fullmatch(
                    r"[A-Z][a-z]{2}'\d{2}",
                    normalized
                ):
                    forecast_cols.append(col)

            if not forecast_cols:
                raise ValueError(
                    "No monthly forecast columns found in Inventory sheet."
                )

            # ---------------------------------------------------------
            # 4. Validate SKU columns
            # ---------------------------------------------------------
            if 'sku' not in dispatch_df.columns:
                raise ValueError(
                    "SKU column missing from Dispatch sheet."
                )

            if 'sku' not in inventory_df.columns:
                raise ValueError(
                    "SKU column missing from Inventory sheet."
                )

            # ---------------------------------------------------------
            # 5. Build monthly forecast dataframe
            # ---------------------------------------------------------
            forecast_df = inventory_df[
                ['sku'] + forecast_cols
            ].copy()

            dispatch_df['__sku_key'] = (
                dispatch_df['sku']
                .astype(str)
                .str.strip()
                .str.upper()
            )

            forecast_df['__sku_key'] = (
                forecast_df['sku']
                .astype(str)
                .str.strip()
                .str.upper()
            )

            # Remove Total row
            forecast_df = forecast_df[
                forecast_df['__sku_key'] != 'TOTAL'
            ].copy()

            # Make forecasts numeric
            for col in forecast_cols:
                forecast_df[col] = (
                    pd.to_numeric(
                        forecast_df[col],
                        errors='coerce'
                    )
                    .fillna(0)
                )

            # If same SKU occurs more than once,
            # combine the forecast values safely.
            forecast_df = (
                forecast_df[
                    ['__sku_key'] + forecast_cols
                ]
                .groupby(
                    '__sku_key',
                    as_index=False
                )[forecast_cols]
                .sum()
            )

            # ---------------------------------------------------------
            # 6. Merge forecasts into Dispatch dataframe
            # ---------------------------------------------------------
            dispatch_df = dispatch_df.merge(
                forecast_df,
                on='__sku_key',
                how='left'
            )

            dispatch_df.drop(
                columns=['__sku_key'],
                inplace=True,
                errors='ignore'
            )

            # Any unmatched forecast becomes zero
            for col in forecast_cols:
                dispatch_df[col] = (
                    pd.to_numeric(
                        dispatch_df[col],
                        errors='coerce'
                    )
                    .fillna(0)
                )

            print(
                "[DISPATCH] Monthly forecast columns merged:",
                forecast_cols
            )

            return dispatch_df

        def normalize_forecast_label(value) -> str:
            label = str(value or "").strip()

            # Normalize different apostrophe characters
            label = (
                label
                .replace("’", "'")
                .replace("‘", "'")
                .replace("`", "'")
            )

            # Remove spaces / hidden whitespace
            label = re.sub(r"\s+", "", label)

            return label


        def get_forecast_columns(df: pd.DataFrame) -> list[str]:
            forecast_cols = []

            for col in df.columns:
                normalized = normalize_forecast_label(col)

                if re.fullmatch(r"[A-Z][a-z]{2}'\d{2}", normalized):
                    forecast_cols.append(col)

            return forecast_cols

        def get_country_profile_split_policy(ctry: str) -> tuple[int, int, int]:
            country_key = ctry.strip().lower()
            profile = CountryProfile.query.filter_by(
                user_id=user_id,
                country=country_key,
            ).first()
            if not profile and country_key == "gb":
                profile = CountryProfile.query.filter_by(user_id=user_id, country="uk").first()
            if not profile:
                return 0, 0, 0

            ship_time_weeks = int(profile.ship_time_weeks or 0)
            air_time_weeks = int(profile.air_time_weeks or 0)
            stock_unit_weeks = int(profile.stock_unit_weeks or 0)
            return ship_time_weeks, air_time_weeks, stock_unit_weeks

        def classify_shipment_transport(
            dispatch_date,
            expected_reach_date,
            shipment_type,
            ship_time_weeks: int,
            air_time_weeks: int,
        ) -> str:
            saved_type = str(shipment_type or "").strip().upper()
            dispatch_dt = pd.to_datetime(dispatch_date, errors="coerce")
            reach_dt = pd.to_datetime(expected_reach_date, errors="coerce")
            if pd.notna(dispatch_dt) and pd.notna(reach_dt):
                lead_weeks = (reach_dt.normalize() - dispatch_dt.normalize()).days / 7
                if ship_time_weeks > 0 and lead_weeks >= ship_time_weeks:
                    return "SEA"
                if air_time_weeks > 0 and lead_weeks >= air_time_weeks:
                    return "AIR"
                return "AIR"
            if saved_type in {"SEA", "AIR"}:
                return saved_type
            return "SEA"

        def clean_dispatch_dataframe(df: pd.DataFrame) -> pd.DataFrame:
            forecast_columns = get_forecast_columns(df)
            expected_columns = [
                'Product Name',
                'sku',
                'FBA',
                'AWD',
                'In Transit FBA',
                'In Transit AWD',
                'In stock',
                'In transit',
                'Projected Sales Total',
                'Inventory Coverage Ratio Before Dispatch',
                'Shortfall Unit',
                'To be Dispatch',
                'SEA',
                'AIR'
            ] + forecast_columns

            available_columns = [c for c in expected_columns if c in df.columns]

            if 'Product Name' not in available_columns:
                raise ValueError(f"'Product Name' column missing. Found columns: {list(df.columns)}")

            cleaned = df[available_columns].copy()
            cleaned['Product Name'] = cleaned['Product Name'].astype(str).str.strip()

            if 'sku' in cleaned.columns:
                cleaned['sku'] = cleaned['sku'].astype(str).str.strip()

            cleaned = cleaned[
                cleaned['Product Name'].notna() &
                (cleaned['Product Name'] != '') &
                (cleaned['Product Name'].str.lower() != 'nan') &
                (cleaned['Product Name'].str.lower() != 'total')
            ].copy()

            numeric_cols = [
                'FBA',
                'AWD',
                'In Transit FBA',
                'In Transit AWD',
                'In stock',
                'In transit',
                'Projected Sales Total',
                'Inventory Coverage Ratio Before Dispatch',
                'Shortfall Unit',
                'To be Dispatch',
                'SEA',
                'AIR'
            ] + forecast_columns

            for col in numeric_cols:
                if col in cleaned.columns:
                    cleaned[col] = pd.to_numeric(cleaned[col], errors='coerce').fillna(0)

            if 'FBA' not in cleaned.columns:
                cleaned['FBA'] = 0
            if 'AWD' not in cleaned.columns:
                cleaned['AWD'] = 0

            # AWD is currently supported only for the US marketplace.
            # Stored forecast workbooks can contain stale US AWD values in a UK
            # Dispatch sheet, so hard-zero both current and in-transit AWD for UK.
            country_key = str(country or "").strip().lower()
            awd_supported = country_key in {"us", "usa", "united states"}
            if not awd_supported:
                cleaned['AWD'] = 0
                if 'In Transit AWD' in cleaned.columns:
                    cleaned['In Transit AWD'] = 0

            cleaned['In stock'] = cleaned['FBA'] + cleaned['AWD']
            if 'In transit' not in cleaned.columns:
                cleaned['In transit'] = 0

            if (
                'Projected Sales Total' in cleaned.columns and
                'FBA' in cleaned.columns
            ):
                cleaned['Shortfall Unit'] = (
                    cleaned['Projected Sales Total']
                    - cleaned['In stock']
                    - cleaned['In transit']
                ).clip(lower=0)
                cleaned['To be Dispatch'] = cleaned['Shortfall Unit'].clip(lower=0)

            if 'SEA' not in cleaned.columns:
                cleaned['SEA'] = cleaned['To be Dispatch'].clip(lower=0)
            if 'AIR' not in cleaned.columns:
                cleaned['AIR'] = 0
            if (
                {'SEA', 'AIR', 'To be Dispatch'}.issubset(cleaned.columns) and
                not (
                    cleaned['SEA'].fillna(0).round().astype(int)
                    + cleaned['AIR'].fillna(0).round().astype(int)
                ).equals(cleaned['To be Dispatch'].fillna(0).round().astype(int))
            ):
                cleaned['SEA'] = cleaned['To be Dispatch'].clip(lower=0)
                cleaned['AIR'] = 0

            return cleaned

        def exclude_discontinued_dispatch_skus(df: pd.DataFrame, ctry: str) -> pd.DataFrame:
            return exclude_discontinued_sku_rows(df, user_id, ctry,
                                                 sku_column='sku', product_name_column='Product Name')

        def month_start_date(month_name: str, year_value: int) -> str:
            parsed = datetime.strptime(month_name.strip().title(), "%B")
            return datetime(year_value, parsed.month, 1).strftime("%Y-%m-%d")

        def month_date_bounds(month_name: str, year_value: int) -> tuple[str, str]:
            parsed = datetime.strptime(month_name.strip().title(), "%B")
            start = datetime(year_value, parsed.month, 1)
            next_month = (
                datetime(year_value + 1, 1, 1)
                if parsed.month == 12
                else datetime(year_value, parsed.month + 1, 1)
            )
            end = next_month - pd.Timedelta(days=1)
            return start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")

        def forecast_label_month_start(label: str):
            try:
                normalized = normalize_forecast_label(label)
                return datetime.strptime(normalized, "%b'%y")
            except Exception:
                return None

        def forecast_label_month_end(label: str):
            start = forecast_label_month_start(label)
            if start is None:
                return None
            next_month = (
                datetime(start.year + 1, 1, 1)
                if start.month == 12
                else datetime(start.year, start.month + 1, 1)
            )
            return next_month - pd.Timedelta(days=1)

        def month_weighted_demand(row: pd.Series, forecast_cols: list[str], start_index: int, weeks: int) -> float:
            remaining_weeks = max(float(weeks or 0), 0)
            if remaining_weeks <= 0:
                return 0.0

            demand = 0.0
            month_weeks = 4.345
            idx = start_index
            while remaining_weeks > 0 and idx < len(forecast_cols):
                weight = min(remaining_weeks, month_weeks) / month_weeks
                demand += pd.to_numeric(row.get(forecast_cols[idx], 0), errors="coerce") * weight
                remaining_weeks -= month_weeks
                idx += 1
            return float(0 if pd.isna(demand) else demand)

        def fetch_inbound_shipment_rows(ctry: str) -> list[dict]:
            if amazon_engine is None:
                return []

            marketplace_id = INVENTORY_MARKETPLACE_BY_COUNTRY.get(ctry.strip().lower())
            if not marketplace_id:
                return []

            rows: list[dict] = []
            try:
                inspector = inspect(amazon_engine)
                table_names = set(inspector.get_table_names(schema="public"))

                awd_supported = ctry.strip().lower() in {"us", "usa", "united states"}

                if awd_supported and "inventory_awd_inbound_shipments" in table_names:
                    awd_rows = pd.read_sql(
                        text("""
                            SELECT
                                'AWD' AS source,
                                shipment_id,
                                UPPER(TRIM(sku)) AS sku_norm,
                                COALESCE(expected_unit_quantity, 0) AS units,
                                dispatch_date,
                                expected_reach_date
                            FROM public.inventory_awd_inbound_shipments
                            WHERE user_id = :user_id
                              AND marketplace_id = :marketplace_id
                              AND COALESCE(expected_unit_quantity, 0) > 0
                              AND UPPER(REPLACE(COALESCE(shipment_status, ''), '-', '_')) NOT IN ('CANCELLED', 'CLOSED', 'DELIVERED')
                        """),
                        con=amazon_engine,
                        params={"user_id": int(user_id), "marketplace_id": marketplace_id},
                    )
                    rows.extend(awd_rows.to_dict("records"))

                if "inventory_fba_inbound_shipments" in table_names:
                    columns = {col["name"] for col in inspector.get_columns("inventory_fba_inbound_shipments", schema="public")}
                    sku_expr = (
                        "COALESCE(NULLIF(TRIM(msku), ''), NULLIF(TRIM(seller_sku), ''))"
                        if {"msku", "seller_sku"}.issubset(columns)
                        else "NULLIF(TRIM(msku), '')"
                        if "msku" in columns
                        else "NULLIF(TRIM(seller_sku), '')"
                        if "seller_sku" in columns
                        else None
                    )
                    quantity_expr = (
                        "COALESCE(quantity, quantity_shipped, 0)"
                        if {"quantity", "quantity_shipped"}.issubset(columns)
                        else "COALESCE(quantity, 0)"
                        if "quantity" in columns
                        else "COALESCE(quantity_shipped, 0)"
                        if "quantity_shipped" in columns
                        else None
                    )
                    status_expr = (
                        "COALESCE(status, shipment_status, '')"
                        if {"status", "shipment_status"}.issubset(columns)
                        else "COALESCE(status, '')"
                        if "status" in columns
                        else "COALESCE(shipment_status, '')"
                        if "shipment_status" in columns
                        else "''"
                    )
                    shipment_id_expr = (
                        'COALESCE(NULLIF(TRIM("shipmentId"), \'\'), NULLIF(TRIM(shipment_id), \'\'))'
                        if {"shipmentId", "shipment_id"}.issubset(columns)
                        else 'NULLIF(TRIM("shipmentId"), \'\')'
                        if "shipmentId" in columns
                        else "NULLIF(TRIM(shipment_id), '')"
                        if "shipment_id" in columns
                        else "NULL"
                    )
                    if sku_expr and quantity_expr:
                        fba_status = "SHIPPED" if ctry.strip().lower() in {"uk", "gb", "united kingdom"} else "IN_TRANSIT"
                        fba_rows = pd.read_sql(
                            text(f"""
                                SELECT
                                    'FBA' AS source,
                                    {shipment_id_expr} AS shipment_id,
                                    UPPER(TRIM({sku_expr})) AS sku_norm,
                                    {quantity_expr} AS units,
                                    dispatch_date,
                                    expected_reach_date
                                FROM public.inventory_fba_inbound_shipments
                                WHERE user_id = :user_id
                                  AND marketplace_id = :marketplace_id
                                  AND COALESCE({quantity_expr}, 0) > 0
                                  AND UPPER(REPLACE({status_expr}, '-', '_')) = :fba_status
                            """),
                            con=amazon_engine,
                            params={
                                "user_id": int(user_id),
                                "marketplace_id": marketplace_id,
                                "fba_status": fba_status,
                            },
                        )
                        rows.extend(fba_rows.to_dict("records"))
            except Exception:
                return []

            return rows

        def validate_inbound_expected_reach_dates(rows: list[dict], ctry: str) -> None:
            missing_shipments: list[str] = []
            seen: set[tuple[str, str, str]] = set()

            for inbound in rows:
                units = pd.to_numeric(inbound.get("units"), errors="coerce")
                if pd.isna(units) or float(units) <= 0:
                    continue

                reach_dt = pd.to_datetime(inbound.get("expected_reach_date"), errors="coerce")
                if pd.notna(reach_dt):
                    continue

                source = "FBA" if str(inbound.get("source") or "").upper() == "FBA" else "AWD"
                shipment_id = str(inbound.get("shipment_id") or "").strip()
                sku_norm = str(inbound.get("sku_norm") or "").strip().upper()
                dedupe_key = (source, shipment_id, sku_norm)
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)

                label = f"{source} shipment {shipment_id}" if shipment_id else f"{source} shipment"
                if sku_norm:
                    label = f"{label} (SKU {sku_norm})"
                missing_shipments.append(label)

            if not missing_shipments:
                return

            preview = ", ".join(missing_shipments[:8])
            if len(missing_shipments) > 8:
                preview += f", and {len(missing_shipments) - 8} more"

            country_label = ctry.strip().upper() or "selected country"
            raise ValueError(
                "Expected reach date is required before calculating dispatch "
                f"for {country_label}. Please enter expected reach date for: {preview}."
            )

        def apply_rolling_dispatch_plan(df: pd.DataFrame, ctry: str) -> pd.DataFrame:
            planned = df.copy()

            # ---------------------------------------------------------
            # 1. Get month-wise forecast columns in chronological order
            # ---------------------------------------------------------
            forecast_cols = [
                col for col in get_forecast_columns(planned)
                if forecast_label_month_start(col) is not None
            ]

            forecast_cols = sorted(
                forecast_cols,
                key=lambda col: forecast_label_month_start(col)
            )

            # We want ONLY the timing-based SEA/AIR logic.
            # Do not fall back to historical shipment ratios.
            if not forecast_cols:
                raise ValueError(
                    "Monthly forecast columns are required for SEA/AIR dispatch planning."
                )

            # ---------------------------------------------------------
            # 2. Country profile
            # ---------------------------------------------------------
            ship_time_weeks, air_time_weeks, stock_unit_weeks = (
                get_country_profile_split_policy(ctry)
            )

            ship_time_weeks = max(float(ship_time_weeks or 0), 0)
            air_time_weeks = max(float(air_time_weeks or 0), 0)
            stock_unit_weeks = max(float(stock_unit_weeks or 0), 0)

            # ---------------------------------------------------------
            # 3. Determine actual planning/dispatch date
            # ---------------------------------------------------------
            selected_month_start = pd.to_datetime(
                month_start_date(requested_month, requested_year),
                errors="coerce",
            )

            if pd.isna(selected_month_start):
                selected_month_start = pd.Timestamp(
                    datetime(requested_year, 1, 1)
                )

            # Dispatch planning always starts from the first day
            # of the selected forecast month.
            #
            # Example:
            # August 2026 -> 01-Aug-2026
            #
            # Opening FBA/AWD stock belongs to this date, so the
            # recommendation stays fixed throughout the month.
            planning_dispatch_date = selected_month_start.normalize()

            # ---------------------------------------------------------
            # 4. Calculate earliest arrival date of NEW shipments
            # ---------------------------------------------------------
            air_arrival_date = (
                planning_dispatch_date
                + pd.Timedelta(weeks=air_time_weeks)
            )

            sea_arrival_date = (
                planning_dispatch_date
                + pd.Timedelta(weeks=ship_time_weeks)
            )

            # ---------------------------------------------------------
            # 5. Planning horizon
            #
            # Plan until SEA arrival + required safety/buffer stock.
            #
            # Example:
            # SEA = 16 weeks
            # Buffer = 8 weeks
            #
            # Need inventory coverage for 24 weeks from dispatch.
            # ---------------------------------------------------------
            planning_horizon_end = (
                sea_arrival_date
                + pd.Timedelta(weeks=stock_unit_weeks)
            )

            last_forecast_end = forecast_label_month_end(
                forecast_cols[-1]
            )

            if last_forecast_end is not None:
                last_forecast_end = pd.Timestamp(
                    last_forecast_end
                ).normalize()

                # We cannot calculate beyond available forecast.
                planning_horizon_end = min(
                    planning_horizon_end,
                    last_forecast_end,
                )

            # ---------------------------------------------------------
            # 6. Fetch EXISTING inbound shipments
            # ---------------------------------------------------------
            inbound_rows = fetch_inbound_shipment_rows(ctry)

            validate_inbound_expected_reach_dates(
                inbound_rows,
                ctry,
            )

            inbound_events_by_sku = {}
            inbound_totals_by_sku = {}

            for inbound in inbound_rows:

                sku_norm = str(
                    inbound.get("sku_norm") or ""
                ).strip().upper()

                if not sku_norm:
                    continue

                units = pd.to_numeric(
                    inbound.get("units"),
                    errors="coerce",
                )

                if pd.isna(units) or float(units) <= 0:
                    continue

                units = float(units)

                source_key = (
                    "FBA"
                    if str(inbound.get("source") or "").upper() == "FBA"
                    else "AWD"
                )

                # Total inbound for display
                sku_totals = inbound_totals_by_sku.setdefault(
                    sku_norm,
                    {
                        "FBA": 0.0,
                        "AWD": 0.0,
                    },
                )

                sku_totals[source_key] += units

                # Exact arrival event for stock simulation
                reach_dt = pd.to_datetime(
                    inbound.get("expected_reach_date"),
                    errors="coerce",
                )

                if pd.isna(reach_dt):
                    continue

                reach_dt = reach_dt.normalize()

                inbound_events_by_sku.setdefault(
                    sku_norm,
                    []
                ).append(
                    (reach_dt, units)
                )

            # ---------------------------------------------------------
            # Helpers
            # ---------------------------------------------------------
            def scalar_number(value) -> float:
                parsed = pd.to_numeric(
                    value,
                    errors="coerce",
                )

                return 0.0 if pd.isna(parsed) else float(parsed)

            def forecast_value(
                row_data: pd.Series,
                forecast_col: str,
            ) -> float:

                parsed = pd.to_numeric(
                    row_data.get(forecast_col, 0),
                    errors="coerce",
                )

                return 0.0 if pd.isna(parsed) else max(float(parsed), 0.0)

            # ---------------------------------------------------------
            # 7. Process every SKU independently
            # ---------------------------------------------------------
            for idx, row in planned.iterrows():

                sku_norm = str(
                    row.get("sku")
                    or row.get("SKU")
                    or ""
                ).strip().upper()

                # ---------------------------------------------
                # Current inventory
                # ---------------------------------------------
                opening_stock = (
                    scalar_number(row.get("FBA", 0))
                    + scalar_number(row.get("AWD", 0))
                )

                inventory = opening_stock

                # ---------------------------------------------
                # Existing inbound totals
                # ---------------------------------------------
                sku_inbound_totals = inbound_totals_by_sku.get(
                    sku_norm,
                    {},
                )

                fba_inbound_total = sku_inbound_totals.get(
                    "FBA",
                    0.0,
                )

                awd_inbound_total = sku_inbound_totals.get(
                    "AWD",
                    0.0,
                )

                # Keep old sheet values as fallback only if DB has
                # no inbound quantity for this SKU.
                if fba_inbound_total <= 0:
                    fba_inbound_total = scalar_number(
                        row.get("In Transit FBA", 0)
                    )

                if awd_inbound_total <= 0:
                    awd_inbound_total = scalar_number(
                        row.get("In Transit AWD", 0)
                    )

                # ---------------------------------------------
                # Existing inbound events by exact date
                # ---------------------------------------------
                arrival_events = sorted(
                    inbound_events_by_sku.get(
                        sku_norm,
                        [],
                    ),
                    key=lambda item: item[0],
                )

                arrivals_by_date = {}

                for event_dt, event_units in arrival_events:

                    event_dt = event_dt.normalize()

                    arrivals_by_date[event_dt] = (
                        arrivals_by_date.get(
                            event_dt,
                            0.0,
                        )
                        + float(event_units)
                    )

                # ---------------------------------------------
                # NEW recommended shipment quantities
                # ---------------------------------------------
                air_units = 0.0
                sea_units = 0.0

                first_stockout_date = None
                stockout_before_air_arrival = False

                # -----------------------------------------------------
                # 8. Simulate forecast DAY BY DAY
                # -----------------------------------------------------
                for forecast_col in forecast_cols:

                    month_start = forecast_label_month_start(
                        forecast_col
                    )

                    month_end = forecast_label_month_end(
                        forecast_col
                    )

                    if month_start is None or month_end is None:
                        continue

                    month_start = pd.Timestamp(
                        month_start
                    ).normalize()

                    month_end = pd.Timestamp(
                        month_end
                    ).normalize()

                    # Ignore dates before current planning date
                    simulation_start = max(
                        month_start,
                        planning_dispatch_date,
                    )

                    simulation_end = min(
                        month_end,
                        planning_horizon_end,
                    )

                    if simulation_start > simulation_end:
                        continue

                    monthly_sales = forecast_value(
                        row,
                        forecast_col,
                    )

                    days_in_month = (
                        month_end - month_start
                    ).days + 1

                    daily_sales = (
                        monthly_sales / days_in_month
                        if days_in_month > 0
                        else 0.0
                    )

                    current_day = simulation_start

                    while current_day <= simulation_end:

                        # -----------------------------------------
                        # Existing shipments arrive FIRST
                        # on their Expected Reach Date
                        # -----------------------------------------
                        inventory += arrivals_by_date.get(
                            current_day,
                            0.0,
                        )

                        demand_today = daily_sales

                        # -----------------------------------------
                        # Do we have enough stock for today's sales?
                        # -----------------------------------------
                        if inventory < demand_today:

                            shortage_today = (
                                demand_today - inventory
                            )

                            need_date = current_day

                            if first_stockout_date is None:
                                first_stockout_date = need_date

                            # =========================================
                            # CORE SEA / AIR DECISION
                            # =========================================

                            # SEA can physically arrive before
                            # this stock is required.
                            if (
                                ship_time_weeks > 0
                                and sea_arrival_date <= need_date
                            ):
                                sea_units += shortage_today

                            # SEA is too late.
                            # Check AIR.
                            elif (
                                air_time_weeks > 0
                                and air_arrival_date <= need_date
                            ):
                                air_units += shortage_today

                            else:
                                # Even AIR arrives after the shortage.
                                # AIR is still the fastest possible mode,
                                # so recommend AIR and flag internally.
                                air_units += shortage_today
                                stockout_before_air_arrival = True

                            # Add recommended quantity to the
                            # simulated inventory so we can continue
                            # forecasting future demand.
                            inventory += shortage_today

                        # Consume today's demand
                        inventory -= demand_today

                        current_day += pd.Timedelta(days=1)

                # ---------------------------------------------------------
                # 9. Round while guaranteeing:
                #
                # AIR + SEA == To be Dispatch
                # ---------------------------------------------------------
                air_units = max(air_units, 0.0)
                sea_units = max(sea_units, 0.0)

                air_units_int = int(round(air_units))
                sea_units_int = int(round(sea_units))

                # The day-by-day simulation only decides how much of the
                # requirement is urgent (AIR) versus non-urgent (SEA).
                # The final dispatch quantity itself must be based on the
                # full inventory shortfall, calculated below.

                # ---------------------------------------------------------
                # 10. Store final results
                # ---------------------------------------------------------
                planned.at[
                    idx,
                    "In Transit FBA"
                ] = round(fba_inbound_total)

                planned.at[
                    idx,
                    "In Transit AWD"
                ] = round(awd_inbound_total)

                planned.at[
                    idx,
                    "In stock"
                ] = round(opening_stock)

                planned.at[
                    idx,
                    "In transit"
                ] = round(
                    fba_inbound_total
                    + awd_inbound_total
                )

                # Actual inventory shortfall: projected sales minus
                # current stock and all existing inbound inventory.
                projected_sales_total = scalar_number(
                    row.get("Projected Sales Total", 0)
                )

                actual_shortfall = max(
                    projected_sales_total
                    - opening_stock
                    - fba_inbound_total
                    - awd_inbound_total,
                    0.0,
                )

                target_dispatch = int(round(actual_shortfall))

                planned.at[
                    idx,
                    "Shortfall Unit"
                ] = target_dispatch

                # Keep AIR/SEA timing logic, but force the split to equal
                # the FULL shortfall. Any remaining non-urgent quantity is
                # assigned to SEA (or AIR if SEA is not configured).
                split_total = air_units_int + sea_units_int

                if split_total < target_dispatch:
                    remainder = target_dispatch - split_total
                    if ship_time_weeks > 0:
                        sea_units_int += remainder
                    else:
                        air_units_int += remainder

                elif split_total > target_dispatch:
                    excess = split_total - target_dispatch

                    # Preserve urgent AIR first; trim SEA before AIR.
                    sea_reduction = min(sea_units_int, excess)
                    sea_units_int -= sea_reduction
                    excess -= sea_reduction

                    if excess > 0:
                        air_units_int = max(air_units_int - excess, 0)

                total_dispatch = air_units_int + sea_units_int

                planned.at[
                    idx,
                    "To be Dispatch"
                ] = total_dispatch

                planned.at[
                    idx,
                    "SEA"
                ] = sea_units_int

                planned.at[
                    idx,
                    "AIR"
                ] = air_units_int

            return planned

        def previous_month_label(month_name: str, year_value: int) -> tuple[str, int]:
            parsed = datetime.strptime(month_name.strip().title(), "%B")
            if parsed.month == 1:
                return "December", year_value - 1
            return datetime(year_value, parsed.month - 1, 1).strftime("%B"), year_value

        def fetch_last_month_sales_lookup(ctry: str) -> dict[str, float]:
            try:
                sales_month, sales_year = previous_month_label(effective_month, requested_year)
                country_key = ctry.strip().lower()
                raw_table_name = f"user_{int(user_id)}_{country_key}_{sales_month}{sales_year}_data"
                inspector = inspect(engine)
                tables = {name.lower(): name for name in inspector.get_table_names(schema="public")}

                sales_df = pd.DataFrame()
                resolved_table = tables.get(raw_table_name.lower())
                if resolved_table:
                    columns = {col["name"] for col in inspector.get_columns(resolved_table, schema="public")}
                    if "sku" in columns and "quantity" in columns:
                        type_filter = "AND UPPER(TRIM(type)) = 'ORDER'" if "type" in columns else ""
                        try:
                            sales_df = pd.read_sql(
                                text(f"""
                                    SELECT UPPER(TRIM(sku)) AS sku_norm,
                                           SUM(COALESCE(quantity, 0)) AS last_month_sales
                                    FROM public."{resolved_table}"
                                    WHERE COALESCE(TRIM(sku), '') <> ''
                                      {type_filter}
                                    GROUP BY UPPER(TRIM(sku))
                                """),
                                con=engine,
                            )
                        except Exception:
                            sales_df = pd.DataFrame()

                if sales_df.empty:
                    sales_month_lower = sales_month.lower()
                    for candidate in (
                        f"skuwisemonthly_{int(user_id)}_{country_key}_{sales_month_lower}{sales_year}",
                        f"skuwisemonthly_{int(user_id)}_{country_key}_{sales_month_lower}{sales_year}_table",
                    ):
                        resolved_table = tables.get(candidate.lower())
                        if not resolved_table:
                            continue
                        columns = {col["name"] for col in inspector.get_columns(resolved_table, schema="public")}
                        if "sku" not in columns:
                            continue
                        quantity_col = "total_quantity" if "total_quantity" in columns else "quantity" if "quantity" in columns else None
                        if not quantity_col:
                            continue
                        sales_df = pd.read_sql(
                            text(f"""
                                SELECT UPPER(TRIM(sku)) AS sku_norm,
                                       SUM(COALESCE("{quantity_col}", 0)) AS last_month_sales
                                FROM public."{resolved_table}"
                                WHERE COALESCE(TRIM(sku), '') <> ''
                                GROUP BY UPPER(TRIM(sku))
                            """),
                            con=engine,
                        )
                        if not sales_df.empty:
                            break
            except Exception:
                return {}

            if sales_df.empty:
                return {}
            sales_df["last_month_sales"] = pd.to_numeric(
                sales_df["last_month_sales"],
                errors="coerce",
            ).fillna(0)
            return sales_df.set_index("sku_norm")["last_month_sales"].to_dict()

        def recalculate_coverage_before_dispatch(df: pd.DataFrame, ctry: str) -> pd.DataFrame:
            refreshed = df.copy()
            coverage_col = 'Inventory Coverage Ratio Before Dispatch'
            if coverage_col not in refreshed.columns:
                return refreshed

            if 'In stock' not in refreshed.columns:
                refreshed['In stock'] = (
                    pd.to_numeric(refreshed.get('FBA', 0), errors='coerce').fillna(0)
                    + pd.to_numeric(refreshed.get('AWD', 0), errors='coerce').fillna(0)
                )
            if 'In transit' not in refreshed.columns:
                refreshed['In transit'] = (
                    pd.to_numeric(refreshed.get('In Transit FBA', 0), errors='coerce').fillna(0)
                    + pd.to_numeric(refreshed.get('In Transit AWD', 0), errors='coerce').fillna(0)
                )

            stock = pd.to_numeric(refreshed['In stock'], errors='coerce').fillna(0)
            transit = pd.to_numeric(refreshed['In transit'], errors='coerce').fillna(0)

            if 'Last Month Sales(Units)' in refreshed.columns:
                divisor = pd.to_numeric(refreshed['Last Month Sales(Units)'], errors='coerce')
                divisor = divisor.mask(divisor <= 0)
            elif 'sku' in refreshed.columns:
                sales_lookup = fetch_last_month_sales_lookup(ctry)
                divisor = (
                    refreshed['sku']
                    .astype(str)
                    .str.strip()
                    .str.upper()
                    .map(sales_lookup)
                )
                divisor = pd.to_numeric(divisor, errors='coerce')
                divisor = divisor.mask(divisor <= 0)
            else:
                # Older stored dispatch files did not keep Last Month Sales in the
                # visible sheet. Their existing coverage used stock / last-month sales,
                # so derive the same divisor and then include in-transit units.
                old_ratio = pd.to_numeric(refreshed[coverage_col], errors='coerce')
                old_ratio = old_ratio.mask(old_ratio <= 0)
                divisor = stock / old_ratio
                divisor = divisor.mask(divisor <= 0)

            coverage = ((stock + transit) / divisor).round(2)
            refreshed[coverage_col] = coverage.where(coverage.notna(), "-")
            refreshed["__coverage_sales_divisor"] = divisor
            return refreshed

        def recompute_dispatch_quantities(df: pd.DataFrame) -> pd.DataFrame:
            refreshed = df.copy()
            if "FBA" not in refreshed.columns:
                refreshed["FBA"] = 0
            if "AWD" not in refreshed.columns:
                refreshed["AWD"] = 0
            if "In Transit FBA" not in refreshed.columns:
                refreshed["In Transit FBA"] = 0
            if "In Transit AWD" not in refreshed.columns:
                refreshed["In Transit AWD"] = 0

            refreshed["In stock"] = (
                pd.to_numeric(refreshed["FBA"], errors="coerce").fillna(0)
                + pd.to_numeric(refreshed["AWD"], errors="coerce").fillna(0)
            )
            refreshed["In transit"] = (
                pd.to_numeric(refreshed["In Transit FBA"], errors="coerce").fillna(0)
                + pd.to_numeric(refreshed["In Transit AWD"], errors="coerce").fillna(0)
            )

            if "Projected Sales Total" in refreshed.columns:
                refreshed["Shortfall Unit"] = (
                    pd.to_numeric(refreshed["Projected Sales Total"], errors="coerce").fillna(0)
                    - refreshed["In stock"]
                    - refreshed["In transit"]
                ).clip(lower=0)
                refreshed["To be Dispatch"] = refreshed["Shortfall Unit"].clip(lower=0)

            return refreshed

        def refresh_fba_in_transit_from_db(df: pd.DataFrame, ctry: str) -> pd.DataFrame:
            refreshed = df.copy()
            if amazon_engine is None or 'sku' not in refreshed.columns:
                return refreshed

            def clear_fba_transit(frame: pd.DataFrame) -> pd.DataFrame:
                frame = frame.copy()
                frame["In Transit FBA"] = 0
                if "In Transit AWD" not in frame.columns:
                    frame["In Transit AWD"] = 0
                frame["In Transit AWD"] = pd.to_numeric(frame["In Transit AWD"], errors="coerce").fillna(0)
                frame["In transit"] = frame["In Transit AWD"]
                return frame

            marketplace_id = INVENTORY_MARKETPLACE_BY_COUNTRY.get(ctry.strip().lower())
            if not marketplace_id:
                return refreshed
            fba_status = "SHIPPED" if ctry.strip().lower() in {"uk", "gb", "united kingdom"} else "IN_TRANSIT"

            try:
                inspector = inspect(amazon_engine)
                if "inventory_fba_inbound_shipments" not in set(inspector.get_table_names(schema="public")):
                    return clear_fba_transit(refreshed)

                columns = {col["name"] for col in inspector.get_columns("inventory_fba_inbound_shipments", schema="public")}
                if "user_id" not in columns or "marketplace_id" not in columns:
                    return clear_fba_transit(refreshed)

                sku_expr = (
                    "COALESCE(NULLIF(TRIM(msku), ''), NULLIF(TRIM(seller_sku), ''))"
                    if {"msku", "seller_sku"}.issubset(columns)
                    else "NULLIF(TRIM(msku), '')"
                    if "msku" in columns
                    else "NULLIF(TRIM(seller_sku), '')"
                    if "seller_sku" in columns
                    else None
                )
                quantity_expr = (
                    "COALESCE(quantity, quantity_shipped, 0)"
                    if {"quantity", "quantity_shipped"}.issubset(columns)
                    else "COALESCE(quantity, 0)"
                    if "quantity" in columns
                    else "COALESCE(quantity_shipped, 0)"
                    if "quantity_shipped" in columns
                    else None
                )
                status_expr = (
                    "COALESCE(status, shipment_status, '')"
                    if {"status", "shipment_status"}.issubset(columns)
                    else "COALESCE(status, '')"
                    if "status" in columns
                    else "COALESCE(shipment_status, '')"
                    if "shipment_status" in columns
                    else "''"
                )
                if not sku_expr or not quantity_expr:
                    return clear_fba_transit(refreshed)
                fba_df = pd.read_sql(
                    text(f"""
                        SELECT
                            UPPER(TRIM({sku_expr})) AS sku_norm,
                            SUM({quantity_expr}) AS in_transit_fba
                        FROM public.inventory_fba_inbound_shipments
                        WHERE user_id = :user_id
                          AND marketplace_id = :marketplace_id
                          AND UPPER(REPLACE({status_expr}, '-', '_')) = :fba_status
                        GROUP BY UPPER(TRIM({sku_expr}))
                    """),
                    con=amazon_engine,
                    params={
                        "user_id": int(user_id),
                        "marketplace_id": marketplace_id,
                        "fba_status": fba_status,
                    },
                )
            except Exception:
                return clear_fba_transit(refreshed)

            if fba_df.empty:
                fba_lookup = {}
            else:
                fba_df["sku_norm"] = fba_df["sku_norm"].astype(str).str.strip().str.upper()
                fba_df["in_transit_fba"] = pd.to_numeric(
                    fba_df["in_transit_fba"],
                    errors="coerce",
                ).fillna(0)
                fba_lookup = fba_df.set_index("sku_norm")["in_transit_fba"].to_dict()
            refreshed["sku_norm"] = refreshed["sku"].astype(str).str.strip().str.upper()
            refreshed["In Transit FBA"] = refreshed["sku_norm"].map(fba_lookup).fillna(0)
            refreshed.drop(columns=["sku_norm"], inplace=True, errors="ignore")

            if "In Transit AWD" not in refreshed.columns:
                refreshed["In Transit AWD"] = 0
            refreshed["In Transit FBA"] = pd.to_numeric(
                refreshed["In Transit FBA"],
                errors="coerce",
            ).fillna(0)
            refreshed["In Transit AWD"] = pd.to_numeric(
                refreshed["In Transit AWD"],
                errors="coerce",
            ).fillna(0)
            refreshed["In transit"] = refreshed["In Transit FBA"] + refreshed["In Transit AWD"]

            if "Projected Sales Total" in refreshed.columns:
                if "In stock" not in refreshed.columns:
                    refreshed["In stock"] = (
                        pd.to_numeric(refreshed.get("FBA", 0), errors="coerce").fillna(0)
                        + pd.to_numeric(refreshed.get("AWD", 0), errors="coerce").fillna(0)
                    )
                refreshed["In stock"] = pd.to_numeric(
                    refreshed["In stock"],
                    errors="coerce",
                ).fillna(0)
                refreshed["Shortfall Unit"] = (
                    pd.to_numeric(refreshed["Projected Sales Total"], errors="coerce").fillna(0)
                    - refreshed["In stock"]
                    - refreshed["In transit"]
                ).clip(lower=0)
                refreshed["To be Dispatch"] = refreshed["Shortfall Unit"].clip(lower=0)
                refreshed["SEA"] = refreshed["To be Dispatch"].clip(lower=0)
                refreshed["AIR"] = 0

            return refreshed

        def refresh_awd_in_transit_from_db(df: pd.DataFrame, ctry: str) -> pd.DataFrame:
            refreshed = df.copy()
            if amazon_engine is None or 'sku' not in refreshed.columns:
                return refreshed

            def clear_awd_transit(frame: pd.DataFrame) -> pd.DataFrame:
                frame = frame.copy()
                frame["In Transit AWD"] = 0
                if "In Transit FBA" not in frame.columns:
                    frame["In Transit FBA"] = 0
                frame["In Transit FBA"] = pd.to_numeric(frame["In Transit FBA"], errors="coerce").fillna(0)
                frame["In transit"] = frame["In Transit FBA"]
                return frame

            marketplace_id = INVENTORY_MARKETPLACE_BY_COUNTRY.get(ctry.strip().lower())
            if not marketplace_id:
                return refreshed

            try:
                awd_df = pd.read_sql(
                    text("""
                        SELECT
                            UPPER(TRIM(sku)) AS sku_norm,
                            SUM(COALESCE(expected_unit_quantity, 0)) AS in_transit_awd
                        FROM public.inventory_awd_inbound_shipments
                        WHERE user_id = :user_id
                          AND marketplace_id = :marketplace_id
                          AND COALESCE(expected_unit_quantity, 0) > 0
                          AND UPPER(REPLACE(COALESCE(shipment_status, ''), '-', '_')) NOT IN ('CANCELLED', 'CLOSED', 'DELIVERED')
                        GROUP BY UPPER(TRIM(sku))
                    """),
                    con=amazon_engine,
                    params={
                        "user_id": int(user_id),
                        "marketplace_id": marketplace_id,
                    },
                )
            except Exception:
                return clear_awd_transit(refreshed)

            if awd_df.empty:
                awd_lookup = {}
            else:
                awd_df["sku_norm"] = awd_df["sku_norm"].astype(str).str.strip().str.upper()
                awd_df["in_transit_awd"] = pd.to_numeric(
                    awd_df["in_transit_awd"],
                    errors="coerce",
                ).fillna(0)
                awd_lookup = awd_df.set_index("sku_norm")["in_transit_awd"].to_dict()
            refreshed["sku_norm"] = refreshed["sku"].astype(str).str.strip().str.upper()
            refreshed["In Transit AWD"] = refreshed["sku_norm"].map(awd_lookup).fillna(0)
            refreshed.drop(columns=["sku_norm"], inplace=True, errors="ignore")

            if "In Transit FBA" not in refreshed.columns:
                refreshed["In Transit FBA"] = 0
            refreshed["In Transit FBA"] = pd.to_numeric(
                refreshed["In Transit FBA"],
                errors="coerce",
            ).fillna(0)
            refreshed["In Transit AWD"] = pd.to_numeric(
                refreshed["In Transit AWD"],
                errors="coerce",
            ).fillna(0)
            refreshed["In transit"] = refreshed["In Transit FBA"] + refreshed["In Transit AWD"]

            if "Projected Sales Total" in refreshed.columns:
                if "In stock" not in refreshed.columns:
                    refreshed["In stock"] = (
                        pd.to_numeric(refreshed.get("FBA", 0), errors="coerce").fillna(0)
                        + pd.to_numeric(refreshed.get("AWD", 0), errors="coerce").fillna(0)
                    )
                refreshed["In stock"] = pd.to_numeric(
                    refreshed["In stock"],
                    errors="coerce",
                ).fillna(0)
                refreshed["Shortfall Unit"] = (
                    pd.to_numeric(refreshed["Projected Sales Total"], errors="coerce").fillna(0)
                    - refreshed["In stock"]
                    - refreshed["In transit"]
                ).clip(lower=0)
                refreshed["To be Dispatch"] = refreshed["Shortfall Unit"].clip(lower=0)
                refreshed["SEA"] = refreshed["To be Dispatch"].clip(lower=0)
                refreshed["AIR"] = 0

            return refreshed

        def build_global_dispatch_file(frames: list[pd.DataFrame]) -> BytesIO:
            combined_df = pd.concat(frames, ignore_index=True)
            forecast_columns = get_forecast_columns(combined_df)

            # ✅ ADD HERE
            if 'sku' in combined_df.columns:
                sku_df = (
                    combined_df.groupby('Product Name')['sku']
                    .apply(lambda x: ', '.join(sorted(set(str(v).strip() for v in x if str(v).strip()))))
                    .reset_index()
                )
            else:
                sku_df = None

            group_keys = ['Product Name']

            sum_cols = [
                'FBA',
                'AWD',
                'In Transit FBA',
                'In Transit AWD',
                'In stock',
                'In transit',
                'Projected Sales Total',
                'Shortfall Unit',
                'To be Dispatch',
                'SEA',
                'AIR',
                '__coverage_sales_divisor'
            ] + forecast_columns
            agg_spec = {c: 'sum' for c in sum_cols if c in combined_df.columns}

            if agg_spec:
                grouped = combined_df.groupby(group_keys, as_index=False).agg(agg_spec)
            else:
                grouped = combined_df[group_keys].drop_duplicates()

            if '__coverage_sales_divisor' in grouped.columns and 'In stock' in grouped.columns:
                denominator = pd.to_numeric(grouped['__coverage_sales_divisor'], errors='coerce')
                denominator = denominator.mask(denominator <= 0)
                numerator = (
                    pd.to_numeric(grouped['In stock'], errors='coerce').fillna(0)
                    + pd.to_numeric(grouped.get('In transit', 0), errors='coerce').fillna(0)
                )
                grouped['Inventory Coverage Ratio Before Dispatch'] = (
                    numerator / denominator
                ).round(2).where(denominator.notna(), "-")
                final_df = grouped.copy()
            elif (
                'Inventory Coverage Ratio Before Dispatch' in combined_df.columns and
                'In stock' in combined_df.columns
            ):
                def weighted_avg(group):
                    weight = (
                        pd.to_numeric(group['In stock'], errors='coerce').fillna(0)
                        + pd.to_numeric(group.get('In transit', 0), errors='coerce').fillna(0)
                    )
                    denom = weight.sum()
                    if denom <= 0:
                        return 0
                    ratio_num = pd.to_numeric(
                        group['Inventory Coverage Ratio Before Dispatch'],
                        errors='coerce',
                    ).fillna(0)
                    return (
                        ratio_num * weight
                    ).sum() / denom

                ratio_df = (
                    combined_df.groupby(group_keys)
                    .apply(weighted_avg)
                    .reset_index(name='Inventory Coverage Ratio Before Dispatch')
                )

                final_df = pd.merge(grouped, ratio_df, on=group_keys, how='left')
            else:
                final_df = grouped.copy()

            # ✅ ADD HERE
            if sku_df is not None:
                final_df = pd.merge(final_df, sku_df, on='Product Name', how='left')

            if (
                'Projected Sales Total' in final_df.columns and
                'FBA' in final_df.columns and
                (
                    'Shortfall Unit' not in final_df.columns or
                    'To be Dispatch' not in final_df.columns
                )
            ):
                if 'AWD' not in final_df.columns:
                    final_df['AWD'] = 0
                if 'In stock' not in final_df.columns:
                    final_df['In stock'] = final_df['FBA'] + final_df['AWD']
                if 'In transit' not in final_df.columns:
                    final_df['In transit'] = 0
                final_df['Shortfall Unit'] = (
                    final_df['Projected Sales Total']
                    - final_df['In stock']
                    - final_df['In transit']
                ).clip(lower=0)
                final_df['To be Dispatch'] = final_df['Shortfall Unit'].clip(lower=0)
            if 'SEA' not in final_df.columns and 'Shortfall Unit' in final_df.columns:
                final_df['SEA'] = final_df['To be Dispatch'].clip(lower=0)
            if 'AIR' not in final_df.columns:
                final_df['AIR'] = 0

            ordered_cols = [
                'Product Name',
                'sku',
                'FBA',
                'AWD',
                'In Transit FBA',
                'In Transit AWD',
                'In stock',
                'In transit',
                'Projected Sales Total',
                'Inventory Coverage Ratio Before Dispatch',
                'Shortfall Unit',
                'To be Dispatch',
                'SEA',
                'AIR'
            ]
            final_df = final_df[[c for c in ordered_cols if c in final_df.columns]]

            total_row = {}
            for col in final_df.columns:
                if col == 'Product Name':
                    total_row[col] = 'Total'
                elif col == 'sku':
                    total_row[col] = ''
                elif col in [
                    'FBA',
                    'AWD',
                    'In Transit FBA',
                    'In Transit AWD',
                    'In stock',
                    'In transit',
                    'Projected Sales Total',
                    'Shortfall Unit',
                    'To be Dispatch',
                    'SEA',
                    'AIR'
                ]:
                    total_row[col] = float(final_df[col].sum()) if col in final_df.columns else 0
                elif col == 'Inventory Coverage Ratio Before Dispatch':
                    total_row[col] = ''
                else:
                    total_row[col] = ''

            final_df = pd.concat([final_df, pd.DataFrame([total_row])], ignore_index=True)

            output = BytesIO()
            with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
                final_df.to_excel(writer, index=False, sheet_name='Dispatch')

                workbook = writer.book
                worksheet = writer.sheets['Dispatch']

                number_format = workbook.add_format({'num_format': '#,##0.##'})
                header_format = workbook.add_format({
                    'bold': True,
                    'align': 'center',
                    'valign': 'vcenter'
                })

                for col_idx, col_name in enumerate(final_df.columns):
                    worksheet.write(0, col_idx, col_name, header_format)

                    if col_name in [
                        'FBA',
                        'AWD',
                        'Projected Sales Total',
                    'Inventory Coverage Ratio Before Dispatch',
                    'Shortfall Unit',
                    'To be Dispatch',
                    'SEA',
                    'AIR'
                    ]:
                        worksheet.set_column(col_idx, col_idx, 22, number_format)
                    elif col_name == 'Product Name':
                        worksheet.set_column(col_idx, col_idx, 40)
                    elif col_name == 'sku':
                        worksheet.set_column(col_idx, col_idx, 20)
                    else:
                        worksheet.set_column(col_idx, col_idx, 18)

            output.seek(0)
            return output

        # ---------- GLOBAL ----------
        if country.lower() == 'global':
            uk_row = fetch_latest_stored_file(user_id, 'uk')
            us_row = fetch_latest_stored_file(user_id, 'us')

            if not uk_row and not us_row:
                return jsonify({'error': 'No UK or US forecast files found in DB'}), 404

            frames = []

            for source_country, row in (('uk', uk_row), ('us', us_row)):
                if not row:
                    continue

                _, _, data_bytes = row
                if not data_bytes:
                    continue

                df = read_dispatch_dataframe(data_bytes)
                df = exclude_discontinued_dispatch_skus(df, source_country)
                df = clean_dispatch_dataframe(df)
                df = refresh_fba_in_transit_from_db(df, source_country)
                df = refresh_awd_in_transit_from_db(df, source_country)
                df = apply_rolling_dispatch_plan(df, source_country)
                df = recalculate_coverage_before_dispatch(df, source_country)

                if not df.empty:
                    frames.append(df)

            if not frames:
                return jsonify({'error': 'No readable UK/US dispatch data found in DB'}), 404

            output = build_global_dispatch_file(frames)

            return send_file(
                output,
                download_name='global_dispatch.xlsx',
                mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                as_attachment=False
            )

        # ---------- NON-GLOBAL ----------
        row = fetch_latest_stored_file(user_id, country.lower())
        if not row:
            return jsonify({
                'error': 'Forecast file not found in DB. Please generate inventory forecast first!'
            }), 404

        filename, content_type, data_bytes = row

        if not data_bytes:
            return jsonify({'error': 'Stored file is empty/corrupt'}), 500

        # df = read_dispatch_dataframe(data_bytes)
        # df = clean_dispatch_dataframe(df)
        # df = refresh_fba_in_transit_from_db(df, country.lower())
        # df = refresh_awd_in_transit_from_db(df, country.lower())
        # df = apply_rolling_dispatch_plan(df, country.lower())

        df = read_dispatch_dataframe(data_bytes)
        df = exclude_discontinued_dispatch_skus(df, country.lower())

        # print("\n========== DISPATCH DEBUG ==========")
        # print("Requested month:", requested_month)
        # print("Requested year:", requested_year)
        # print("Stored file:", filename)
        # print("RAW COLUMNS:")
        # print(df.columns.tolist())

        # print("\nFORECAST COLUMNS FOUND:")
        # print(get_forecast_columns(df))
        # print("====================================\n")

        df = clean_dispatch_dataframe(df)
        df = refresh_fba_in_transit_from_db(df, country.lower())
        df = refresh_awd_in_transit_from_db(df, country.lower())
        df = apply_rolling_dispatch_plan(df, country.lower())

        df = recalculate_coverage_before_dispatch(df, country.lower())
        output = build_global_dispatch_file([df])

        dispatch_bytes = output.getvalue()
        dispatch_filename = (
            f"dispatch_{user_id}_{country.lower()}_"
            f"{requested_month}_{requested_year}.xlsx"
        )

        save_dispatch_query = text("""
            INSERT INTO public.stored_files
            (
                user_id,
                country,
                kind,
                month,
                year,
                filename,
                content_type,
                data,
                created_at
            )
            VALUES
            (
                :user_id,
                :country,
                'dispatch',
                :month,
                :year,
                :filename,
                :content_type,
                :data,
                NOW()
            )
            ON CONFLICT ON CONSTRAINT uq_stored_files_period
            DO UPDATE SET
                filename = EXCLUDED.filename,
                content_type = EXCLUDED.content_type,
                data = EXCLUDED.data,
                created_at = NOW()
        """)

        with engine.begin() as conn:
            conn.execute(
                save_dispatch_query,
                {
                    "user_id": user_id,
                    "country": country.lower(),
                    "month": requested_month,
                    "year": str(requested_year),
                    "filename": dispatch_filename,
                    "content_type": (
                        "application/vnd.openxmlformats-officedocument."
                        "spreadsheetml.sheet"
                    ),
                    "data": dispatch_bytes,
                }
            )

        output.seek(0)

        return send_file(
            output,
            download_name=dispatch_filename,
            mimetype=(
                "application/vnd.openxmlformats-officedocument."
                "spreadsheetml.sheet"
            ),
            as_attachment=False
        )

    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401
    except ValueError as ve:
        return jsonify({'error': str(ve)}), 400
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    

@dashboard_bp.route('/getDispatchfile2', methods=['GET'])
def getDispatchfile2():

    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error':'Authorization token missing'}),401

    token = auth_header.split(' ')[1]

    try:
        payload,user_id,member_id = get_effective_user_id_from_token(token)

        country=request.args.get('country')
        month=request.args.get('month')
        year=request.args.get('year')

        if not country or not month or not year:
            return jsonify({'error':'Missing parameters'}),400


        query=text("""
        SELECT filename,content_type,data
        FROM public.stored_files
        WHERE user_id=:user_id
        AND LOWER(country)=LOWER(:country)
        AND kind='purchase_order'
        AND LOWER(month)=LOWER(:month)
        AND year=:year
        ORDER BY id DESC
        LIMIT 1
        """)

        with engine.connect() as conn:
            row=conn.execute(query,{
                "user_id":user_id,
                "country":country.lower(),
                "month":month.lower(),
                "year":str(year)
            }).fetchone()

        if not row:
            return jsonify({'error':'Purchase order file not found'}),404

        filename,content_type,data_bytes=row

        if isinstance(data_bytes,memoryview):
            data_bytes=data_bytes.tobytes()

        return send_file(
            BytesIO(data_bytes),
            download_name=filename,
            mimetype=content_type or
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            as_attachment=False
        )

    except jwt.ExpiredSignatureError:
        return jsonify({'error':'Token expired'}),401
    except jwt.InvalidTokenError:
        return jsonify({'error':'Invalid token'}),401
    except Exception as e:
        return jsonify({'error':str(e)}),500
    
def merge_dispatch_files(file_uk, file_us):
    df_uk = pd.read_excel(file_uk)
    df_us = pd.read_excel(file_us)

    dispatch_column_aliases = {
        'Inventory at Month End': 'FBA',
        'total_onhand_quantity': 'AWD',
        'FBA.1': 'In Transit FBA',
        'AWD.1': 'In Transit AWD',
    }
    df_uk.rename(columns=dispatch_column_aliases, inplace=True)
    df_us.rename(columns=dispatch_column_aliases, inplace=True)

    # Align on the new schema
    common_cols = [
        'Product Name',
        'FBA',
        'AWD',
        'In Transit FBA',
        'In Transit AWD',
        'In stock',
        'In transit',
        'Projected Sales Total',
        'Last Month Sales(Units)',
        'Inventory Coverage Ratio Before Dispatch',
        'Shortfall Unit',
        'To be Dispatch',
        'SEA',
        'AIR'
    ]
    # Keep only the columns that exist in each file
    df_uk = df_uk[[c for c in common_cols if c in df_uk.columns]].copy()
    df_us = df_us[[c for c in common_cols if c in df_us.columns]].copy()

    for df in [df_uk, df_us]:
        if 'FBA' not in df.columns and 'Inventory at Month End' in df.columns:
            df['FBA'] = df['Inventory at Month End']
        if 'AWD' not in df.columns and 'total_onhand_quantity' in df.columns:
            df['AWD'] = df['total_onhand_quantity']

    df_combined = pd.concat([df_uk, df_us], ignore_index=True)

    # Coerce numerics
    for col in [
        'FBA',
        'AWD',
        'In Transit FBA',
        'In Transit AWD',
        'In stock',
        'In transit',
        'Projected Sales Total',
        'Shortfall Unit',
        'To be Dispatch',
        'SEA',
        'AIR'
    ]:
        if col in df_combined.columns:
            df_combined[col] = pd.to_numeric(df_combined[col], errors='coerce').fillna(0)

    if 'FBA' not in df_combined.columns:
        df_combined['FBA'] = 0
    if 'AWD' not in df_combined.columns:
        df_combined['AWD'] = 0
    df_combined['In stock'] = df_combined['FBA'] + df_combined['AWD']
    if 'In transit' not in df_combined.columns:
        df_combined['In transit'] = 0

    if (
        'Projected Sales Total' in df_combined.columns and
        'FBA' in df_combined.columns
    ):
        df_combined['Shortfall Unit'] = (
            df_combined['Projected Sales Total']
            - df_combined['In stock']
            - df_combined['In transit']
        ).clip(lower=0)
        df_combined['To be Dispatch'] = df_combined['Shortfall Unit'].clip(lower=0)
    if 'SEA' not in df_combined.columns:
        df_combined['SEA'] = df_combined['To be Dispatch'].clip(lower=0)
    if 'AIR' not in df_combined.columns:
        df_combined['AIR'] = 0
    if (
        {'SEA', 'AIR', 'To be Dispatch'}.issubset(df_combined.columns) and
        not (
            df_combined['SEA'].fillna(0).round().astype(int)
            + df_combined['AIR'].fillna(0).round().astype(int)
        ).equals(df_combined['To be Dispatch'].fillna(0).round().astype(int))
    ):
        df_combined['SEA'] = df_combined['To be Dispatch'].clip(lower=0)
        df_combined['AIR'] = 0

    # Group sums
    agg_spec = {}
    for col in [
        'FBA',
        'AWD',
        'In Transit FBA',
        'In Transit AWD',
        'In stock',
        'In transit',
        'Projected Sales Total',
        'Shortfall Unit',
        'To be Dispatch',
        'SEA',
        'AIR',
        '__coverage_sales_divisor'
    ]:
        if col in df_combined.columns:
            agg_spec[col] = 'sum'
    grouped = df_combined.groupby('Product Name', as_index=False).agg(agg_spec) if agg_spec else df_combined[['Product Name']].drop_duplicates()

    # Coverage ratio from summed stock+transit over summed last-month sales.
    if '__coverage_sales_divisor' in grouped.columns and 'In stock' in grouped.columns:
        denominator = pd.to_numeric(grouped['__coverage_sales_divisor'], errors='coerce')
        denominator = denominator.mask(denominator <= 0)
        numerator = (
            pd.to_numeric(grouped['In stock'], errors='coerce').fillna(0)
            + pd.to_numeric(grouped.get('In transit', 0), errors='coerce').fillna(0)
        )
        grouped['Inventory Coverage Ratio Before Dispatch'] = (
            numerator / denominator
        ).round(2).where(denominator.notna(), "-")
        final_df = grouped.copy()
    elif 'Inventory Coverage Ratio Before Dispatch' in df_combined.columns and 'In stock' in df_combined.columns:
        def weighted_avg(df):
            weight = (
                pd.to_numeric(df['In stock'], errors='coerce').fillna(0)
                + pd.to_numeric(df.get('In transit', 0), errors='coerce').fillna(0)
            )
            denom = weight.sum()
            if denom <= 0:
                return 0
            ratio_num = pd.to_numeric(df['Inventory Coverage Ratio Before Dispatch'], errors='coerce').fillna(0)
            return (ratio_num * weight).sum() / denom

        ratio_df = (
            df_combined
            .groupby('Product Name', as_index=False)
            .apply(weighted_avg)
            .rename(columns={None: 'Inventory Coverage Ratio Before Dispatch'})
        )
        final_df = pd.merge(grouped, ratio_df, on='Product Name', how='left')
        final_df['Inventory Coverage Ratio Before Dispatch'] = final_df['Inventory Coverage Ratio Before Dispatch'].apply(
            lambda x: "-" if pd.isna(x) or x == 0 else round(float(x), 2)
        )
    else:
        final_df = grouped.copy()

    if (
        'Projected Sales Total' in final_df.columns and
        'FBA' in final_df.columns
    ):
        if 'AWD' not in final_df.columns:
            final_df['AWD'] = 0
        if 'In stock' not in final_df.columns:
            final_df['In stock'] = final_df['FBA'] + final_df['AWD']
        if 'In transit' not in final_df.columns:
            final_df['In transit'] = 0
        final_df['Shortfall Unit'] = (
            final_df['Projected Sales Total']
            - final_df['In stock']
            - final_df['In transit']
        ).clip(lower=0)
        final_df['To be Dispatch'] = final_df['Shortfall Unit'].clip(lower=0)
    if 'SEA' not in final_df.columns:
        final_df['SEA'] = final_df['To be Dispatch'].clip(lower=0)
    if 'AIR' not in final_df.columns:
        final_df['AIR'] = 0

    # Total row
    total_row = {'Product Name': 'Total'}
    for col in [
        'FBA',
        'AWD',
        'In Transit FBA',
        'In Transit AWD',
        'In stock',
        'In transit',
        'Projected Sales Total',
        'Shortfall Unit',
        'To be Dispatch',
        'SEA',
        'AIR'
    ]:
        if col in final_df.columns and pd.api.types.is_numeric_dtype(final_df[col]):
            total_row[col] = final_df[col].sum()
    if 'Inventory Coverage Ratio Before Dispatch' in final_df.columns:
        total_row['Inventory Coverage Ratio Before Dispatch'] = ''

    final_df = pd.concat([final_df, pd.DataFrame([total_row])], ignore_index=True)
    return final_df


@dashboard_bp.route('/purchase_order', methods=['POST'])
def PO_generated():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token missing'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    month = request.form.get('month') or request.args.get('month')
    year = request.form.get('year') or request.args.get('year')
    country = request.form.get('country') or request.args.get('country')

    if not month or not year or not country:
        return jsonify({'error': 'Month, year and country required'}), 400

    try:
        month_clean = month.strip().title()
        month_name = datetime.strptime(month_clean, "%B").strftime("%B")
        month_db = month_name.lower()
        year_db = str(int(year))
        country_db = country.strip().lower()
    except Exception:
        return jsonify({'error': 'Invalid month/year'}), 400

    forecast_query = text("""
        SELECT filename, data
        FROM public.stored_files
        WHERE user_id = :user_id
          AND LOWER(country) = LOWER(:country)
          AND kind = 'inventory_forecast'
          AND LOWER(month) = LOWER(:month)
          AND year = :year
        ORDER BY id DESC
        LIMIT 1
    """)

    with engine.connect() as conn:
        row = conn.execute(forecast_query, {
            "user_id": user_id,
            "country": country_db,
            "month": month_db,
            "year": year_db
        }).fetchone()

    if not row:
        return jsonify({'error': 'Inventory forecast not found'}), 404

    from app.services.forecast_service import generate_forecast_for_user
    refreshed = generate_forecast_for_user(
        user_id=user_id, country=country_db, mv=month_db, year=year_db,
        send_email=False,
    )
    if not refreshed.get("success"):
        return jsonify({'error': refreshed.get("error", "Unable to refresh inventory forecast")}), 500
    with engine.connect() as conn:
        row = conn.execute(forecast_query, {
            "user_id": user_id, "country": country_db,
            "month": month_db, "year": year_db,
        }).fetchone()

    _, data_bytes = row

    if isinstance(data_bytes, memoryview):
        data_bytes = data_bytes.tobytes()

    try:
        inventory_df = pd.read_excel(BytesIO(data_bytes), sheet_name='Dispatch', header=6)
    except Exception as e:
        return jsonify({'error': f'Unable to read Dispatch sheet: {str(e)}'}), 400

    inventory_df.columns = [str(c).strip() for c in inventory_df.columns]

    for col in ['FBA', 'AWD', 'In transit', 'Projected Sales Total', 'SEA', 'AIR']:
        if col in inventory_df.columns:
            inventory_df[col] = pd.to_numeric(inventory_df[col], errors='coerce').fillna(0)

    if {'FBA', 'AWD', 'Projected Sales Total'}.issubset(inventory_df.columns):
        inventory_df['In stock'] = inventory_df['FBA'] + inventory_df['AWD']
        if 'In transit' not in inventory_df.columns:
            inventory_df['In transit'] = 0
        inventory_df['Shortfall Unit'] = (
            inventory_df['Projected Sales Total']
            - inventory_df['In stock']
            - inventory_df['In transit']
        ).clip(lower=0)
        inventory_df['To be Dispatch'] = inventory_df['Shortfall Unit'].clip(lower=0)
        if 'SEA' not in inventory_df.columns:
            inventory_df['SEA'] = inventory_df['To be Dispatch']
        if 'AIR' not in inventory_df.columns:
            inventory_df['AIR'] = 0
        if not (
            inventory_df['SEA'].fillna(0).round().astype(int)
            + inventory_df['AIR'].fillna(0).round().astype(int)
        ).equals(inventory_df['To be Dispatch'].fillna(0).round().astype(int)):
            inventory_df['SEA'] = inventory_df['To be Dispatch']
            inventory_df['AIR'] = 0

    if {'SEA', 'AIR'}.issubset(inventory_df.columns):
        inventory_df['Dispatch'] = (
            pd.to_numeric(inventory_df['SEA'], errors='coerce').fillna(0)
            + pd.to_numeric(inventory_df['AIR'], errors='coerce').fillna(0)
        )
    elif 'Dispatch' not in inventory_df.columns and 'To be Dispatch' in inventory_df.columns:
        inventory_df['Dispatch'] = (
            pd.to_numeric(inventory_df['To be Dispatch'], errors='coerce')
            .fillna(0)
            .clip(lower=0)
        )
    elif 'Dispatch' not in inventory_df.columns and 'Shortfall Unit' in inventory_df.columns:
        inventory_df['Dispatch'] = (
            pd.to_numeric(inventory_df['Shortfall Unit'], errors='coerce')
            .fillna(0)
            .clip(lower=0)
        )

    if 'sku' not in inventory_df.columns or 'Dispatch' not in inventory_df.columns:
        return jsonify({
            'error': f"Required columns missing in Dispatch sheet. Found: {list(inventory_df.columns)}"
        }), 400

    inventory_df['sku'] = inventory_df['sku'].astype(str).str.strip()
    inventory_df['Dispatch'] = pd.to_numeric(inventory_df['Dispatch'], errors='coerce').fillna(0)

    if 'Product Name' not in inventory_df.columns:
        inventory_df['Product Name'] = ''

    inventory_df['Product Name'] = inventory_df['Product Name'].astype(str).str.strip()
    inventory_df = exclude_discontinued_sku_rows(
        inventory_df,
        user_id=user_id,
        country=country_db,
        sku_column="sku",
        product_name_column="Product Name",
    )

    inventory_df = inventory_df[
        ~inventory_df['sku'].astype(str).str.lower().str.contains('total', na=False)
    ].copy()

    inventory_df = inventory_df[
        inventory_df['sku'].notna() & (inventory_df['sku'] != '')
    ].copy()

    sku_table = f"sku_{user_id}_data_table"

    try:
        sku_df = pd.read_sql_table(sku_table, engine)
    except Exception:
        return jsonify({'error': f"{sku_table} not found"}), 404

    sku_column = f"sku_{country_db}"
    if sku_column not in sku_df.columns:
        return jsonify({'error': f"{sku_column} column missing"}), 400

    sku_df = sku_df.copy()
    sku_df.rename(columns={sku_column: 'sku'}, inplace=True)
    sku_df['sku'] = sku_df['sku'].astype(str).str.strip()

    # Prefer marketplace-specific stock; legacy stock is a fallback only for old schemas.
    region_stock = f'local_stock_{country_db}'
    if region_stock in sku_df.columns:
        sku_df['local_stock'] = sku_df[region_stock]

    for col in ['local_stock', 'in_transit_units', 'price']:
        if col in sku_df.columns:
            sku_df[col] = pd.to_numeric(sku_df[col], errors='coerce').fillna(0)
        else:
            sku_df[col] = 0

    if 'product_name' not in sku_df.columns:
        sku_df['product_name'] = ''

    sku_df['product_name'] = sku_df['product_name'].fillna('').astype(str).str.strip()

    current_transit_df = pd.DataFrame(columns=['sku', 'Current Inventory Total Transit'])
    current_inventory_table = f"currentinventory_{user_id}_{country_db}_{month_db}{year_db}_table"

    try:
        with engine.connect() as conn:
            current_inventory_exists = table_exists(conn, current_inventory_table)

        if current_inventory_exists:
            current_inventory_df = pd.read_sql_table(current_inventory_table, engine)
            current_inventory_columns = set(current_inventory_df.columns)
            current_sku_col = next(
                (
                    col for col in ['SKU', 'sku', 'seller_sku', 'msku']
                    if col in current_inventory_columns
                ),
                None
            )
            current_transit_col = next(
                (
                    col for col in ['total_transit', 'Total Transit', 'In Transit Units']
                    if col in current_inventory_columns
                ),
                None
            )

            if current_sku_col and current_transit_col:
                current_transit_df = current_inventory_df[
                    [current_sku_col, current_transit_col]
                ].copy()
                current_transit_df.rename(
                    columns={
                        current_sku_col: 'sku',
                        current_transit_col: 'Current Inventory Total Transit'
                    },
                    inplace=True
                )
                current_transit_df['sku'] = current_transit_df['sku'].astype(str).str.strip()
                current_transit_df = current_transit_df[
                    current_transit_df['sku'].notna()
                    & (current_transit_df['sku'] != '')
                    & ~current_transit_df['sku'].str.lower().str.contains('total', na=False)
                ].copy()
                current_transit_df['Current Inventory Total Transit'] = pd.to_numeric(
                    current_transit_df['Current Inventory Total Transit'],
                    errors='coerce'
                ).fillna(0)
                current_transit_df = current_transit_df.groupby(
                    'sku',
                    as_index=False
                )['Current Inventory Total Transit'].sum()
    except Exception:
        current_transit_df = pd.DataFrame(columns=['sku', 'Current Inventory Total Transit'])

    merged_df = inventory_df.merge(
        sku_df[['sku', 'product_name', 'price', 'local_stock', 'in_transit_units']],
        on='sku',
        how='left'
    )

    merged_df.rename(columns={
        'product_name': 'Product Name DB',
        'price': 'Cost per Unit (in INR)',
        'local_stock': 'Current Inventory - Local Warehouse',
        'in_transit_units': 'In Transit Units'
    }, inplace=True)

    if not current_transit_df.empty:
        merged_df = merged_df.merge(current_transit_df, on='sku', how='left')
        merged_df['In Transit Units'] = pd.to_numeric(
            merged_df['Current Inventory Total Transit'],
            errors='coerce'
        ).fillna(merged_df['In Transit Units'])
        merged_df.drop(columns=['Current Inventory Total Transit'], inplace=True)

    merged_df['Product Name'] = merged_df['Product Name'].replace('', pd.NA)
    merged_df['Product Name'] = merged_df['Product Name'].fillna(merged_df.get('Product Name DB', ''))
    merged_df['Product Name'] = merged_df['Product Name'].fillna('').astype(str).str.strip()

    for col in [
        'Dispatch',
        'Current Inventory - Local Warehouse',
        'In Transit Units',
        'Cost per Unit (in INR)'
    ]:
        if col not in merged_df.columns:
            merged_df[col] = 0
        merged_df[col] = pd.to_numeric(merged_df[col], errors='coerce').fillna(0)

    merged_df['Dispatches UK'] = merged_df['Dispatch'] if country_db == 'uk' else 0
    merged_df['Dispatches Canada'] = merged_df['Dispatch'] if country_db == 'canada' else 0
    merged_df['Dispatches Amazon US'] = merged_df['Dispatch'] if country_db in ['us', 'amazon us', 'amazon_us'] else 0

    merged_df['Total Dispatches'] = (
        merged_df['Dispatches UK'] +
        merged_df['Dispatches Canada'] +
        merged_df['Dispatches Amazon US']
    )

    merged_df['PO to be raised'] = (
        merged_df['Total Dispatches']
        - merged_df['Current Inventory - Local Warehouse']
        - merged_df['In Transit Units']
    )

    merged_df['PO to be raised'] = pd.to_numeric(
        merged_df['PO to be raised'], errors='coerce'
    ).fillna(0).clip(lower=0)

    merged_df['PO Cost (in INR)'] = (
        merged_df['PO to be raised'] * merged_df['Cost per Unit (in INR)']
    )

    columns_required = [
        'sku',
        'Product Name',
        'Dispatches UK',
        'Dispatches Canada',
        'Dispatches Amazon US',
        'Total Dispatches',
        'Current Inventory - Local Warehouse',
        'In Transit Units',
        'PO to be raised',
        'Cost per Unit (in INR)',
        'PO Cost (in INR)'
    ]

    for col in columns_required:
        if col not in merged_df.columns:
            merged_df[col] = '' if col in ['sku', 'Product Name'] else 0

    final_df = merged_df[columns_required].copy()
    final_df.rename(columns={'sku': 'SKU'}, inplace=True)
    final_df.insert(0, 'Sno.', range(1, len(final_df) + 1))

    totals = final_df.sum(numeric_only=True)

    total_row = {
        'Sno.': '',
        'SKU': '',
        'Product Name': 'Total',
        'Dispatches UK': totals.get('Dispatches UK', 0),
        'Dispatches Canada': totals.get('Dispatches Canada', 0),
        'Dispatches Amazon US': totals.get('Dispatches Amazon US', 0),
        'Total Dispatches': totals.get('Total Dispatches', 0),
        'Current Inventory - Local Warehouse': totals.get('Current Inventory - Local Warehouse', 0),
        'In Transit Units': totals.get('In Transit Units', 0),
        'PO to be raised': totals.get('PO to be raised', 0),
        'Cost per Unit (in INR)': '',
        'PO Cost (in INR)': totals.get('PO Cost (in INR)', 0)
    }

    final_df = pd.concat([final_df, pd.DataFrame([total_row])], ignore_index=True)

    output = BytesIO()
    with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
        final_df.to_excel(writer, index=False, sheet_name='Purchase Order')
    output.seek(0)
    file_bytes = output.read()

    filename = f"purchase_order_{user_id}_{country_db}_{month_db}_{year_db}.xlsx"

    upsert_query = text("""
        INSERT INTO public.stored_files
        (user_id, country, kind, month, year, filename, content_type, data, created_at)
        VALUES (
            :user_id,
            :country,
            'purchase_order',
            :month,
            :year,
            :filename,
            'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            :data,
            NOW()
        )
        ON CONFLICT ON CONSTRAINT uq_stored_files_period
        DO UPDATE SET
            filename = EXCLUDED.filename,
            content_type = EXCLUDED.content_type,
            data = EXCLUDED.data,
            created_at = NOW()
    """)

    with engine.begin() as conn:
        conn.execute(upsert_query, {
            "user_id": user_id,
            "country": country_db,
            "month": month_db,
            "year": year_db,
            "filename": filename,
            "data": file_bytes
        })

    return jsonify({
        "message": "Purchase order generated and stored successfully",
        "filename": filename
    }), 200


@dashboard_bp.route('/global_purchase_order', methods=['GET'])
def global_PO_generated():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    month = request.args.get('month')
    year = request.args.get('year')

    if not month or not year:
        return jsonify({'error': 'Month and year must be provided'}), 400

    try:
        month_name = datetime.strptime(month.strip().title(), "%B").strftime("%B")
        month_db = month_name.lower()
        year_db = str(int(year))
    except Exception:
        return jsonify({'error': 'Invalid month or year format'}), 400

    def fetch_latest_po(country_code: str):
        q = text("""
            SELECT filename, content_type, data
            FROM public.stored_files
            WHERE user_id = :user_id
              AND LOWER(country) = LOWER(:country)
              AND kind = 'purchase_order'
              AND LOWER(month) = LOWER(:month)
              AND year = :year
            ORDER BY id DESC
            LIMIT 1
        """)

        with engine.connect() as conn:
            row = conn.execute(q, {
                "user_id": user_id,
                "country": country_code,
                "month": month_db,
                "year": year_db
            }).fetchone()

        if not row:
            return None

        filename, content_type, data_bytes = row[0], row[1], row[2]
        if isinstance(data_bytes, memoryview):
            data_bytes = data_bytes.tobytes()

        return filename, content_type, data_bytes

    def read_po_df(data_bytes: bytes) -> pd.DataFrame:
        df = pd.read_excel(BytesIO(data_bytes), sheet_name=0)
        df.columns = [str(c).strip() for c in df.columns]
        return df

    countries = ['uk', 'us']
    po_rows = {country: fetch_latest_po(country) for country in countries}
    country_files_found = [country for country, row in po_rows.items() if row]

    if not country_files_found:
        return jsonify({
            'error': 'No country-specific purchase order files found. Please generate UK and/or US purchase orders first.'
        }), 404

    global_df = pd.DataFrame()

    numeric_columns = [
        'Dispatches UK',
        'Dispatches Canada',
        'Dispatches Amazon US',
        'Total Dispatches',
        'Current Inventory - Local Warehouse',
        'In Transit Units',
        'PO to be raised',
        'Cost per Unit (in INR)',
        'PO Cost (in INR)'
    ]

    for country in country_files_found:
        try:
            _, _, data_bytes = po_rows[country]
            country_po_df = read_po_df(data_bytes)

            if 'Product Name' not in country_po_df.columns:
                return jsonify({'error': f'Product Name column missing in {country.upper()} purchase order file'}), 400

            if 'SKU' in country_po_df.columns and 'sku' not in country_po_df.columns:
                country_po_df.rename(columns={'SKU': 'sku'}, inplace=True)

            if 'PO to Be raised' in country_po_df.columns and 'PO to be raised' not in country_po_df.columns:
                country_po_df.rename(columns={'PO to Be raised': 'PO to be raised'}, inplace=True)

            if 'sku' not in country_po_df.columns:
                country_po_df['sku'] = ''

            country_po_df['sku'] = country_po_df['sku'].fillna('').astype(str).str.strip()
            country_po_df['Product Name'] = country_po_df['Product Name'].fillna('').astype(str).str.strip()
            country_po_df = exclude_discontinued_sku_rows(
                country_po_df,
                user_id=user_id,
                country=country,
                sku_column="sku",
                product_name_column="Product Name",
            )

            country_po_df = country_po_df[
                country_po_df['Product Name'].str.lower() != 'total'
            ].copy()

            for col in numeric_columns:
                if col not in country_po_df.columns:
                    country_po_df[col] = 0
                country_po_df[col] = pd.to_numeric(country_po_df[col], errors='coerce').fillna(0)

            merge_columns = ['sku', 'Product Name'] + numeric_columns
            country_data = country_po_df[merge_columns].copy()

            if global_df.empty:
                global_df = country_data.copy()
            else:
                global_df = pd.merge(
                    global_df,
                    country_data,
                    on='Product Name',
                    how='outer',
                    suffixes=('', '_new')
                )

                if 'sku_new' in global_df.columns:
                    global_df['sku'] = global_df['sku'].fillna('')
                    global_df['sku_new'] = global_df['sku_new'].fillna('')
                    global_df['sku'] = global_df['sku'].replace('', pd.NA).fillna(global_df['sku_new'])
                    global_df['sku'] = global_df['sku'].fillna('')
                    global_df.drop(columns=['sku_new'], inplace=True)

                for col in numeric_columns:
                    new_col = f'{col}_new'
                    if new_col in global_df.columns:
                        if col not in global_df.columns:
                            global_df[col] = 0
                        global_df[col] = global_df[col].fillna(0) + global_df[new_col].fillna(0)
                        global_df.drop(columns=[new_col], inplace=True)

        except Exception as e:
            return jsonify({'error': f'Error processing {country.upper()} file: {str(e)}'}), 500

    if global_df.empty:
        return jsonify({'error': 'No purchase order rows found to merge'}), 404

    if 'Dispatches UK' not in global_df.columns:
        global_df['Dispatches UK'] = 0
    if 'Dispatches Canada' not in global_df.columns:
        global_df['Dispatches Canada'] = 0
    if 'Dispatches Amazon US' not in global_df.columns:
        global_df['Dispatches Amazon US'] = 0
    if 'Current Inventory - Local Warehouse' not in global_df.columns:
        global_df['Current Inventory - Local Warehouse'] = 0
    if 'In Transit Units' not in global_df.columns:
        global_df['In Transit Units'] = 0
    if 'Cost per Unit (in INR)' not in global_df.columns:
        global_df['Cost per Unit (in INR)'] = 0

    global_df['Total Dispatches'] = (
        global_df['Dispatches UK'].fillna(0) +
        global_df['Dispatches Canada'].fillna(0) +
        global_df['Dispatches Amazon US'].fillna(0)
    )

    global_df['PO to be raised'] = (
        global_df['Total Dispatches'] -
        global_df['Current Inventory - Local Warehouse'].fillna(0) -
        global_df['In Transit Units'].fillna(0)
    ).clip(lower=0)

    global_df['PO Cost (in INR)'] = (
        global_df['PO to be raised'] * global_df['Cost per Unit (in INR)'].fillna(0)
    )

    numeric_to_sum = [
        'Dispatches UK',
        'Dispatches Canada',
        'Dispatches Amazon US',
        'Total Dispatches',
        'Current Inventory - Local Warehouse',
        'In Transit Units',
        'PO to be raised',
        'PO Cost (in INR)'
    ]

    agg_dict = {'sku': 'first'}
    for col in numeric_to_sum:
        agg_dict[col] = 'sum'
    agg_dict['Cost per Unit (in INR)'] = 'first'

    grouped_df = global_df.groupby('Product Name', as_index=False).agg(agg_dict)
    grouped_df['PO Cost (in INR)'] = grouped_df['PO to be raised'] * grouped_df['Cost per Unit (in INR)'].fillna(0)

    final_df = pd.DataFrame()
    final_df['Sno.'] = range(1, len(grouped_df) + 1)
    final_df['Product Name'] = grouped_df['Product Name']
    final_df['Dispatches UK'] = grouped_df.get('Dispatches UK', 0)
    final_df['Dispatches Canada'] = grouped_df.get('Dispatches Canada', 0)
    final_df['Dispatches Amazon US'] = grouped_df.get('Dispatches Amazon US', 0)
    final_df['Total Dispatches'] = grouped_df.get('Total Dispatches', 0)
    final_df['Current Inventory - Local Warehouse'] = grouped_df.get('Current Inventory - Local Warehouse', 0)
    final_df['In Transit Units'] = grouped_df.get('In Transit Units', 0)
    final_df['PO to be raised'] = grouped_df.get('PO to be raised', 0)
    final_df['Cost per Unit (in INR)'] = grouped_df.get('Cost per Unit (in INR)', 0)
    final_df['PO Cost (in INR)'] = grouped_df.get('PO Cost (in INR)', 0)

    total_row = {
        'Sno.': '',
        'Product Name': 'Total',
        'Dispatches UK': final_df['Dispatches UK'].sum(),
        'Dispatches Canada': final_df['Dispatches Canada'].sum(),
        'Dispatches Amazon US': final_df['Dispatches Amazon US'].sum(),
        'Total Dispatches': final_df['Total Dispatches'].sum(),
        'Current Inventory - Local Warehouse': final_df['Current Inventory - Local Warehouse'].sum(),
        'In Transit Units': final_df['In Transit Units'].sum(),
        'PO to be raised': final_df['PO to be raised'].sum(),
        'Cost per Unit (in INR)': '',
        'PO Cost (in INR)': final_df['PO Cost (in INR)'].sum(),
    }

    final_df = pd.concat([final_df, pd.DataFrame([total_row])], ignore_index=True)

    output = BytesIO()
    with pd.ExcelWriter(output, engine='xlsxwriter') as writer:
        final_df.to_excel(writer, index=False, sheet_name='Purchase Order')
    output.seek(0)
    file_bytes = output.read()

    filename = f"purchase_order_{user_id}_global_{month_db}_{year_db}.xlsx"

    upsert_query = text("""
        INSERT INTO public.stored_files
        (user_id, country, kind, month, year, filename, content_type, data, created_at)
        VALUES (
            :user_id,
            'global',
            'purchase_order',
            :month,
            :year,
            :filename,
            'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            :data,
            NOW()
        )
        ON CONFLICT ON CONSTRAINT uq_stored_files_period
        DO UPDATE SET
            filename = EXCLUDED.filename,
            content_type = EXCLUDED.content_type,
            data = EXCLUDED.data,
            created_at = NOW()
    """)

    with engine.begin() as conn:
        conn.execute(upsert_query, {
            "user_id": user_id,
            "month": month_db,
            "year": year_db,
            "filename": filename,
            "data": file_bytes
        })

    return jsonify({
        'message': 'Global Purchase Order generated successfully',
        'filename': filename,
        'records_count': len(final_df) - 1,
        'countries_processed': country_files_found,
        'file_type': 'global_purchase_order',
        'source': 'stored_files'
    }), 200


@dashboard_bp.route('/getGlobalDispatchfile', methods=['GET'])
def get_global_dispatch_file():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    month = request.args.get('month')
    year = request.args.get('year')

    if not month or not year:
        return jsonify({'error': 'Month and year must be provided'}), 400

    try:
        month_name = datetime.strptime(month.strip().title(), "%B").strftime("%B")
        month_db = month_name.lower()
        year_db = str(int(year))
    except Exception:
        return jsonify({'error': 'Invalid month or year format'}), 400

    def fetch_latest_file(country_code: str):
        filename = f"purchase_order_{user_id}_{country_code}_{month_db}_{year_db}.xlsx"

        q = text("""
            SELECT filename, content_type, data
            FROM public.stored_files
            WHERE user_id = :user_id
              AND LOWER(country) = LOWER(:country)
              AND kind = 'purchase_order'
              AND LOWER(month) = LOWER(:month)
              AND year = :year
              AND LOWER(filename) = LOWER(:filename)
            ORDER BY id DESC
            LIMIT 1
        """)

        with engine.connect() as conn:
            row = conn.execute(q, {
                "user_id": user_id,
                "country": country_code,
                "month": month_db,
                "year": year_db,
                "filename": filename
            }).fetchone()

        if not row:
            return None

        filename, content_type, data_bytes = row[0], row[1], row[2]
        if isinstance(data_bytes, memoryview):
            data_bytes = data_bytes.tobytes()

        return filename, content_type, data_bytes

    global_row = fetch_latest_file('global')
    if global_row:
        filename, content_type, data_bytes = global_row
        return send_file(
            BytesIO(data_bytes),
            as_attachment=True,
            download_name=filename,
            mimetype=content_type or 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )

    uk_row = fetch_latest_file('uk')
    us_row = fetch_latest_file('us')

    if uk_row and not us_row:
        filename, content_type, data_bytes = uk_row
        return send_file(
            BytesIO(data_bytes),
            as_attachment=True,
            download_name=filename,
            mimetype=content_type or 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )

    if us_row and not uk_row:
        filename, content_type, data_bytes = us_row
        return send_file(
            BytesIO(data_bytes),
            as_attachment=True,
            download_name=filename,
            mimetype=content_type or 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
        )

    return jsonify({
        'error': 'No purchase order files found. Please generate country-specific files first.'
    }), 404




@dashboard_bp.route('/getForecastFile', methods=['GET'])
def getForecastFile():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)

        country = request.args.get('country')
        month = request.args.get('month')
        year = request.args.get('year')

        if not country or not month or not year:
            return jsonify({'error': 'Missing country, month, or year parameters'}), 400

        try:
            month_name = datetime.strptime(month.strip().title(), "%B").strftime("%B")
            month_db = month_name.lower()
            year_db = str(int(year))
            country_db = country.strip().lower()
        except Exception:
            return jsonify({'error': 'Invalid month or year format'}), 400

        query = text("""
            SELECT filename, content_type, data
            FROM public.stored_files
            WHERE user_id = :user_id
              AND LOWER(country) = LOWER(:country)
              AND kind = 'inventory_forecast'
              AND LOWER(month) = LOWER(:month)
              AND year = :year
            ORDER BY id DESC
            LIMIT 1
        """)

        with engine.connect() as conn:
            row = conn.execute(query, {
                "user_id": user_id,
                "country": country_db,
                "month": month_db,
                "year": year_db
            }).fetchone()

        if not row:
            return jsonify({
                'error': 'Forecast file not found. Please generate inventory forecast first!'
            }), 404

        filename, content_type, data_bytes = row

        if isinstance(data_bytes, memoryview):
            data_bytes = data_bytes.tobytes()

        if not data_bytes:
            return jsonify({'error': 'Stored file is empty/corrupt'}), 500

        return send_file(
            BytesIO(data_bytes),
            download_name=filename or f"inventory_forecast_{user_id}_{country_db}_{month_db}_{year_db}.xlsx",
            mimetype=content_type or 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
            as_attachment=False
        )

    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    
       
def resolve_country(country, currency):
    country = (country or "").strip().lower()
    currency = (currency or "").strip().lower()

    if country == "global":
        if currency == "inr":
            return "global_inr"
        if currency == "gbp":
            return "global_gbp"
        if currency == "cad":
            return "global_cad"
        return "global"

    if country == "uk":
        if currency == "usd":
            return "uk_usd"
        return "uk"

    return country


MONTHS = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December"
]

QUARTER_MONTHS = {
    "quarter1": ["january", "february", "march"],
    "quarter2": ["april", "may", "june"],
    "quarter3": ["july", "august", "september"],
    "quarter4": ["october", "november", "december"]
}


def table_exists(db_session, table_name: str, schema: str = "public") -> bool:
    q = text("""
        SELECT EXISTS (
            SELECT 1
            FROM information_schema.tables
            WHERE table_schema = :schema
              AND table_name = :table_name
        )
    """)
    return bool(db_session.execute(q, {
        "schema": schema,
        "table_name": table_name
    }).scalar())

def get_gbp_to_usd_rate(month_value, year_value):
    try:
        with conv_engine.connect() as admin_conn:
            rate = admin_conn.execute(
                text("""
                    SELECT conversion_rate
                    FROM currency_conversion
                    WHERE LOWER(user_currency) = 'gbp'
                      AND LOWER(country) = 'us'
                      AND LOWER(selected_currency) = 'usd'
                      AND LOWER(month) = :month
                      AND year = :year
                    ORDER BY id DESC
                    LIMIT 1
                """),
                {
                    "month": str(month_value).lower().strip(),
                    "year": int(year_value),
                }
            ).scalar()

        return float(rate or 1)

    except Exception as e:
        return 1
    


@dashboard_bp.route('/cashflow', methods=['GET'])
def cashflow():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    month = request.args.get('month')
    year = request.args.get('year')
    country_param = request.args.get('country', '')

    currency_param = (
        request.args.get('currency')
        or request.args.get('homeCurrency')
        or ''
    ).lower().strip()

    if (country_param or '').lower().strip() == 'global' and not currency_param:
        currency_param = 'usd'

    country = resolve_country(country_param, currency_param)
    period_type = (request.args.get('period_type') or 'monthly').lower().strip()

    if not year:
        return jsonify({'error': 'Year must be provided'}), 400

    try:
        year = int(year)
    except ValueError:
        return jsonify({'error': 'Invalid year format. Provide year like 2026'}), 400

    def quarter_for_month(month_str: str):
        m = (month_str or '').lower()
        for q, months in QUARTER_MONTHS.items():
            if m in months:
                return q
        return None

    def prev_month_year(month_str: str, y: int):
        idx = MONTHS.index(month_str)
        if idx == 0:
            return "December", y - 1
        return MONTHS[idx - 1], y

    def prev_quarter(q: str):
        order = ["quarter1", "quarter2", "quarter3", "quarter4"]
        i = order.index(q)
        if i == 0:
            return "quarter4", -1
        return order[i - 1], 0

    if period_type == 'monthly' and not month:
        return jsonify({'error': 'Month must be provided for monthly period type'}), 400

    if period_type == 'quarterly' and not month:
        return jsonify({'error': 'Month must be provided for quarterly period type'}), 400

    month_name = None
    if month:
        try:
            month_name = datetime.strptime(month.strip().capitalize(), "%B").strftime("%B")
        except ValueError:
            return jsonify({
                'error': 'Invalid month format. Use full month names like January or january'
            }), 400

    db_session = SessionLocal()

    def empty_totals():
        return {
            'net_sales': 0,
            'gross_sales': 0,
            'advertising_total': 0,
            'amazon_fee': 0,
            'cm2_profit': 0,
            'total_cm2_profit': 0,
            'cost_of_unit_sold': 0,
            'otherwplatform': 0,
            'taxncredit': 0,
            'cashflow': 0,
            'rembursement_fee': 0,
            'quantity_total': 0,
            'selling_fees': 0,
            'fba_fees': 0,
            'promotional_rebates': 0
        }

    def find_total_row(df: pd.DataFrame):
        if 'product_name' in df.columns:
            product_series = df['product_name'].astype(str).str.strip()
            exact_total = df[product_series.str.lower().isin(['total', 'totals'])]
            if not exact_total.empty:
                return exact_total.tail(1)

            contains_total = df[product_series.str.contains('total', case=False, na=False)]
            if not contains_total.empty:
                return contains_total.tail(1)

        if 'sku' in df.columns:
            sku_series = df['sku'].astype(str).str.strip()
            exact_total = df[sku_series.str.lower().isin(['total', 'totals'])]
            if not exact_total.empty:
                return exact_total.tail(1)

        return None

    def get_months_to_process(period_type_value: str, month_name_value: str = None):
        if period_type_value == 'monthly':
            return [month_name_value]

        if period_type_value == 'quarterly':
            q = quarter_for_month(month_name_value)
            if not q:
                return []
            return [m.capitalize() for m in QUARTER_MONTHS[q]]

        if period_type_value in QUARTER_MONTHS:
            return [m.capitalize() for m in QUARTER_MONTHS[period_type_value]]

        if period_type_value == 'yearly':
            if year == datetime.now().year:
                return MONTHS[:max(datetime.now().month - 1, 0)]
            return MONTHS.copy()

        return []

    def find_monthly_table(user_id_value, record_country, year_value, month_name_value):
        record_country = (record_country or '').lower().strip()
        month_clean = month_name_value.lower()

        candidates = [
            f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}{year_value}_table",
            # f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}_{year_value}",
            f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}{year_value}",
            # f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}_{year_value}",
        ]

        for table_name in candidates:
            if table_exists(db_session, table_name):
                return table_name

        return None

    def get_countries_with_data(user_id_value, year_value, country_value, months_to_process):
        country_value = (country_value or '').lower().strip()

        if country_value == 'global':
            countries = set()

            for process_month in months_to_process:
                q = text("""
                    SELECT DISTINCT LOWER(country)
                    FROM upload_history
                    WHERE user_id = :user_id
                      AND LOWER(month) = LOWER(:month)
                      AND year = :year
                      AND LOWER(country) IN ('uk', 'us')
                """)
                rows = db_session.execute(q, {
                    'user_id': user_id_value,
                    'month': process_month,
                    'year': year_value
                }).fetchall()

                for row in rows:
                    if row[0]:
                        countries.add(str(row[0]).strip().lower())

                for c in ['uk', 'us']:
                    if find_monthly_table(user_id_value, c, year_value, process_month):
                        countries.add(c)

            return countries

        return {country_value}

    def load_table_dataframe(table_name: str):
        with engine.connect() as conn:
            return pd.read_sql(text(f'SELECT * FROM "{table_name}"'), conn)

   

    def extract_totals(cashflow_df: pd.DataFrame):
        if cashflow_df.empty:
            return None, []

        column_map = {
            'net_sales': 'net_sales',
            'gross_sales': 'gross_sales',
            'advertising_total': 'advertising_total',
            'amazon_fee': 'amazon_fee',
            'cm2_profit': 'cm2_profit',
            'total_cm2_profit': 'total_cm2_profit',
            'cost_of_unit_sold': 'cost_of_unit_sold',
            'otherwplatform': 'platform_fee',
            'taxncredit': 'tex_and_credits',
            'rembursement_fee': 'rembursement_fee',
            'quantity_total': 'total_quantity',
            'selling_fees': 'selling_fees',
            'fba_fees': 'fba_fees',
            'promotional_rebates': 'promotional_rebates'
        }

        # Optional backward compatibility
        if 'cost_of_unit_sold' not in cashflow_df.columns and 'cogs' in cashflow_df.columns:
            cashflow_df['cost_of_unit_sold'] = cashflow_df['cogs']

        if 'cm2_profit' not in cashflow_df.columns and 'profit' in cashflow_df.columns:
            cashflow_df['cm2_profit'] = cashflow_df['profit']

        # Convert mapped table columns to numeric
        for response_key, table_col in column_map.items():
            if table_col in cashflow_df.columns:
                cashflow_df[table_col] = pd.to_numeric(
                    cashflow_df[table_col],
                    errors='coerce'
                ).fillna(0)

        total_row = find_total_row(cashflow_df)
        source_df = total_row if total_row is not None and not total_row.empty else cashflow_df

        def get_total(response_key):
            table_col = column_map.get(response_key)

            if not table_col or table_col not in source_df.columns:
                return 0

            if total_row is not None and not total_row.empty:
                return float(source_df[table_col].iloc[0] or 0)

            return float(source_df[table_col].sum() or 0)

        amazon_fee_value = get_total('amazon_fee')

        totals = {
            'net_sales': get_total('net_sales'),
            'gross_sales': get_total('gross_sales'),
            'promotional_rebates': get_total('promotional_rebates'),
            'quantity_total': get_total('quantity_total'),
            'advertising_total': get_total('advertising_total'),
            'selling_fees': get_total('selling_fees'),
            'fba_fees': get_total('fba_fees'),

            # amazon_fee is stored positive in SKU monthly table,
            # but it should behave like a fee/deduction in the response.
            'amazon_fee': -abs(amazon_fee_value),

            'cm2_profit': get_total('cm2_profit'),
            'total_cm2_profit': get_total('total_cm2_profit'),
            'cost_of_unit_sold': get_total('cost_of_unit_sold'),
            'rembursement_fee': get_total('rembursement_fee'),
            'taxncredit': get_total('taxncredit'),

            # platform_fee already has correct original sign in table.
            # Do not force it negative.
            'otherwplatform': get_total('otherwplatform'),

            'cashflow': 0,
        }

        totals['cashflow'] = totals['cost_of_unit_sold'] + totals['total_cm2_profit']

        if 'date' in cashflow_df.columns:
            cashflow_df = cashflow_df.drop(columns=['date'])

        numeric_columns = cashflow_df.select_dtypes(include=['number']).columns
        for col in numeric_columns:
            cashflow_df[col] = cashflow_df[col].astype(float).round(2)

        data_records = []
        for record in cashflow_df.to_dict(orient='records'):
            clean_record = {}
            for key, value in record.items():
                if pd.isna(value) or value is None:
                    clean_record[key] = 0
                elif isinstance(value, str):
                    clean_record[key] = value
                else:
                    try:
                        clean_record[key] = float(value)
                    except Exception:
                        clean_record[key] = str(value)

            data_records.append(clean_record)

        return totals, add_per_unit_fields(data_records)

    def convert_uk_to_usd_if_needed(totals, record_country, process_month, year_value, country_value):
        if country_value == "global" and currency_param == "usd" and record_country == "uk":
            rate = get_gbp_to_usd_rate(process_month, year_value)

            money_keys = [
                'net_sales',
                'gross_sales',
                'promotional_rebates',
                'advertising_total',
                'selling_fees',
                'fba_fees',
                'amazon_fee',
                'cm2_profit',
                'total_cm2_profit',
                'cost_of_unit_sold',
                'rembursement_fee',
                'taxncredit',
                'otherwplatform'
            ]

            for key in money_keys:
                totals[key] *= rate

            totals['cashflow'] = totals['cost_of_unit_sold'] + totals['total_cm2_profit']

        return totals

    def add_totals(target, source):
        for key in target:
            target[key] += source.get(key, 0)

    def compute_cashflow_summary(
        user_id_value,
        year_value,
        country_value,
        period_type_value,
        month_name_value=None,
        custom_months_to_process=None
    ):
        combined_totals = empty_totals()
        all_cashflow_data = []
        processed_months = []

        months_to_process = (
            custom_months_to_process
            if custom_months_to_process is not None
            else get_months_to_process(period_type_value, month_name_value)
        )

        # Match YearlySKU: the US yearly table aggregates finalized months and
        # recalculates annual rates. Keep the previous-year comparison on its
        # matched months.
        if (
            country_value == 'us'
            and period_type_value == 'yearly'
            and custom_months_to_process is None
        ):
            yearly_table = f"skuwiseyearly_{user_id_value}_us_{year_value}_table"
            if table_exists(db_session, yearly_table):
                yearly_df = load_table_dataframe(yearly_table)
                yearly_totals, yearly_records = extract_totals(yearly_df)
                if yearly_totals is not None:
                    processed_months = [
                        m for m in months_to_process
                        if find_monthly_table(user_id_value, 'us', year_value, m)
                    ]
                    combined_totals = {
                        key: round(value, 2) for key, value in yearly_totals.items()
                    }
                    add_cashflow_summary_fields(combined_totals)
                    return combined_totals, [{
                        'country': 'us',
                        'period_type': 'yearly',
                        'month': None,
                        'table': yearly_table,
                        **combined_totals,
                        'monthly_details': [],
                        'data': yearly_records,
                    }], {
                        'processed_months': processed_months,
                        'year_months': processed_months,
                        'source_table': yearly_table,
                    }

        if not months_to_process:
            return combined_totals, [], {'processed_months': []}

        countries_with_data = get_countries_with_data(
            user_id_value=user_id_value,
            year_value=year_value,
            country_value=country_value,
            months_to_process=months_to_process
        )

        for record_country in countries_with_data:
            country_totals = empty_totals()
            country_monthly_details = []
            country_data_records = []

            for process_month in months_to_process:
                table_name = find_monthly_table(
                    user_id_value=user_id_value,
                    record_country=record_country,
                    year_value=year_value,
                    month_name_value=process_month
                )

                if not table_name:
                    continue

                if process_month not in processed_months:
                    processed_months.append(process_month)

                try:
                    cashflow_df = load_table_dataframe(table_name)
                    totals, data_records = extract_totals(cashflow_df)

                    if totals is None:
                        continue

                    try:
                        persist_per_unit_fields(engine, table_name, data_records)
                    except Exception:
                        logging.exception(
                            "Could not persist cashflow dashboard card columns for %s",
                            table_name,
                        )

                    totals = convert_uk_to_usd_if_needed(
                        totals=totals,
                        record_country=record_country,
                        process_month=process_month,
                        year_value=year_value,
                        country_value=country_value
                    )

                    add_totals(combined_totals, totals)
                    add_totals(country_totals, totals)

                    country_monthly_details.append({
                        'month': process_month,
                        'table': table_name,
                        **{k: round(v, 2) for k, v in totals.items()}
                    })

                    if period_type_value == 'monthly':
                        country_data_records = data_records

                except Exception as e:
                    continue

            if any(float(v or 0) != 0 for v in country_totals.values()):
                all_cashflow_data.append({
                    'country': record_country,
                    'period_type': period_type_value,
                    'month': month_name_value if period_type_value == 'monthly' else None,
                    **{k: round(v, 2) for k, v in country_totals.items()},
                    'monthly_details': country_monthly_details,
                    'data': country_data_records
                })

        for key in combined_totals:
            combined_totals[key] = round(combined_totals[key], 2)

        add_cashflow_summary_fields(combined_totals)

        meta = {
            'processed_months': processed_months
        }

        if period_type_value == 'monthly':
            meta['month'] = month_name_value

        elif period_type_value == 'quarterly' or period_type_value in QUARTER_MONTHS:
            meta['quarter_months'] = processed_months

        elif period_type_value == 'yearly':
            meta['year_months'] = processed_months

        return combined_totals, all_cashflow_data, meta

    try:
        combined_totals, all_cashflow_data, meta = compute_cashflow_summary(
            user_id_value=user_id,
            year_value=year,
            country_value=country,
            period_type_value=period_type,
            month_name_value=month_name
        )

        if not all_cashflow_data:
            return jsonify({
                'error': 'No data found for the specified parameters',
                'searched_for': {
                    'user_id': user_id,
                    'year': year,
                    'country': country,
                    'original_country': country_param,
                    'currency': currency_param,
                    'period_type': period_type,
                    'month': month_name
                }
            }), 404

        prev_year = year
        prev_period_type = period_type
        prev_month_name = month_name

        if period_type == 'monthly':
            prev_month_name, prev_year = prev_month_year(month_name, year)

        elif period_type == 'quarterly':
            current_q = quarter_for_month(month_name)
            if current_q:
                prev_q, y_delta = prev_quarter(current_q)
                prev_period_type = prev_q
                prev_year = year + y_delta
                prev_month_name = None

        elif period_type in QUARTER_MONTHS:
            prev_q, y_delta = prev_quarter(period_type)
            prev_period_type = prev_q
            prev_year = year + y_delta
            prev_month_name = None

        elif period_type == 'yearly':
            prev_year = year - 1
            prev_month_name = None

        previous_summary = None
        previous_cashflow_data = []
        try:
            previous_custom_months = None

            if period_type == 'yearly':
                previous_custom_months = meta.get('processed_months', [])

            prev_totals, previous_cashflow_data, _ = compute_cashflow_summary(
                user_id_value=user_id,
                year_value=prev_year,
                country_value=country,
                period_type_value=prev_period_type,
                month_name_value=prev_month_name,
                custom_months_to_process=previous_custom_months
            )

            previous_summary = prev_totals

        except Exception as e:
            previous_summary = None

        add_cashflow_summary_fields(previous_summary)

        response_data = {
            'period_type': period_type,
            'year': year,
            'country': country,
            'summary': combined_totals,
            'previous_summary': previous_summary,
            'card_metrics': build_cashflow_card_metrics(
                combined_totals,
                previous_summary,
            ),
            'detailed_data': all_cashflow_data,
            'total_records': len(all_cashflow_data),
        }

        response_data.update(meta)

        if country == 'global':
            response_data['summary_by_country'] = {}
            response_data['previous_summary_by_country'] = {}
            response_data['detailed_data_by_country'] = {}
            for country_key in ('uk', 'us'):
                current_country_summary, current_country_data, current_country_meta = compute_cashflow_summary(
                    user_id_value=user_id,
                    year_value=year,
                    country_value=country_key,
                    period_type_value=period_type,
                    month_name_value=month_name,
                )
                previous_country_summary, previous_country_data, previous_country_meta = compute_cashflow_summary(
                    user_id_value=user_id,
                    year_value=prev_year,
                    country_value=country_key,
                    period_type_value=prev_period_type,
                    month_name_value=prev_month_name,
                    custom_months_to_process=(
                        previous_custom_months if period_type == 'yearly' else None
                    ),
                )
                add_cashflow_summary_fields(current_country_summary)
                add_cashflow_summary_fields(previous_country_summary)

                current_record = current_country_data[0] if current_country_data else None
                previous_record = previous_country_data[0] if previous_country_data else None

                response_data[f'summary_{country_key}'] = current_country_summary
                response_data[f'previous_summary_{country_key}'] = previous_country_summary
                response_data[f'current_data_{country_key}'] = (
                    current_record.get('data', []) if current_record else []
                )
                response_data[f'previous_data_{country_key}'] = (
                    previous_record.get('data', []) if previous_record else []
                )
                response_data[f'card_metrics_{country_key}'] = build_cashflow_card_metrics(
                    current_country_summary,
                    previous_country_summary,
                )
                response_data['summary_by_country'][country_key] = current_country_summary
                response_data['previous_summary_by_country'][country_key] = previous_country_summary
                response_data['detailed_data_by_country'][country_key] = {
                    'current': current_record,
                    'previous': previous_record,
                    'current_meta': current_country_meta,
                    'previous_meta': previous_country_meta,
                }

        return jsonify(response_data), 200

    except Exception as e:
        return jsonify({'error': f"Database error: {str(e)}"}), 500

    finally:
        db_session.close()
        


@dashboard_bp.route('/target-summary', methods=['GET', 'POST'])
def target_summary():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    if request.method == 'POST':
        data = request.get_json(silent=True) or {}

        country_param = data.get('country', '')
        currency_param = (data.get('currency') or '').lower().strip()
        target_sales = data.get('target_sales')

        now = datetime.now(ZoneInfo("Asia/Kolkata"))
        month_name = now.strftime("%B")
        year = now.year

    else:
        month = request.args.get('month')
        year = request.args.get('year')
        country_param = request.args.get('country', '')
        currency_param = (request.args.get('currency') or '').lower().strip()
        target_sales = request.args.get('target_sales')

        if not month:
            return jsonify({'error': 'Month is required'}), 400

        if not year:
            return jsonify({'error': 'Year is required'}), 400

        try:
            year = int(year)
        except ValueError:
            return jsonify({'error': 'Invalid year format'}), 400

        try:
            month_name = datetime.strptime(month.strip().capitalize(), "%B").strftime("%B")
        except ValueError:
            return jsonify({'error': 'Invalid month format. Use full month name like January'}), 400

    country = resolve_country(country_param, currency_param)

    if not country:
        return jsonify({'error': 'country is required'}), 400

    country = str(country).strip().lower()

    db_session = SessionLocal()
    inspector = inspect(engine)

    def get_global_gbp_to_usd_rate(month_name_value: str, year_value: int) -> float:
        try:
            with conv_engine.connect() as conn:
                q = text("""
                    SELECT conversion_rate
                    FROM currency_conversion
                    WHERE LOWER(user_currency) = 'gbp'
                      AND LOWER(country) = 'us'
                      AND LOWER(selected_currency) = 'usd'
                      AND LOWER(month) = :month
                      AND year = :year
                    ORDER BY id DESC
                    LIMIT 1
                """)

                row = conn.execute(q, {
                    'month': month_name_value.lower().strip(),
                    'year': int(year_value)
                }).fetchone()

                if row and row[0] is not None:
                    return float(row[0])

                return 1.0

        except Exception as e:
            return 1.0

    def find_existing_monthly_table(user_id_value: int, record_country: str, month_name_value: str, year_value: int):
        month_clean = month_name_value.lower().strip()
        record_country = record_country.lower().strip()

        if record_country == "global":
            candidates = [
                f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}{year_value}_table",
                f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}_{year_value}_table",
            ]
        else:
            candidates = [
                f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}{year_value}",
                f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}_{year_value}",
                f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}{year_value}_table",
                f"skuwisemonthly_{user_id_value}_{record_country}_{month_clean}_{year_value}_table",
            ]

        for table_name in candidates:
            if inspector.has_table(table_name):
                return table_name

        return None

    def find_total_row(df):
        if 'product_name' in df.columns:
            product_series = df['product_name'].astype(str).str.strip()

            exact_total = df[product_series.str.lower().isin(['total', 'totals'])]
            if not exact_total.empty:
                return exact_total.tail(1)

            contains_total = df[product_series.str.contains('total', case=False, na=False)]
            if not contains_total.empty:
                return contains_total.tail(1)

        if 'sku' in df.columns:
            sku_series = df['sku'].astype(str).str.strip()

            exact_total = df[sku_series.str.lower().isin(['total', 'totals'])]
            if not exact_total.empty:
                return exact_total.tail(1)

            contains_total = df[sku_series.str.contains('total', case=False, na=False)]
            if not contains_total.empty:
                return contains_total.tail(1)

        return None

    def get_countries_for_summary(user_id_value: int, month_name_value: str, year_value: int, country_value: str):
        country_value = country_value.lower().strip()

        if country_value != 'global':
            return [country_value]

        countries = set()

        q = text("""
            SELECT DISTINCT LOWER(country) AS country
            FROM upload_history
            WHERE user_id = :user_id
              AND LOWER(month) = LOWER(:month)
              AND year = :year
              AND LOWER(country) IN ('uk', 'us')
        """)

        rows = db_session.execute(q, {
            'user_id': user_id_value,
            'month': month_name_value,
            'year': year_value
        }).fetchall()

        for row in rows:
            if row[0]:
                countries.add(str(row[0]).strip().lower())

        for c in ['uk', 'us']:
            table_name = find_existing_monthly_table(
                user_id_value=user_id_value,
                record_country=c,
                month_name_value=month_name_value,
                year_value=year_value
            )

            if table_name:
                countries.add(c)

        if not countries:
            global_table = find_existing_monthly_table(
                user_id_value=user_id_value,
                record_country='global',
                month_name_value=month_name_value,
                year_value=year_value
            )

            if global_table:
                countries.add('global')

        return list(countries)

    def compute_monthly_cashflow_summary(user_id_value: int, year_value: int, country_value: str, month_name_value: str):
        combined_totals = {
            'net_sales': 0,
            'gross_sales': 0,
            'advertising_total': 0,
            'amazon_fee': 0,
            'cm2_profit': 0,
            'total_cm2_profit': 0,
            'cost_of_unit_sold': 0,
            'otherwplatform': 0,
            'taxncredit': 0,
            'cashflow': 0,
            'rembursement_fee': 0,
            'quantity_total': 0,
            'selling_fees': 0,
            'fba_fees': 0,
            'promotional_rebates': 0
        }

        all_cashflow_data = []

        countries_with_data = get_countries_for_summary(
            user_id_value=user_id_value,
            month_name_value=month_name_value,
            year_value=year_value,
            country_value=country_value
        )

        gbp_to_usd_rate = get_global_gbp_to_usd_rate(month_name_value, year_value)

        for record_country in countries_with_data:
            total_otherwplatform = 0
            total_taxncredit_from_upload = 0

            upload_values_query = text("""
                SELECT otherwplatform, taxncredit
                FROM upload_history
                WHERE user_id = :user_id
                  AND LOWER(month) = LOWER(:month)
                  AND year = :year
                  AND LOWER(country) = LOWER(:country)
                LIMIT 1
            """)

            upload_values_result = db_session.execute(upload_values_query, {
                'user_id': user_id_value,
                'month': month_name_value,
                'year': year_value,
                'country': record_country
            }).fetchone()

            if upload_values_result:
                if upload_values_result[0] is not None:
                    total_otherwplatform += float(upload_values_result[0])

                if upload_values_result[1] is not None:
                    total_taxncredit_from_upload += float(upload_values_result[1])

            table_name = find_existing_monthly_table(
                user_id_value=user_id_value,
                record_country=record_country,
                month_name_value=month_name_value,
                year_value=year_value
            )

            if not table_name:
                continue

            try:
                cashflow_df = pd.read_sql(text(f'SELECT * FROM "{table_name}"'), engine)

                if cashflow_df.empty:
                    continue

                if 'cost_of_unit_sold' not in cashflow_df.columns and 'cogs' in cashflow_df.columns:
                    cashflow_df['cost_of_unit_sold'] = cashflow_df['cogs']

                if 'cm2_profit' not in cashflow_df.columns and 'profit' in cashflow_df.columns:
                    cashflow_df['cm2_profit'] = cashflow_df['profit']

                numeric_cols = [
                    'net_sales',
                    'gross_sales',
                    'advertising_total',
                    'amazon_fee',
                    'cm2_profit',
                    'total_cm2_profit',
                    'cost_of_unit_sold',
                    'taxncredit',
                    'rembursement_fee',
                    'total_quantity',
                    'selling_fees',
                    'fba_fees',
                    'promotional_rebates'
                ]

                for col in numeric_cols:
                    if col in cashflow_df.columns:
                        cashflow_df[col] = pd.to_numeric(cashflow_df[col], errors='coerce').fillna(0)

                total_row = find_total_row(cashflow_df)

                if total_row is not None and not total_row.empty:
                    net_sales_total = float(total_row['net_sales'].iloc[0]) if 'net_sales' in total_row.columns else 0
                    gross_sales_total = float(total_row['gross_sales'].iloc[0]) if 'gross_sales' in total_row.columns else 0
                    advertising_total = float(total_row['advertising_total'].iloc[0]) if 'advertising_total' in total_row.columns else 0
                    amazon_fee_total = float(total_row['amazon_fee'].iloc[0]) if 'amazon_fee' in total_row.columns else 0
                    cm2_profit_total = float(total_row['cm2_profit'].iloc[0]) if 'cm2_profit' in total_row.columns else 0
                    total_cm2_profit = float(total_row['total_cm2_profit'].iloc[0]) if 'total_cm2_profit' in total_row.columns else 0
                    cost_of_unit_sold_total = float(total_row['cost_of_unit_sold'].iloc[0]) if 'cost_of_unit_sold' in total_row.columns else 0
                    rembursement_fee_total = float(total_row['rembursement_fee'].iloc[0]) if 'rembursement_fee' in total_row.columns else 0
                    quantity_total = float(total_row['total_quantity'].iloc[0]) if 'total_quantity' in total_row.columns else 0
                    selling_fees_total = float(total_row['selling_fees'].iloc[0]) if 'selling_fees' in total_row.columns else 0
                    fba_fees_total = float(total_row['fba_fees'].iloc[0]) if 'fba_fees' in total_row.columns else 0
                    promotional_rebates_total = float(total_row['promotional_rebates'].iloc[0]) if 'promotional_rebates' in total_row.columns else 0
                else:
                    net_sales_total = float(cashflow_df['net_sales'].sum()) if 'net_sales' in cashflow_df.columns else 0
                    gross_sales_total = float(cashflow_df['gross_sales'].sum()) if 'gross_sales' in cashflow_df.columns else 0
                    advertising_total = float(cashflow_df['advertising_total'].sum()) if 'advertising_total' in cashflow_df.columns else 0
                    amazon_fee_total = float(cashflow_df['amazon_fee'].sum()) if 'amazon_fee' in cashflow_df.columns else 0
                    cm2_profit_total = float(cashflow_df['cm2_profit'].sum()) if 'cm2_profit' in cashflow_df.columns else 0
                    total_cm2_profit = float(cashflow_df['total_cm2_profit'].sum()) if 'total_cm2_profit' in cashflow_df.columns else 0
                    cost_of_unit_sold_total = float(cashflow_df['cost_of_unit_sold'].sum()) if 'cost_of_unit_sold' in cashflow_df.columns else 0
                    rembursement_fee_total = float(cashflow_df['rembursement_fee'].sum()) if 'rembursement_fee' in cashflow_df.columns else 0
                    quantity_total = float(cashflow_df['total_quantity'].sum()) if 'total_quantity' in cashflow_df.columns else 0
                    selling_fees_total = float(cashflow_df['selling_fees'].sum()) if 'selling_fees' in cashflow_df.columns else 0
                    fba_fees_total = float(cashflow_df['fba_fees'].sum()) if 'fba_fees' in cashflow_df.columns else 0
                    promotional_rebates_total = float(cashflow_df['promotional_rebates'].sum()) if 'promotional_rebates' in cashflow_df.columns else 0

                # For global USD, UK values should be converted GBP -> USD.
                if country_value == 'global' and record_country == 'uk':
                    net_sales_total *= gbp_to_usd_rate
                    gross_sales_total *= gbp_to_usd_rate
                    advertising_total *= gbp_to_usd_rate
                    amazon_fee_total *= gbp_to_usd_rate
                    cm2_profit_total *= gbp_to_usd_rate
                    total_cm2_profit *= gbp_to_usd_rate
                    cost_of_unit_sold_total *= gbp_to_usd_rate
                    rembursement_fee_total *= gbp_to_usd_rate
                    selling_fees_total *= gbp_to_usd_rate
                    fba_fees_total *= gbp_to_usd_rate
                    promotional_rebates_total *= gbp_to_usd_rate
                    total_otherwplatform *= gbp_to_usd_rate
                    total_taxncredit_from_upload *= gbp_to_usd_rate

                cashflow_total = cost_of_unit_sold_total + total_cm2_profit

                combined_totals['net_sales'] += net_sales_total
                combined_totals['gross_sales'] += gross_sales_total
                combined_totals['advertising_total'] += advertising_total
                combined_totals['amazon_fee'] += amazon_fee_total
                combined_totals['cm2_profit'] += cm2_profit_total
                combined_totals['total_cm2_profit'] += total_cm2_profit
                combined_totals['cost_of_unit_sold'] += cost_of_unit_sold_total
                combined_totals['cashflow'] += cashflow_total
                combined_totals['rembursement_fee'] += rembursement_fee_total
                combined_totals['quantity_total'] += quantity_total
                combined_totals['selling_fees'] += selling_fees_total
                combined_totals['fba_fees'] += fba_fees_total
                combined_totals['promotional_rebates'] += promotional_rebates_total
                combined_totals['taxncredit'] += total_taxncredit_from_upload
                combined_totals['otherwplatform'] += total_otherwplatform

                all_cashflow_data.append({
                    'country': record_country,
                    'table_name': table_name,
                    'net_sales_total': round(net_sales_total, 2),
                    'cashflow_total': round(cashflow_total, 2)
                })

            except Exception as e:
                continue

        for key in combined_totals:
            combined_totals[key] = round(combined_totals[key], 2)

        return combined_totals, all_cashflow_data

    def upsert_target_row(row_country, row_target_sales, row_cashflow_total, row_net_sales_total):
        row_country = str(row_country).lower().strip()
        row_target_sales = round(float(row_target_sales or 0), 2)
        row_cashflow_total = round(float(row_cashflow_total or 0), 2)
        row_net_sales_total = round(float(row_net_sales_total or 0), 2)
        row_shortfall_total = round(row_target_sales - row_net_sales_total, 2)

        upsert_sql = text(f"""
            INSERT INTO {target_table_name}
                (
                    user_id,
                    month,
                    year,
                    country,
                    target_sales,
                    cashflow_total,
                    net_sales_total,
                    shortfall_total,
                    updated_at
                )
            VALUES
                (
                    :user_id,
                    :month,
                    :year,
                    :country,
                    :target_sales,
                    :cashflow_total,
                    :net_sales_total,
                    :shortfall_total,
                    CURRENT_TIMESTAMP
                )
            ON CONFLICT (user_id, month, year, country)
            DO UPDATE SET
                target_sales = EXCLUDED.target_sales,
                cashflow_total = EXCLUDED.cashflow_total,
                net_sales_total = EXCLUDED.net_sales_total,
                shortfall_total = EXCLUDED.shortfall_total,
                updated_at = CURRENT_TIMESTAMP
        """)

        db_session.execute(upsert_sql, {
            'user_id': user_id,
            'month': month_name,
            'year': year,
            'country': row_country,
            'target_sales': row_target_sales,
            'cashflow_total': row_cashflow_total,
            'net_sales_total': row_net_sales_total,
            'shortfall_total': row_shortfall_total
        })

        return {
            'country': row_country,
            'target_sales': row_target_sales,
            'cashflow_total': row_cashflow_total,
            'net_sales_total': row_net_sales_total,
            'shortfall_total': row_shortfall_total
        }

    def get_saved_country_target(row_country):
        q = text(f"""
            SELECT target_sales
            FROM {target_table_name}
            WHERE user_id = :user_id
              AND LOWER(month) = LOWER(:month)
              AND year = :year
              AND LOWER(country) = LOWER(:country)
            LIMIT 1
        """)

        row = db_session.execute(q, {
            'user_id': user_id,
            'month': month_name,
            'year': year,
            'country': row_country
        }).fetchone()

        return float(row[0]) if row and row[0] is not None else 0

    def save_global_target_from_country_rows():
        gbp_to_usd_rate = get_global_gbp_to_usd_rate(month_name, year)

        uk_target_gbp = get_saved_country_target('uk')
        us_target_usd = get_saved_country_target('us')

        global_target_sales = round((uk_target_gbp * gbp_to_usd_rate) + us_target_usd, 2)

        global_summary_totals, global_details = compute_monthly_cashflow_summary(
            user_id_value=user_id,
            year_value=year,
            country_value='global',
            month_name_value=month_name
        )

        global_net_sales_total = round(float(global_summary_totals.get('net_sales', 0) or 0), 2)
        global_cashflow_total = round(float(global_summary_totals.get('cashflow', 0) or 0), 2)

        saved_global_row = upsert_target_row(
            row_country='global',
            row_target_sales=global_target_sales,
            row_cashflow_total=global_cashflow_total,
            row_net_sales_total=global_net_sales_total
        )

        return {
            'global_row': saved_global_row,
            'uk_target_gbp': round(uk_target_gbp, 2),
            'us_target_usd': round(us_target_usd, 2),
            'gbp_to_usd_rate': gbp_to_usd_rate,
            'formula': '(uk_target_gbp * gbp_to_usd_rate) + us_target_usd',
            'global_details': global_details
        }

    try:
        target_table_name = "target_data"

        create_table_sql = text(f"""
            CREATE TABLE IF NOT EXISTS {target_table_name} (
                id SERIAL PRIMARY KEY,
                user_id INTEGER NOT NULL,
                month VARCHAR(20) NOT NULL,
                year INTEGER NOT NULL,
                country VARCHAR(50) NOT NULL,
                target_sales NUMERIC(12,2) NOT NULL DEFAULT 0,
                cashflow_total NUMERIC(12,2) NOT NULL DEFAULT 0,
                net_sales_total NUMERIC(12,2) NOT NULL DEFAULT 0,
                shortfall_total NUMERIC(12,2) NOT NULL DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (user_id, month, year, country)
            )
        """)

        db_session.execute(create_table_sql)
        db_session.commit()

        if request.method == 'POST':
            if target_sales is None:
                return jsonify({'error': 'target_sales is required for POST'}), 400

            try:
                target_sales = float(target_sales)
            except ValueError:
                return jsonify({'error': 'target_sales must be numeric'}), 400

            summary_totals, details = compute_monthly_cashflow_summary(
                user_id_value=user_id,
                year_value=year,
                country_value=country,
                month_name_value=month_name
            )

            raw_net_sales_total = float(summary_totals.get('net_sales', 0) or 0)
            raw_cashflow_total = float(summary_totals.get('cashflow', 0) or 0)

            global_info = None

            if country == 'global':
                # Direct global save.
                # If frontend directly sends global target, store that value as global.
                # No extra conversion here.
                saved_country_row = upsert_target_row(
                    row_country='global',
                    row_target_sales=target_sales,
                    row_cashflow_total=raw_cashflow_total,
                    row_net_sales_total=raw_net_sales_total
                )

            elif country in ['uk', 'us']:
                # Save UK or US own country row as entered.
                # UK stays GBP. US stays USD.
                saved_country_row = upsert_target_row(
                    row_country=country,
                    row_target_sales=target_sales,
                    row_cashflow_total=raw_cashflow_total,
                    row_net_sales_total=raw_net_sales_total
                )

                # Then rebuild global row.
                # global = UK target converted GBP -> USD + US target.
                global_info = save_global_target_from_country_rows()

            else:
                # For other countries, save only that country row.
                saved_country_row = upsert_target_row(
                    row_country=country,
                    row_target_sales=target_sales,
                    row_cashflow_total=raw_cashflow_total,
                    row_net_sales_total=raw_net_sales_total
                )

            db_session.commit()

            saved_row_sql = text(f"""
                SELECT id, created_at, updated_at
                FROM {target_table_name}
                WHERE user_id = :user_id
                  AND LOWER(month) = LOWER(:month)
                  AND year = :year
                  AND LOWER(country) = LOWER(:country)
                LIMIT 1
            """)

            saved_row = db_session.execute(saved_row_sql, {
                'user_id': user_id,
                'month': month_name,
                'year': year,
                'country': country
            }).fetchone()

            return jsonify({
                'message': 'Target summary saved successfully',
                'data': {
                    'id': saved_row[0] if saved_row else None,
                    'user_id': user_id,
                    'month': month_name,
                    'year': year,
                    'country': country,
                    'target_sales': saved_country_row['target_sales'],
                    'cashflow_total': saved_country_row['cashflow_total'],
                    'net_sales_total': saved_country_row['net_sales_total'],
                    'shortfall_total': saved_country_row['shortfall_total'],
                    'created_at': saved_row[1].isoformat() if saved_row and saved_row[1] else None,
                    'updated_at': saved_row[2].isoformat() if saved_row and saved_row[2] else None,
                    'table_name': target_table_name,
                    'source_details': details,
                    'global_updated': global_info is not None,
                    'global_info': global_info
                }
            }), 200

        # Find the latest target saved on or before the requested month.
        # If the user has not entered a target for this month, the previous
        # target remains active instead of dropping the chart line to zero.
        get_sql = text(f"""
            SELECT
                id,
                month,
                year,
                country,
                target_sales,
                cashflow_total,
                net_sales_total,
                shortfall_total,
                created_at,
                updated_at
            FROM {target_table_name}
            WHERE user_id = :user_id
              AND LOWER(country) = LOWER(:country)
              AND (
                    year < :year
                    OR (
                        year = :year
                        AND CASE LOWER(month)
                            WHEN 'january' THEN 1
                            WHEN 'february' THEN 2
                            WHEN 'march' THEN 3
                            WHEN 'april' THEN 4
                            WHEN 'may' THEN 5
                            WHEN 'june' THEN 6
                            WHEN 'july' THEN 7
                            WHEN 'august' THEN 8
                            WHEN 'september' THEN 9
                            WHEN 'october' THEN 10
                            WHEN 'november' THEN 11
                            WHEN 'december' THEN 12
                            ELSE 0
                        END <= :month_number
                    )
              )
            ORDER BY
                year DESC,
                CASE LOWER(month)
                    WHEN 'january' THEN 1
                    WHEN 'february' THEN 2
                    WHEN 'march' THEN 3
                    WHEN 'april' THEN 4
                    WHEN 'may' THEN 5
                    WHEN 'june' THEN 6
                    WHEN 'july' THEN 7
                    WHEN 'august' THEN 8
                    WHEN 'september' THEN 9
                    WHEN 'october' THEN 10
                    WHEN 'november' THEN 11
                    WHEN 'december' THEN 12
                    ELSE 0
                END DESC,
                updated_at DESC,
                id DESC
            LIMIT 1
        """)

        requested_month_number = datetime.strptime(month_name, "%B").month

        row = db_session.execute(get_sql, {
            'user_id': user_id,
            'month': month_name,
            'year': year,
            'month_number': requested_month_number,
            'country': country
        }).fetchone()

        summary_totals, details = compute_monthly_cashflow_summary(
            user_id_value=user_id,
            year_value=year,
            country_value=country,
            month_name_value=month_name
        )

        fresh_net_sales_total = round(float(summary_totals.get('net_sales', 0) or 0), 2)
        fresh_cashflow_total = round(float(summary_totals.get('cashflow', 0) or 0), 2)

        if not row:
            return jsonify({
                'message': 'No saved target summary found, returning computed totals only',
                'data': {
                    'id': None,
                    'user_id': user_id,
                    'month': month_name,
                    'year': year,
                    'country': country,
                    'target_sales': None,
                    'cashflow_total': fresh_cashflow_total,
                    'net_sales_total': fresh_net_sales_total,
                    'shortfall_total': None,
                    'created_at': None,
                    'updated_at': None,
                    'table_name': target_table_name,
                    'source_details': details,
                    'is_saved': False
                }
            }), 200

        target_sales_value = float(row[4])
        fresh_shortfall_total = round(target_sales_value - fresh_net_sales_total, 2)

        # The returned month/year identify the requested chart month.
        # target_source_month/year identify where the active target was saved.
        is_saved_for_requested_month = (
            str(row[1]).strip().lower() == month_name.strip().lower()
            and int(row[2]) == int(year)
        )

        return jsonify({
            'message': (
                'Target summary fetched successfully'
                if is_saved_for_requested_month
                else 'Previous target carried forward successfully'
            ),
            'data': {
                'id': row[0] if is_saved_for_requested_month else None,
                'user_id': user_id,
                'month': month_name,
                'year': year,
                'country': country,
                'target_sales': round(target_sales_value, 2),
                'cashflow_total': fresh_cashflow_total,
                'net_sales_total': fresh_net_sales_total,
                'shortfall_total': fresh_shortfall_total,
                'created_at': row[8].isoformat() if row[8] else None,
                'updated_at': row[9].isoformat() if row[9] else None,
                'target_source_month': row[1],
                'target_source_year': row[2],
                'is_carried_forward': not is_saved_for_requested_month,
                'table_name': target_table_name,
                'source_details': details,
                'is_saved': is_saved_for_requested_month
            }
        }), 200

    except Exception as e:
        db_session.rollback()
        return jsonify({'error': f'Database error: {str(e)}'}), 500

    finally:
        db_session.close()


@dashboard_bp.route('/country-timezone/<country>', methods=['GET'])
def country_timezone(country):
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'error': 'Invalid token'}), 401

    country = (country or "").strip().lower()

    timezone_map = {
        "uk": {
            "timezone": "Europe/London",
            "label": "UK"
        },
        "us": {
            "timezone": "America/Los_Angeles",
            "label": "US"
        }
    }

    if country not in timezone_map:
        return jsonify({
            "error": "Invalid country. Use 'uk' or 'us'."
        }), 400

    try:
        # Your system/local reference time: India time
        india_now = datetime.now(ZoneInfo("Asia/Kolkata"))

        # Convert same Indian local time to selected country timezone
        selected_tz = ZoneInfo(timezone_map[country]["timezone"])
        country_now = india_now.astimezone(selected_tz)

        return jsonify({
            "country": country,
            "country_label": timezone_map[country]["label"],

            "india": {
                "timezone": "Asia/Kolkata",
                "abbreviation": india_now.strftime("%Z"),   # IST
                "datetime": india_now.strftime("%Y-%m-%d %H:%M:%S"),
                "date": india_now.strftime("%Y-%m-%d"),
                "time": india_now.strftime("%I:%M %p")
            },

            "selected_country": {
                "timezone": timezone_map[country]["timezone"],
                "abbreviation": country_now.strftime("%Z"),  # BST/GMT for UK, PDT/PST for US
                "datetime": country_now.strftime("%Y-%m-%d %H:%M:%S"),
                "date": country_now.strftime("%Y-%m-%d"),
                "time": country_now.strftime("%I:%M %p")
            }
        }), 200

    except Exception as e:
        return jsonify({
            "error": str(e)
        }), 500
    
    
        
### test for server########
