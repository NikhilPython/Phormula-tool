from __future__ import annotations
import io, os, time, re, json, math
from datetime import datetime
import pandas as pd
from sqlalchemy import text
from typing import Any, Dict, List
from datetime import datetime, timezone
from sqlalchemy.dialects.postgresql import insert as pg_insert
import jwt, requests
from config import Config
from dotenv import find_dotenv, load_dotenv
from flask import Blueprint, current_app, jsonify, make_response, request
from app import db
from app.models.user_models import amazon_user, Product, CountryProfile, Member, User
from app.utils.action_item_assignments import member_has_country
from app.utils.token_utils import get_effective_user_id_from_token
from app.utils.dashboard_card_metrics import (
    calculate_amazon_fees_total,
    calculate_pnl_total_advertising_cost,
    set_amazon_fee_percentage,
    with_amazon_fee_percentage,
)
from app.utils.live_bi_currency import convert_uk_financial_values_to_usd
from app.utils.pnl_column_placements import (
    VALID_AMAZON_FEES_PLACEMENTS,
    VALID_PROMOTIONS_PLACEMENTS,
    apply_pnl_column_placements_to_payload,
)
from app.utils.formulas_utils import uk_advertising, uk_platform_fee, filter_seller_product_rows
from app.utils.amazon_utils import (_fetch_fba_skus_all,
_upsert_products_to_db_with_open_date , 
_month_date_range_utc, 
_apply_region_and_marketplace_from_request ,
_flatten_transaction_to_rows,
run_upload_pipeline_from_df, 
_month_name_lower,
_month_to_num,
_month_to_date_range_utc_safe,
compute_totals,
compute_net_reimbursement_from_df, 
compute_debt_payment_disbursement_from_df,
upsert_liveorders_from_rows, 
fetch_sku_price_map,
fetch_conversion_rate,
add_profit_column_from_uk_profit,
get_previous_month_mtd_payload,
fetch_previous_period_data as fetch_previous_finance_period_data,
_i,
dedupe_rows_by_order_id,
)
from app.services.amazon_monthly_sync_service import (
    sync_monthly_transactions_for_user,
    _remove_orders_existing_in_previous_month,
)
from app.utils.amazon_utils import MTD_COLUMNS, COUNTRY_TO_SELECTED_CURRENCY, DEFAULT_SKU_PRICE_CURRENCY
from app.utils.amazon_utils import AmazonSPAPIClient, amazon_client
from flask import jsonify, request, send_file
from sqlalchemy import create_engine
from config import Config
SECRET_KEY = Config.SECRET_KEY






# --- load .env robustly (works no matter where you run `flask run`) ---
dotenv_path = find_dotenv(filename=".env", usecwd=True)
load_dotenv(dotenv_path, override=True)
load_dotenv()
db_url  = os.getenv('DATABASE_URL')
db_url1 = os.getenv('DATABASE_ADMIN_URL') or db_url  
db_url2 = os.getenv('DATABASE_AMAZON_URL') or db_url  

PHORMULA_ENGINE = create_engine(
    db_url,
    pool_pre_ping=True,
    pool_size=2,
    max_overflow=1,
    pool_timeout=30,
    pool_recycle=1800,
)

ADMIN_ENGINE = create_engine(
    db_url1,
    pool_pre_ping=True,
    pool_size=1,
    max_overflow=1,
    pool_timeout=30,
    pool_recycle=1800,
)

AMAZON_ENGINE = create_engine(
    db_url2,
    pool_pre_ping=True,
    pool_size=1,
    max_overflow=1,
    pool_timeout=30,
    pool_recycle=1800,
)


def _dashboard_number(value):
    """Return a finite dashboard number rounded to the DB/API precision."""
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        number = 0.0
    return round(number, 2) if math.isfinite(number) else 0.0


def _dashboard_delta(current, previous):
    current_value = _dashboard_number(current)
    previous_value = _dashboard_number(previous)
    if previous_value == 0:
        return 0.0
    return _dashboard_number(
        ((current_value - previous_value) / abs(previous_value)) * 100
    )


def _build_dashboard_card_metrics(current_totals, previous_totals=None):
    """Build the complete KPI-card contract on the backend.

    Parenthesized percentages, per-unit values, and the right-side change
    percentages must all originate here rather than being derived by React.
    """
    current_totals = current_totals or {}
    previous_totals = previous_totals or {}

    def first(source, *keys):
        for key in keys:
            value = source.get(key)
            if value not in (None, ""):
                return _dashboard_number(value)
        return 0.0

    current_units = first(current_totals, "total_quantity", "quantity", "net_quantity")
    previous_units = first(previous_totals, "total_quantity", "quantity", "net_quantity")
    current_net_sales = first(current_totals, "net_sales", "total_current_net_sales")
    previous_net_sales = first(previous_totals, "net_sales", "total_previous_net_sales")
    current_ads = calculate_pnl_total_advertising_cost(current_totals)
    # Preserve the historical MTD previous-period source priority. The
    # reporting total can differ from the full campaign ads_spend value.
    previous_ads = first(
        previous_totals,
        "total_advertising_cost",
        "advertising_total_final",
        "total_ads",
        "advertising_fees",
        "total_previous_advertising",
        "ads_spend",
    )
    current_cm2 = first(current_totals, "total_cm2_profit", "cm2_profit", "total_current_profit_cm2")
    previous_cm2 = first(previous_totals, "total_cm2_profit", "cm2_profit", "total_previous_profit_cm2")
    current_promotions = first(current_totals, "promotional_rebates", "total_promotional_rebates")
    previous_promotions = first(previous_totals, "promotional_rebates", "total_previous_promotional_rebates")

    values = {
        "Amazon_fees_total": (
            calculate_amazon_fees_total(current_totals, absolute_inventory=True),
            calculate_amazon_fees_total(previous_totals, absolute_inventory=True),
        ),
        "units": (current_units, previous_units),
        "asp": (
            first(current_totals, "asp") or (_dashboard_number(current_net_sales / current_units) if current_units else 0.0),
            first(previous_totals, "asp") or (_dashboard_number(previous_net_sales / previous_units) if previous_units else 0.0),
        ),
        "gross_sales": (
            first(current_totals, "gross_sales"),
            first(previous_totals, "gross_sales"),
        ),
        "net_sales": (current_net_sales, previous_net_sales),
        "cost_of_ads": (current_ads, previous_ads),
        "tacos": (
            _dashboard_number(current_ads / current_net_sales * 100) if current_net_sales else 0.0,
            _dashboard_number(previous_ads / previous_net_sales * 100) if previous_net_sales else 0.0,
        ),
        "cm2_profit": (current_cm2, previous_cm2),
        "promotions": (abs(current_promotions), abs(previous_promotions)),
    }

    metrics = {}
    for key, (current, previous) in values.items():
        metrics[key] = {
            "current": _dashboard_number(current),
            "previous": _dashboard_number(previous),
            "change_percentage": _dashboard_delta(current, previous),
            "current_per_unit": _dashboard_number(current / current_units) if current_units else 0.0,
            "previous_per_unit": _dashboard_number(previous / previous_units) if previous_units else 0.0,
        }

    metrics["cm2_profit"].update({
        "current_percentage": _dashboard_number(current_cm2 / current_net_sales * 100) if current_net_sales else 0.0,
        "previous_percentage": _dashboard_number(previous_cm2 / previous_net_sales * 100) if previous_net_sales else 0.0,
    })
    metrics["promotions"].update({
        "current_percentage": _dashboard_number(current_promotions / current_net_sales * 100) if current_net_sales else 0.0,
        "previous_percentage": _dashboard_number(previous_promotions / previous_net_sales * 100) if previous_net_sales else 0.0,
    })
    return metrics

def _build_card_metrics_response(current_totals, previous_totals):
    if not current_totals:
        current_totals = {}
    if not previous_totals:
        previous_totals = {}

    def get_val(d, *keys):
        for k in keys:
            if k in d and d[k] is not None:
                try:
                    return float(d[k] or 0)
                except (ValueError, TypeError):
                    return 0.0
        return 0.0

    current_units = get_val(current_totals, "total_quantity", "quantity")
    previous_units = get_val(previous_totals, "total_quantity", "quantity")
    
    current_net_sales = get_val(current_totals, "net_sales")
    previous_net_sales = get_val(previous_totals, "net_sales")
    
    current_ads = get_val(current_totals, "advertising_total_final", "total_ads", "advertising_fees", "ads_spend")
    previous_ads = get_val(previous_totals, "advertising_total_final", "total_ads", "advertising_fees", "ads_spend")
    
    current_cm2 = get_val(current_totals, "total_cm2_profit", "cm2_profit")
    previous_cm2 = get_val(previous_totals, "total_cm2_profit", "cm2_profit")
    
    current_promotions = get_val(current_totals, "promotional_rebates")
    previous_promotions = get_val(previous_totals, "promotional_rebates")
    
    current_marketplace = get_val(current_totals, "marketplace_fees", "amazon_fees")
    previous_marketplace = get_val(previous_totals, "marketplace_fees", "amazon_fees")

    current_asp = current_net_sales / current_units if current_units else 0
    previous_asp = previous_net_sales / previous_units if previous_units else 0

    current_tacos = (current_ads / current_net_sales * 100) if current_net_sales else 0
    previous_tacos = (previous_ads / previous_net_sales * 100) if previous_net_sales else 0

    current_cm2_pct = (current_cm2 / current_net_sales * 100) if current_net_sales else 0
    previous_cm2_pct = (previous_cm2 / previous_net_sales * 100) if previous_net_sales else 0

    current_promo_pct = (current_promotions / current_net_sales * 100) if current_net_sales else 0
    previous_promo_pct = (previous_promotions / previous_net_sales * 100) if previous_net_sales else 0

    def calc_delta(curr, prev):
        if prev == 0:
            return 0.0
        return ((curr - prev) / abs(prev)) * 100

    return {
        "current": {
            "units": current_units,
            "asp": current_asp,
            "net_sales": current_net_sales,
            "marketplace_fees": current_marketplace,
            "cost_of_ads": current_ads,
            "tacos_pct": current_tacos,
            "cm2_profit": current_cm2,
            "cm2_margin_pct": current_cm2_pct,
            "promotions": current_promotions,
            "promotions_pct": current_promo_pct,
        },
        "previous": {
            "units": previous_units,
            "asp": previous_asp,
            "net_sales": previous_net_sales,
            "marketplace_fees": previous_marketplace,
            "cost_of_ads": previous_ads,
            "tacos_pct": previous_tacos,
            "cm2_profit": previous_cm2,
            "cm2_margin_pct": previous_cm2_pct,
            "promotions": previous_promotions,
            "promotions_pct": previous_promo_pct,
        },
        "deltas": {
            "units": calc_delta(current_units, previous_units),
            "asp": calc_delta(current_asp, previous_asp),
            "net_sales": calc_delta(current_net_sales, previous_net_sales),
            "marketplace_fees": calc_delta(current_marketplace, previous_marketplace),
            "cost_of_ads": calc_delta(current_ads, previous_ads),
            "tacos_pct": calc_delta(current_tacos, previous_tacos),
            "cm2_profit": calc_delta(current_cm2, previous_cm2),
            "cm2_margin_pct": calc_delta(current_cm2_pct, previous_cm2_pct),
            "promotions": calc_delta(current_promotions, previous_promotions),
            "promotions_pct": calc_delta(current_promo_pct, previous_promo_pct),
        }
    }


def _align_dashboard_quantities(data):
    """Use the SKU TOTAL row for every MTD quantity and per-unit card."""
    if not isinstance(data, dict):
        return data
    total = next((
        row for row in data.get("skuwise_items", []) or []
        if isinstance(row, dict)
        and str(row.get("sku") or "").strip().upper() in {"TOTAL", "GRAND_TOTAL"}
    ), None)
    quantity_keys = ("quantity", "return_quantity", "total_quantity")
    if total is None or any(total.get(key) is None for key in quantity_keys):
        return data

    quantities = {key: _dashboard_number(total[key]) for key in quantity_keys}
    totals = {**(data.get("totals") or {}), **quantities}
    derived = {**(data.get("derived_totals") or {}), **quantities}
    derived["asp"] = _dashboard_number(total.get("asp")) if total.get("asp") is not None else (
        _dashboard_number(_dashboard_number(derived.get("net_sales")) / quantities["total_quantity"])
        if quantities["total_quantity"] else 0.0
    )
    return {
        **data,
        "totals": totals,
        "derived_totals": derived,
        "dashboard_card_metrics": _build_dashboard_card_metrics(
            {**totals, **derived},
            (data.get("previous_period") or {}).get("totals") or {},
        ),
    }


def _align_live_dashboard_cache_quantities(payload, country, start_day, end_day):
    # Custom ranges have their own totals; the SKU table represents full MTD.
    if country not in {"uk", "us"} or start_day is not None or end_day is not None or not isinstance(payload, dict):
        return payload
    if not isinstance(payload.get("data"), dict):
        return payload
    return {**payload, "data": _align_dashboard_quantities(payload["data"])}


def _repair_cached_previous_period(payload, user_id, country):
    """Repair legacy MTD snapshots without changing their comparison window."""
    if country == "global":
        return _repair_cached_global_previous_period(payload, user_id)
    if country not in {"uk", "us"} or not isinstance(payload, dict):
        return payload
    data = payload.get("data")
    if not isinstance(data, dict):
        return payload
    previous = data.get("previous_period")
    if not isinstance(previous, dict) or not isinstance(previous.get("totals"), dict):
        return payload
    old_totals = previous["totals"]
    # New finance responses expose refund_sales, including genuine zeroes.
    if "refund_sales" in old_totals and old_totals.get("refund_units_version") == 3:
        return payload

    try:
        prev_start = datetime.strptime(previous["prev_start"], "%Y-%m-%d").date()
        prev_end = datetime.strptime(previous["prev_end"], "%Y-%m-%d").date()
        if prev_end < prev_start or (prev_start.year, prev_start.month) != (prev_end.year, prev_end.month):
            return payload
        _, corrected, _ = fetch_previous_finance_period_data(user_id, country, prev_start, prev_end)
        # Do not replace existing nonzero historical sales when the source is unavailable.
        if (
            not any(corrected.get(key) for key in ("quantity", "return_quantity", "gross_sales", "refund_sales"))
            and any(old_totals.get(key) for key in ("quantity", "gross_sales", "net_sales"))
        ):
            return payload
    except (KeyError, TypeError, ValueError):
        return payload
    except Exception:
        from flask import current_app
        current_app.logger.warning("Unable to repair cached previous-period finance totals", exc_info=True)
        return payload

    # Only repair values affected by the refund bug; keep the saved fees,
    # advertising and reimbursement totals intact.
    repaired = {**old_totals, **{
        key: corrected[key] for key in (
            "quantity", "return_quantity", "total_quantity", "gross_sales",
            "refund_sales", "net_sales", "asp", "promotional_rebates",
            "promotional_rebates_percentage", "refund_units_version", "cm2_profit", "total_cm2_profit",
            "monthly_cm2_authoritative",
        ) if key in corrected
    }}
    net_sales = _dashboard_number(repaired.get("net_sales"))
    repaired["profit_percentage"] = _dashboard_number(
        _dashboard_number(repaired.get("cm2_profit")) / net_sales * 100
    ) if net_sales else 0.0
    current_totals = {**(data.get("totals") or {}), **(data.get("derived_totals") or {})}
    # Some older snapshots lack the current net quantity in their totals.
    # Preserve the already-computed current card value in that case.
    current_units = (data.get("dashboard_card_metrics") or {}).get("units", {}).get("current")
    if current_totals.get("total_quantity") is None and current_units is not None:
        current_totals["total_quantity"] = current_units
    return {**payload, "data": {
        **data,
        "previous_period": {**previous, "totals": repaired},
        "dashboard_card_metrics": _build_dashboard_card_metrics(current_totals, repaired),
    }}


def _global_previous_card_metrics(data, previous_global):
    """One backend contract for fresh and cached Global MTD cards."""
    def previous_source(country):
        return previous_global.get(f"dashboard_totals_{country}") or {
            **(previous_global.get(f"derived_totals_{country}") or {}),
            **(previous_global.get(f"aligned_totals_{country}") or {}),
        }

    metrics = _build_dashboard_card_metrics(data.get("derived_totals_global") or {}, previous_source("global"))
    by_country = {}
    for country in ("uk", "us"):
        total = next((row for row in data.get(f"skuwise_items_{country}", []) or []
                      if str(row.get("sku") or "").strip().upper() in {"TOTAL", "GRAND_TOTAL"}
                      or str(row.get("product_name") or "").strip().lower() in {"total", "grand total"}), {})
        by_country[country] = _build_dashboard_card_metrics(total, previous_source(country))
    return {**data, "dashboard_card_metrics": metrics, "dashboard_card_metrics_by_country": by_country,
            "previous_refund_units_version": previous_source("global").get("refund_units_version")}


def _repair_cached_global_previous_period(payload, user_id):
    """Rehydrate legacy Global snapshots using their saved UK/US date windows."""
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        return payload
    data = payload["data"]
    previous = payload.get("previousSkuwiseGlobalData")
    if not isinstance(previous, dict):
        return payload
    if (data.get("previous_refund_units_version") == 3 and
        (previous.get("dashboard_totals_global") or {}).get("refund_units_version") == 3):
        return payload
    try:
        from datetime import timedelta
        from app.routes.live_data_bi_routes import get_previous_global_data_for_live_bi
        period = previous["previous_period"]
        start = datetime.strptime(period["prev_start"], "%Y-%m-%d").date()
        end = datetime.strptime(period["prev_end"], "%Y-%m-%d").date()
        ends = {country: datetime.strptime(period.get(f"prev_end_{country}") or period["prev_end"], "%Y-%m-%d").date()
                for country in ("uk", "us")}
        if any(d < start or (d.year, d.month) != (start.year, start.month) for d in (end, *ends.values())):
            return payload
        next_month = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        fresh = get_previous_global_data_for_live_bi(
            user_id, as_of=next_month.isoformat(), start_day=start.day, end_day=end.day,
            end_day_uk=ends["uk"].day, end_day_us=ends["us"].day,
        )
        # Never replace a previously available marketplace with a failed/empty fetch.
        if not set(previous.get("available_countries") or []).issubset(fresh.get("available_countries") or []):
            return payload
        for market in ("uk", "us", "global"):
            old = previous.get(f"dashboard_totals_{market}") or {}
            new = fresh.get(f"dashboard_totals_{market}") or {}
            if any(old.get(k) for k in ("quantity", "gross_sales", "net_sales")) and not any(
                new.get(k) for k in ("quantity", "gross_sales", "net_sales", "refund_sales")
            ):
                return payload
        return {**payload, "data": _global_previous_card_metrics(data, fresh), "previousSkuwiseGlobalData": fresh}
    except Exception:
        from flask import current_app
        current_app.logger.warning("Unable to repair cached Global previous-period finance totals", exc_info=True)
        return payload


def _round_dashboard_payload_numbers(value):
    """Round every finite float in a persisted dashboard snapshot to 2dp."""
    if isinstance(value, dict):
        return {key: _round_dashboard_payload_numbers(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_round_dashboard_payload_numbers(item) for item in value]
    if isinstance(value, float):
        return _dashboard_number(value)
    return value

if not db_url:
    raise RuntimeError("DATABASE_URL is not set")
if not db_url1:
    # optional: log a warning if using fallback
    pass
if not db_url2:
    # optional: log a warning if using fallback
    pass

amazon_api_bp = Blueprint("amazon_api", __name__)




# ------------------------------------------------- Routes -------------------------------------------------
@amazon_api_bp.route("/amazon_api/login", methods=["GET"])
def amazon_login():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ", 1)[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = int(user_id or payload.get("user_id"))
    except jwt.ExpiredSignatureError:
        return jsonify({"error": "Token has expired"}), 401
    except jwt.InvalidTokenError:
        return jsonify({"error": "Invalid token"}), 401
    except Exception:
        return jsonify({"error": "Invalid token payload"}), 401

    _apply_region_and_marketplace_from_request()

    if amazon_client.marketplace_id not in amazon_client.ALLOWED_MARKETPLACES:
        return jsonify({"success": False, "error": "Unsupported marketplace"}), 400

    marketplace_id = amazon_client.marketplace_id
    region = amazon_client.region

    au = amazon_user.query.filter_by(
        user_id=user_id,
        marketplace_id=marketplace_id
    ).first()

    if not au:
        au = amazon_user(
            user_id=user_id,
            region=region,
            marketplace_id=marketplace_id,
            marketplace_name=marketplace_id,
            currency=None,
            refresh_token="",
            is_connected=False
        )
        db.session.add(au)
    else:
        au.region = region
        au.marketplace_id = marketplace_id
        au.marketplace_name = au.marketplace_name or marketplace_id

    db.session.commit()

    state = f"uid|{user_id}|{marketplace_id}|{int(time.time())}"

    return jsonify({
        "success": True,
        "auth_url": amazon_client.get_oauth_url(state),
        "state": state
    }), 200

@amazon_api_bp.route("/amazon_api/callback", methods=["GET"])
def amazon_oauth_callback():
    code = request.args.get("spapi_oauth_code")
    state = request.args.get("state") or ""

    # Amazon sends this in OAuth callback.
    seller_id = (
        request.args.get("selling_partner_id")
        or request.args.get("sellingPartnerId")
        or request.args.get("seller_id")
    )

    if not code:
        return make_response("Missing spapi_oauth_code", 400)

    if not state.startswith("uid|"):
        return make_response("Invalid state received", 400)

    try:
        parts = state.split("|")
        user_id = int(parts[1])
        marketplace_id = parts[2]
    except Exception:
        return make_response("Invalid state format", 400)

    if marketplace_id not in amazon_client.ALLOWED_MARKETPLACES:
        return make_response("Unsupported marketplace", 400)
    amazon_client.set_marketplace(marketplace_id)

    r = requests.post(
        AmazonSPAPIClient.TOKEN_URL,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data={
            "grant_type": "authorization_code",
            "code": code,
            "client_id": amazon_client.client_id,
            "client_secret": amazon_client.client_secret,
            "redirect_uri": amazon_client.redirect_uri,
        },
        timeout=30
    )

    if r.status_code != 200:
        return make_response(f"Token exchange failed: {r.text}", 400)

    refresh = r.json().get("refresh_token")
    if not refresh:
        return make_response("No refresh token returned", 400)

    au = amazon_user.query.filter_by(
        user_id=user_id,
        marketplace_id=marketplace_id
    ).first()

    if not au:
        au = amazon_user(
            user_id=user_id,
            region=amazon_client.region,
            marketplace_id=marketplace_id,
            marketplace_name=marketplace_id,
            refresh_token=refresh,
            seller_id=seller_id,
            is_connected=True
        )
        db.session.add(au)
    else:
        au.refresh_token = refresh
        au.is_connected = True
        au.updated_at = datetime.utcnow()

        if seller_id:
            au.seller_id = seller_id

    # Track successful SP-API connection/reconnection.
    # Amazon Ads is intentionally not included in this timestamp flow.
    activity_user = User.query.get(user_id)
    if activity_user:
        activity_user.integration_updated_at = datetime.now(timezone.utc)

    db.session.commit()

    amazon_client.set_refresh_token(refresh)

    try:
        with open(".refresh_token", "w") as f:
            f.write(refresh)
    except Exception:
        pass

    return """
        <html>
            <body style="font-family: system-ui;">
                <p>✅ Amazon account linked successfully. You may close this window.</p>
                <script>
                    try {
                        if (window.opener) {
                            window.opener.postMessage(
                                { type: "amazon_oauth_success" },
                                "*"
                            );
                        }
                    } catch(e) {}
                    window.close();
                </script>
            </body>
        </html>
    """

@amazon_api_bp.route("/amazon_api/status", methods=["GET"])
def amazon_status():
    auth_header = request.headers.get('Authorization')
    if not auth_header or not auth_header.startswith('Bearer '):
        return jsonify({'success': False, 'error': 'Authorization token is missing or invalid'}), 401

    token = auth_header.split(' ')[1]
    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
    except jwt.ExpiredSignatureError:
        return jsonify({'success': False, 'error': 'Token has expired'}), 401
    except jwt.InvalidTokenError:
        return jsonify({'success': False, 'error': 'Invalid token'}), 401

    _apply_region_and_marketplace_from_request()

    if amazon_client.marketplace_id not in amazon_client.ALLOWED_MARKETPLACES:
        return jsonify({"success": False, "error": "Unsupported marketplace"}), 400

    marketplace_id = amazon_client.marketplace_id

    au = amazon_user.query.filter_by(
        user_id=user_id,
        marketplace_id=marketplace_id
    ).first()

    if not au:
        return jsonify({
            "success": False,
            "status": "no_record",
            "has_refresh_token": False,
        }), 200

    if not au.refresh_token:
        return jsonify({
            "success": False,
            "status": "pending",
            "has_refresh_token": False,
        }), 200

    amazon_client.set_refresh_token(au.refresh_token)

    res = amazon_client.make_api_call("/sellers/v1/marketplaceParticipations", "GET")
    if res and "error" not in res:
        return jsonify({
            "success": True,
            "status": "connected",
            "has_refresh_token": True,
            "payload": res.get("payload") or []
        }), 200

    return jsonify({
        "success": False,
        "status": "sp_api_error",
        "has_refresh_token": True,
        "error": res
    }), 502


@amazon_api_bp.route("/amazon_api/health", methods=["GET"])
def amazon_health():
    ok = bool(amazon_client.get_access_token())
    return jsonify({"status": "healthy" if ok else "error"}), (200 if ok else 500)

# ------------------------------------------------- SKUs and Listings Items API Functions -------------------------------------------------

def _attr_list(attributes, key):
    if not isinstance(attributes, dict):
        return []
    value = attributes.get(key) or []
    return value if isinstance(value, list) else []


def _attr_first(attributes, key, value_key="value"):
    values = _attr_list(attributes, key)
    if not values:
        return None

    first = values[0]
    if isinstance(first, dict):
        return first.get(value_key)

    return first


def _attr_values(attributes, key):
    values = _attr_list(attributes, key)
    output = []

    for item in values:
        if isinstance(item, dict):
            value = item.get("value")
            if value is not None:
                output.append(value)
        elif item is not None:
            output.append(item)

    return output


def _parse_amazon_datetime(value):
    if not value:
        return None

    if isinstance(value, datetime):
        return value.replace(tzinfo=None) if value.tzinfo else value

    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        return None


def _to_bool(value):
    if isinstance(value, bool):
        return value

    if value is None:
        return None

    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "y")

    return bool(value)


def _to_decimal_value(value):
    if value is None:
        return None

    try:
        return float(value)
    except Exception:
        return None


def _status_to_string(status):
    if isinstance(status, list):
        return ",".join(str(x) for x in status)

    if status is None:
        return None

    return str(status)


def _get_main_image_url(product, attributes):
    main_image = product.get("mainImage") or {}
    if isinstance(main_image, dict) and main_image.get("link"):
        return main_image.get("link")

    locator = _attr_list(attributes, "main_product_image_locator")
    if locator and isinstance(locator[0], dict):
        return locator[0].get("media_location")

    return None


def _get_all_image_urls(product, attributes):
    urls = []

    main_url = _get_main_image_url(product, attributes)
    if main_url:
        urls.append(main_url)

    for key, value in attributes.items():
        if key.startswith("other_product_image_locator"):
            if isinstance(value, list):
                for img in value:
                    if isinstance(img, dict) and img.get("media_location"):
                        urls.append(img["media_location"])

    # remove duplicates
    return list(dict.fromkeys(urls))


def _get_external_product_identifier(attributes):
    values = _attr_list(attributes, "externally_assigned_product_identifier")
    if not values:
        return None, None

    first = values[0]
    if not isinstance(first, dict):
        return None, None

    return first.get("value"), first.get("type")


def _get_parent_sku(attributes):
    values = _attr_list(attributes, "child_parent_sku_relationship")
    if not values:
        return None

    first = values[0]
    if isinstance(first, dict):
        return first.get("parent_sku")

    return None


def _get_variation_theme(attributes):
    values = _attr_list(attributes, "variation_theme")
    if not values:
        return None

    first = values[0]
    if isinstance(first, dict):
        return first.get("name")

    return None


def _get_unit_count(attributes):
    values = _attr_list(attributes, "unit_count")
    if not values:
        return None

    first = values[0]
    if not isinstance(first, dict):
        return str(first)

    value = first.get("value")
    unit_type = first.get("type") or {}
    unit_name = unit_type.get("value") if isinstance(unit_type, dict) else None

    if value is not None and unit_name:
        return f"{value} {unit_name}"

    if value is not None:
        return str(value)

    return None


def _get_list_price(attributes):
    values = _attr_list(attributes, "list_price")
    if not values:
        return None, None

    first = values[0]
    if not isinstance(first, dict):
        return None, None

    return (
        _to_decimal_value(first.get("value_with_tax")),
        first.get("currency")
    )


def _get_offer_price(offers):
    if not isinstance(offers, list) or not offers:
        return None, None

    # prefer B2C / ALL offer
    selected = None
    for offer in offers:
        if not isinstance(offer, dict):
            continue

        offer_type = offer.get("offerType")
        audience = offer.get("audience") or {}
        audience_value = audience.get("value") if isinstance(audience, dict) else None

        if offer_type == "B2C" or audience_value == "ALL":
            selected = offer
            break

    if selected is None:
        selected = offers[0]

    price = selected.get("price") or {}
    return (
        _to_decimal_value(price.get("amount")),
        price.get("currencyCode") or price.get("currency")
    )


def _get_first_fulfillment_channel(fulfillment_availability):
    if not isinstance(fulfillment_availability, list) or not fulfillment_availability:
        return None, None

    first = fulfillment_availability[0]
    if not isinstance(first, dict):
        return None, None

    return (
        first.get("fulfillmentChannelCode") or first.get("fulfillment_channel_code"),
        first.get("quantity")
    )


def _get_weight(attributes, key):
    values = _attr_list(attributes, key)
    if not values:
        return None, None

    first = values[0]
    if not isinstance(first, dict):
        return None, None

    return (
        _to_decimal_value(first.get("value")),
        first.get("unit")
    )


def _get_fc_shelf_life_days(attributes):
    values = _attr_list(attributes, "fc_shelf_life")
    if not values:
        return None

    first = values[0]
    if not isinstance(first, dict):
        return None

    try:
        return int(float(first.get("value")))
    except Exception:
        return None
    

def _upsert_full_listing_products_to_db(products, marketplace_id, user_id):
    """
    Stores full Amazon Listings Items API product data into products table.
    Normal fields go into columns.
    Complete JSON goes into product_data.
    """

    saved_count = 0
    now = datetime.utcnow()

    for product in products:
        if not isinstance(product, dict):
            continue

        sku = product.get("sku")
        if not sku:
            continue

        attributes = product.get("attributes") or {}
        offers = product.get("offers") or []
        fulfillment_availability = product.get("fulfillmentAvailability") or []
        issues = product.get("issues") or []
        summaries = product.get("summaries") or []

        # In your normalized product, summaries may not exist, so fallback to normal fields
        first_summary = summaries[0] if summaries else {}

        asin = (
            product.get("asin")
            or first_summary.get("asin")
            or _attr_first(attributes, "merchant_suggested_asin")
        )

        fn_sku = first_summary.get("fnSku") or first_summary.get("fnsku")

        title = (
            product.get("itemName")
            or first_summary.get("itemName")
            or _attr_first(attributes, "item_name")
        )

        product_type = (
            product.get("productType")
            or first_summary.get("productType")
        )

        condition_type = (
            product.get("conditionType")
            or first_summary.get("conditionType")
            or _attr_first(attributes, "condition_type")
        )

        status = _status_to_string(
            product.get("status")
            or first_summary.get("status")
        ) or "Active"

        brand = _attr_first(attributes, "brand")
        manufacturer = _attr_first(attributes, "manufacturer")

        description = _attr_first(attributes, "product_description")
        bullet_points = _attr_values(attributes, "bullet_point")
        generic_keywords = _attr_values(attributes, "generic_keyword")

        main_image_url = _get_main_image_url(product, attributes)
        image_urls = _get_all_image_urls(product, attributes)

        parent_sku = _get_parent_sku(attributes)
        parentage_level = _attr_first(attributes, "parentage_level")
        variation_theme = _get_variation_theme(attributes)

        external_id, external_id_type = _get_external_product_identifier(attributes)

        price_amount, price_currency = _get_offer_price(offers)
        list_price_amount, list_price_currency = _get_list_price(attributes)

        fulfillment_channel, quantity = _get_first_fulfillment_channel(fulfillment_availability)

        country_of_origin = _attr_first(attributes, "country_of_origin")
        item_form = _attr_first(attributes, "item_form")
        size = _attr_first(attributes, "size") or _attr_first(attributes, "size_per_pearl")
        color = _attr_first(attributes, "color")
        scent = _attr_first(attributes, "scent")
        unit_count = _get_unit_count(attributes)

        item_weight_value, item_weight_unit = _get_weight(attributes, "item_weight")
        package_weight_value, package_weight_unit = _get_weight(attributes, "item_package_weight")

        item_dimensions = _attr_list(attributes, "item_dimensions")
        item_dimensions = item_dimensions[0] if item_dimensions else None

        package_dimensions = _attr_list(attributes, "item_package_dimensions")
        package_dimensions = package_dimensions[0] if package_dimensions else None

        is_expiration_dated_product = _to_bool(
            _attr_first(attributes, "is_expiration_dated_product")
        )
        is_heat_sensitive = _to_bool(
            _attr_first(attributes, "is_heat_sensitive")
        )
        contains_liquid_contents = _to_bool(
            _attr_first(attributes, "contains_liquid_contents")
        )

        fc_shelf_life_days = _get_fc_shelf_life_days(attributes)

        open_date = _parse_amazon_datetime(
            product.get("createdDate")
            or first_summary.get("createdDate")
        )

        amazon_last_updated_at = _parse_amazon_datetime(
            product.get("lastUpdatedDate")
            or first_summary.get("lastUpdatedDate")
        )

        row = Product.query.filter_by(
            sku=sku,
            marketplace_id=marketplace_id
        ).first()

        if not row:
            row = Product(
                user_id=user_id,
                sku=sku,
                marketplace_id=marketplace_id,
                created_at=now
            )
            db.session.add(row)

        row.user_id = user_id
        row.sku = sku
        row.asin = asin
        row.fn_sku = fn_sku
        row.marketplace_id = marketplace_id

        row.product_type = product_type
        row.condition_type = condition_type
        row.status = status

        row.title = title
        row.brand = brand
        row.category = product_type
        row.manufacturer = manufacturer

        row.description = description
        row.bullet_points = bullet_points
        row.generic_keywords = generic_keywords

        row.main_image_url = main_image_url
        row.image_urls = image_urls

        row.parent_sku = parent_sku
        row.parentage_level = parentage_level
        row.variation_theme = variation_theme

        row.external_product_id = external_id
        row.external_product_id_type = external_id_type

        row.price_amount = price_amount
        row.price_currency = price_currency
        row.list_price_amount = list_price_amount
        row.list_price_currency = list_price_currency

        row.fulfillment_channel = fulfillment_channel
        row.fulfillment_availability = fulfillment_availability
        row.quantity = quantity

        row.country_of_origin = country_of_origin
        row.item_form = item_form
        row.size = size
        row.color = color
        row.scent = scent
        row.unit_count = unit_count

        row.item_weight_value = item_weight_value
        row.item_weight_unit = item_weight_unit
        row.package_weight_value = package_weight_value
        row.package_weight_unit = package_weight_unit

        row.item_dimensions = item_dimensions
        row.package_dimensions = package_dimensions

        row.is_expiration_dated_product = is_expiration_dated_product
        row.is_heat_sensitive = is_heat_sensitive
        row.contains_liquid_contents = contains_liquid_contents
        row.fc_shelf_life_days = fc_shelf_life_days

        row.issues = issues
        row.offers = offers
        row.attributes = attributes
        row.summaries = summaries

        # Full normalized Amazon product object
        row.product_data = product

        row.open_date = open_date
        row.amazon_last_updated_at = amazon_last_updated_at
        row.synced_at = now
        row.updated_at = now

        saved_count += 1

    db.session.commit()
    return saved_count



# -------------------------------------------------------
# 4) Route
# -------------------------------------------------------
@amazon_api_bp.route("/amazon_api/skus", methods=["GET"])
def list_skus():
    """
    Fetch seller SKUs from Amazon Listings Items API and optionally save full product info.

    Query params:
      marketplace_id   optional
      seller_id        optional temporary fallback for testing
      full_details     true/false, default true
      store_in_db      true/false, default false
      limit            optional integer
      included_data    default summaries,attributes,offers,fulfillmentAvailability,issues
      include_raw      true/false, default false
    """

    # -------------------------
    # 1) Auth
    # -------------------------
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({
            "success": False,
            "error": "Authorization token is missing or invalid"
        }), 401

    token = auth_header.split(" ", 1)[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = int(user_id or payload.get("user_id"))
    except jwt.ExpiredSignatureError:
        return jsonify({"success": False, "error": "Token has expired"}), 401
    except jwt.InvalidTokenError:
        return jsonify({"success": False, "error": "Invalid token"}), 401
    except Exception:
        return jsonify({"success": False, "error": "Invalid token payload"}), 401

    # -------------------------
    # 2) Marketplace / region
    # -------------------------
    _apply_region_and_marketplace_from_request()

    marketplace_id = request.args.get("marketplace_id") or amazon_client.marketplace_id

    if marketplace_id not in amazon_client.ALLOWED_MARKETPLACES:
        return jsonify({
            "success": False,
            "error": "Unsupported marketplace",
            "marketplace_id": marketplace_id
        }), 400

    # -------------------------
    # 3) Load Amazon connection
    # -------------------------
    au = amazon_user.query.filter_by(
        user_id=user_id,
        marketplace_id=marketplace_id
    ).first()

    if not au:
        return jsonify({
            "success": False,
            "error": "Amazon connection not found for this marketplace",
            "marketplace_id": marketplace_id
        }), 404

    if not au.refresh_token:
        return jsonify({
            "success": False,
            "error": "No refresh token found for this marketplace. Complete OAuth first.",
            "marketplace_id": marketplace_id
        }), 400

    amazon_client.set_refresh_token(au.refresh_token)

    # -------------------------
    # 4) Query options
    # -------------------------
    full_details = request.args.get("full_details", "true").lower() != "false"
    store_in_db = request.args.get("store_in_db", "false").lower() == "true"
    include_raw = request.args.get("include_raw", "false").lower() == "true"

    included_data = request.args.get(
        "included_data",
        "summaries,attributes,offers,fulfillmentAvailability,issues"
    )

    limit = request.args.get("limit")
    try:
        limit = int(limit) if limit else None
    except ValueError:
        return jsonify({
            "success": False,
            "error": "limit must be a valid integer"
        }), 400

    # -------------------------
    # 5) Seller ID
    # -------------------------
    seller_id = (
        getattr(au, "seller_id", None)
        or getattr(amazon_client, "seller_id", None)
        or request.args.get("seller_id")
    )

    if not seller_id:
        return jsonify({
            "success": False,
            "error": "seller_id is missing for this Amazon connection",
            "hint": (
                "Reconnect Amazon OAuth so selling_partner_id is saved into amazon_user.seller_id. "
                "For temporary Postman testing, pass ?seller_id=YOUR_SP_API_SELLER_ID."
            )
        }), 400

    # -------------------------
    # 6) Search Listings Items API
    # -------------------------
    all_search_items = []
    page_token = None

    try:
        while True:
            query_params = {
                "marketplaceIds": marketplace_id,
                "includedData": "summaries,offers,fulfillmentAvailability,issues",
                "pageSize": 20,
            }

            if page_token:
                query_params["pageToken"] = page_token

            search_res = amazon_client.make_api_call(
                f"/listings/2021-08-01/items/{seller_id}",
                "GET",
                params=query_params
            )

            if not search_res or "error" in search_res:
                return jsonify({
                    "success": False,
                    "error": "Failed to search seller listings from Amazon",
                    "details": search_res
                }), 502

            payload_data = search_res.get("payload") if isinstance(search_res, dict) else None
            data_source = payload_data if isinstance(payload_data, dict) else search_res

            items = data_source.get("items") or []
            all_search_items.extend(items)

            if limit and len(all_search_items) >= limit:
                all_search_items = all_search_items[:limit]
                break

            pagination = data_source.get("pagination") or {}
            page_token = (
                pagination.get("nextToken")
                or pagination.get("nextPageToken")
                or pagination.get("nextPageTokenId")
            )

            if not page_token:
                break

    except Exception as e:
        return jsonify({
            "success": False,
            "error": "Failed to fetch SKUs from Listings Items Search API",
            "details": str(e),
            "marketplace_id": marketplace_id
        }), 502

    # -------------------------
    # 7) Normalize search result
    # -------------------------
    sku_rows = []

    for item in all_search_items:
        sku = item.get("sku")
        summaries = item.get("summaries") or []
        first_summary = summaries[0] if summaries else {}

        sku_rows.append({
            "sku": sku,
            "asin": item.get("asin") or first_summary.get("asin") or first_summary.get("asin1"),
            "status": first_summary.get("status"),
            "itemName": first_summary.get("itemName"),
            "productType": first_summary.get("productType"),
            "conditionType": first_summary.get("conditionType"),
            "createdDate": first_summary.get("createdDate"),
            "lastUpdatedDate": first_summary.get("lastUpdatedDate"),
            "mainImage": first_summary.get("mainImage"),
            "summaries": summaries,
        })

    # -------------------------
    # 8) Optional full details per SKU
    # -------------------------
    details = []

    if full_details:
        for row in sku_rows:
            sku = row.get("sku")
            if not sku:
                continue

            try:
                detail_res = amazon_client.make_api_call(
                    f"/listings/2021-08-01/items/{seller_id}/{sku}",
                    "GET",
                    params={
                        "marketplaceIds": marketplace_id,
                        "includedData": included_data
                    }
                )

                if detail_res and "error" not in detail_res:
                    payload_detail = detail_res.get("payload") if isinstance(detail_res, dict) else None
                    detail_data = payload_detail if isinstance(payload_detail, dict) else detail_res

                    summaries = detail_data.get("summaries") or row.get("summaries") or []
                    first_summary = summaries[0] if summaries else {}

                    product = {
                        "sku": sku,
                        "asin": first_summary.get("asin") or row.get("asin"),
                        "fnSku": first_summary.get("fnSku") or first_summary.get("fnsku"),
                        "itemName": first_summary.get("itemName") or row.get("itemName"),
                        "productType": first_summary.get("productType") or row.get("productType"),
                        "conditionType": first_summary.get("conditionType") or row.get("conditionType"),
                        "status": first_summary.get("status") or row.get("status"),
                        "createdDate": first_summary.get("createdDate") or row.get("createdDate"),
                        "lastUpdatedDate": first_summary.get("lastUpdatedDate") or row.get("lastUpdatedDate"),
                        "mainImage": first_summary.get("mainImage") or row.get("mainImage"),
                        "attributes": detail_data.get("attributes") or {},
                        "offers": detail_data.get("offers") or [],
                        "fulfillmentAvailability": detail_data.get("fulfillmentAvailability") or [],
                        "issues": detail_data.get("issues") or [],
                        "summaries": summaries,
                    }

                    if include_raw:
                        product["raw"] = detail_data

                    details.append(product)

                else:
                    details.append({
                        **row,
                        "detail_error": detail_res
                    })

            except Exception as e:
                details.append({
                    **row,
                    "detail_error": str(e)
                })
    else:
        details = sku_rows

    # -------------------------
    # 9) Optional DB save
    # -------------------------
    saved_count = 0
    db_error = None

    if store_in_db and details:
        try:
            saved_count = _upsert_full_listing_products_to_db(
                details,
                marketplace_id,
                user_id
            )
        except Exception as e:
            db.session.rollback()
            db_error = str(e)

    # -------------------------
    # 10) Response
    # -------------------------
    return jsonify({
        "success": True,
        "source": "listings-items-api",
        "marketplace_id": marketplace_id,
        "seller_id": seller_id,
        "count": len(details),
        "full_details": full_details,
        "included_data": included_data,
        "skus": details,
        "empty_message": "There is no SKU listed in this seller account." if not details else None,
        "db": {
            "attempted": store_in_db,
            "saved_products": saved_count,
            "error": db_error
        },
        "notes": {
            "createdDate": "Saved into products.open_date.",
            "full_data": "Complete normalized Amazon response is saved into products.product_data.",
            "attributes": "Full attributes JSON is saved into products.attributes.",
            "offers": "Full offers JSON is saved into products.offers."
        }
    }), 200




@amazon_api_bp.route("/amazon_api/account", methods=["GET"])
def amazon_account():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]
    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = int(payload["user_id"])
    except jwt.ExpiredSignatureError:
        return jsonify({"error": "Token has expired"}), 401
    except jwt.InvalidTokenError:
        return jsonify({"error": "Invalid token"}), 401
    except Exception:
        return jsonify({"error": "Invalid token payload"}), 401

    _apply_region_and_marketplace_from_request()

    marketplace_id = request.args.get("marketplace_id") or amazon_client.marketplace_id
    if marketplace_id not in amazon_client.ALLOWED_MARKETPLACES:
        return jsonify({"success": False, "error": "Unsupported marketplace"}), 400

    # Load refresh token from DB for this exact marketplace
    au = amazon_user.query.filter_by(
        user_id=user_id,
        marketplace_id=marketplace_id
    ).first()

    if not au:
        return jsonify({
            "success": False,
            "error": "Amazon connection not found for this marketplace",
            "marketplace_id": marketplace_id
        }), 404

    if not au.refresh_token:
        return jsonify({
            "success": False,
            "error": "No refresh token found. Complete OAuth first.",
            "marketplace_id": marketplace_id
        }), 400

    amazon_client.set_refresh_token(au.refresh_token)

    try:
        res = amazon_client.make_api_call("/sellers/v1/marketplaceParticipations", "GET")
    except Exception as e:
        return jsonify({
            "success": False,
            "message": "Failed to fetch account info",
            "details": str(e)
        }), 502

    if not res or "error" in res:
        return jsonify({
            "success": False,
            "message": "Failed to fetch account info",
            "details": res
        }), 502

    data = res.get("payload") if isinstance(res, dict) else res
    if data is None:
        return jsonify({
            "success": False,
            "message": "Unexpected response from Amazon",
            "details": res
        }), 502

    accounts = []
    items = data if isinstance(data, list) else data.get("marketplaceParticipations", [])

    for item in items:
        mkt = (item or {}).get("marketplace", {})
        part = (item or {}).get("participation", {})

        accounts.append({
            "marketplaceId": mkt.get("id"),
            "marketplaceName": mkt.get("name"),
            "countryCode": mkt.get("countryCode"),
            "domainName": mkt.get("domainName"),
            "currency": mkt.get("defaultCurrencyCode"),
            "language": mkt.get("defaultLanguageCode"),
            "isParticipating": part.get("isParticipating"),
            "hasSuspendedListings": part.get("hasSuspendedListings"),
        })

    return jsonify({
        "success": True,
        "region": au.region,
        "marketplace_id": marketplace_id,
        "marketplace_name": au.marketplace_name,
        "seller_id": getattr(au, "seller_id", None),
        "db_country": au.country_name,
        "db_currency": au.currency,
        "count": len(accounts),
        "accounts": accounts,
    }), 200



@amazon_api_bp.route("/amazon_api/connections", methods=["GET"])
def list_amazon_connections():
    # -------- auth --------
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

    rows = amazon_user.query.filter_by(user_id=user_id).all()

    connections = []

    for r in rows:
        country_key = str(
            getattr(r, "country_name", None) or ""
        ).strip().lower()

        profile = CountryProfile.query.filter_by(
            user_id=user_id,
            marketplace=r.marketplace_id,
        ).first()

        if profile is None and country_key:
            profile = CountryProfile.query.filter_by(
                user_id=user_id,
                country=country_key,
            ).first()

        ship_time_weeks = (
            int(profile.ship_time_weeks or 0)
            if profile else None
        )
        air_time_weeks = (
            int(profile.air_time_weeks or 0)
            if profile else None
        )
        stock_unit_weeks = (
            int(profile.stock_unit_weeks or 0)
            if profile else None
        )

        connections.append({
            "region": r.region,
            "marketplace_id": r.marketplace_id,
            "marketplace_name": r.marketplace_name,
            "seller_id": getattr(r, "seller_id", None),
            "currency": r.currency,
            "is_connected": r.is_connected,
            "country": getattr(r, "country_name", None),
            "ship_time_weeks": ship_time_weeks,
            "air_time_weeks": air_time_weeks,
            "stock_unit_weeks": stock_unit_weeks,
            "sea_alert_threshold_weeks": (
                ship_time_weeks + stock_unit_weeks
                if ship_time_weeks is not None
                and stock_unit_weeks is not None
                else None
            ),
            "air_alert_threshold_weeks": (
                air_time_weeks + stock_unit_weeks
                if air_time_weeks is not None
                and stock_unit_weeks is not None
                else None
            ),
        })

    return jsonify({
        "success": True,
        "connections": connections,
    })


# ------------------------------------------------- MTD fetched -------------------------------------------------

# =========================================================
# ROUTE
# =========================================================
@amazon_api_bp.route("/amazon_api/finances/monthly_transactions", methods=["GET"])
def finances_monthly_transactions():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"success": False, "error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]
    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = payload["user_id"]
    except jwt.ExpiredSignatureError:
        return jsonify({"success": False, "error": "Token has expired"}), 401
    except jwt.InvalidTokenError:
        return jsonify({"success": False, "error": "Invalid token"}), 401

    now_utc = datetime.now(timezone.utc)
    try:
        year = int(request.args.get("year", now_utc.year))
        month = int(request.args.get("month", now_utc.month))
        if month < 1 or month > 12:
            raise ValueError
    except ValueError:
        return jsonify({"success": False, "error": "Invalid year or month"}), 400

    transaction_status = request.args.get("transaction_status")
    marketplace_id = request.args.get("marketplace_id")
    transaction_type_filter = request.args.get("transaction_type")
    response_format = (request.args.get("format") or "json").lower()

    store_in_db = (request.args.get("store_in_db", "true").lower() != "false")
    run_upload = (request.args.get("run_upload_pipeline", "false").lower() == "true")
    ui_country = (request.args.get("country") or "").strip().lower()

    if not ui_country:
        mkt = (marketplace_id or amazon_client.marketplace_id or "").strip()
        if mkt == "ATVPDKIKX0DER":
            ui_country = "us"
        elif mkt == "A1F83G8C2ARO7P":
            ui_country = "uk"
        elif mkt == "A2EUQ1WTGCTBG2":
            ui_country = "canada"
        else:
            ui_country = "us"

    

    if run_upload and not ui_country:
        return jsonify({"success": False, "error": "country is required when run_upload_pipeline=true"}), 400

    _apply_region_and_marketplace_from_request()

    result = sync_monthly_transactions_for_user(
        user_id=user_id,
        year=year,
        month=month,
        country=ui_country,
        marketplace_id=marketplace_id or amazon_client.marketplace_id,
        transaction_status=transaction_status,
        transaction_type_filter=transaction_type_filter,
        store_in_db=store_in_db,
        run_upload=run_upload,
        db_url=db_url,
        db_url_aux=db_url1,
    )

    if not result.get("success"):
        status_code = 400
        error_text = str(result.get("error", "")).lower()

        if "no_refresh_token" in str(result.get("status", "")).lower():
            status_code = 400
        elif "sp-api" in error_text or "unknown sp-api error" in error_text:
            status_code = 502

        return jsonify(result), status_code

    all_rows = result.get("transactions", [])
    pipeline_result = result.get("pipeline_result")

    if response_format == "excel":
        df = pd.DataFrame(all_rows) if all_rows else pd.DataFrame()
        df = df.reindex(columns=MTD_COLUMNS)
        # Date/text columns must remain text. Using 0.0 as the reindex fill
        # value caused transaction_release_date to be exported/stored as zero
        # whenever Amazon omitted the optional value.
        text_columns = {
            "date_time", "transaction_release_date", "settlement_id", "type",
            "order_id", "sku", "description", "marketplace", "fulfilment",
            "order_city", "order_state", "order_postal",
            "tax_collection_model", "account_type", "bucket",
        }
        for column in text_columns.intersection(df.columns):
            df[column] = df[column].fillna("").astype(str)
        for column in set(df.columns) - text_columns:
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0)

        output = io.BytesIO()
        with pd.ExcelWriter(output, engine="xlsxwriter") as writer:
            df.to_excel(writer, index=False, sheet_name="Transactions")

            if pipeline_result:
                pd.DataFrame([pipeline_result]).to_excel(
                    writer,
                    index=False,
                    sheet_name="PipelineMeta",
                )

        output.seek(0)
        filename = f"finances_transactions_{year}_{month:02d}.xlsx"
        return send_file(
            output,
            as_attachment=True,
            download_name=filename,
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )

    return jsonify(result), 200


@amazon_api_bp.route('/upload', methods=['POST'])
def upload():
    df_in = None
    if 'file' in request.files and request.files['file'].filename:
        f = request.files['file']
        fname = f.filename.lower()
        try:
            if fname.endswith(('.xlsx', '.xls')):
                df_in = pd.read_excel(f)
            elif fname.endswith('.csv'):
                df_in = pd.read_csv(f)
            elif fname.endswith('.json'):
                df_in = pd.read_json(f)
            else:
                return jsonify({"error": "Unsupported file type. Use .xlsx, .xls, .csv, or .json"}), 400
        except Exception as e:
            return jsonify({"error": f"Failed to parse uploaded file: {str(e)}"}), 400
    else:
        payload = request.get_json(silent=True) or {}
        rows = payload.get("rows") or payload.get("data")
        if isinstance(rows, list):
            try:
                df_in = pd.DataFrame(rows)
            except Exception as e:
                return jsonify({"error": f"Could not build dataframe from 'rows': {str(e)}"}), 400

    if df_in is None:
        return jsonify({"error": "Provide a file (xlsx/csv/json) in form-data as 'file' or a JSON body with 'rows' (list of dicts)."}), 400

    def _param(name, alt=None, required=False, caster=lambda x: x):
        if name in request.form:
            raw = request.form.get(name)
        elif alt and alt in request.form:
            raw = request.form.get(alt)
        else:
            payload = request.get_json(silent=True) or {}
            raw = payload.get(name)
            if raw is None and alt:
                raw = payload.get(alt)
        if required and (raw is None or raw == ""):
            raise KeyError(name)
        if raw is None:
            return None
        try:
            return caster(raw)
        except Exception:
            raise ValueError(name)

    try:
        user_id = _param("user_id", required=True)
        ui_country = _param("ui_country", alt="country", required=True, caster=lambda s: str(s).strip())
        raw_month = _param("month_num", alt="month")
        if raw_month is None:
            month_num = datetime.utcnow().month
        else:
            sm = str(raw_month).strip()
            if sm.isdigit():
                month_num = int(sm)
            else:
                month_num = _month_to_num(sm)
        ui_year = _param("ui_year", alt="year", caster=int) or datetime.utcnow().year
        if not (1 <= int(month_num) <= 12):
            return jsonify({"error": "month_num must be between 1 and 12"}), 400
    except KeyError as e:
        return jsonify({"error": f"Missing required field '{e.args[0]}'"}), 400
    except ValueError as e:
        return jsonify({"error": f"Invalid value for '{e.args[0]}'"}), 400

    result = run_upload_pipeline_from_df(
        df_raw=df_in,
        user_id=user_id,
        country=ui_country,
        month_num=int(month_num),
        year=int(ui_year),
        db_url=db_url,
        db_url_aux=db_url1,
    )
    if not result.get("success"):
        return jsonify(result), 400
    return jsonify(result), 200


# ========================================================= Live MTD fetch =========================================================


# ---------------- helpers ----------------
def _safe_ident(s: str) -> str:
    s = (s or "").strip().lower()
    s = re.sub(r"[^a-z0-9_]+", "_", s)
    return s.strip("_") or "x"


def _build_skuwise_table_name(user_id: int, country: str, month: int, year: int) -> str:
    month_name = _month_name_lower(int(month))
    return f"skuwisemonthly_{int(user_id)}_{_safe_ident(country)}_{month_name}{int(year)}"


def _build_adsmonthly_table_name(user_id: int, country: str, month: int, year: int) -> str:
    return f"adsmonthly_{int(user_id)}_{_safe_ident(country)}_{int(month)}_{int(year)}"


def _build_sku_data_table_name(user_id: int) -> str:
    # table: public.sku_{user_id}_data_table
    return f"sku_{int(user_id)}_data_table"


def _country_to_sku_col(country: str) -> str:
    c = (country or "").strip().lower()
    if c in ("uk", "gb", "united_kingdom"):
        return "sku_uk"
    if c in ("us", "usa", "united_states"):
        return "sku_us"
    return "sku_uk"



def get_current_global_data_for_live_bi(user_id: int, persist: bool = True):
    import math
    import pandas as pd
    import numpy as np
    from datetime import datetime, timezone
    from sqlalchemy import text

    now_utc = datetime.now(timezone.utc)
    month_name = _month_name_lower(now_utc.month)

    uk_table = f"skuwisemonthly_{user_id}_uk_{month_name}{now_utc.year}"
    us_table = f"skuwisemonthly_{user_id}_us_{month_name}{now_utc.year}"
    global_table = f"skuwisemonthly_{user_id}_global_{month_name}{now_utc.year}_table"

    # -------------------------------------------------------------------------
    # SAFE TABLE READS
    # -------------------------------------------------------------------------
    def table_exists(table_name):
        sql = text("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name = :table_name
            )
        """)
        try:
            with PHORMULA_ENGINE.connect() as conn:
                return bool(conn.execute(sql, {"table_name": table_name}).scalar())
        except Exception as e:
            return False

    def safe_read_skuwise_table(table_name, country):
        if not table_exists(table_name):
            return pd.DataFrame()

        try:
            return pd.read_sql_query(
                f'SELECT * FROM public."{table_name}"',
                PHORMULA_ENGINE
            )
        except Exception as e:
            return pd.DataFrame()

    uk_df = safe_read_skuwise_table(uk_table, "uk")
    us_df = safe_read_skuwise_table(us_table, "us")

    available_countries = []
    if not uk_df.empty:
        available_countries.append("uk")
    if not us_df.empty:
        available_countries.append("us")

    if not available_countries:
        return {
            "success": False,
            "status": "loading",
            "country": "global",
            "requested_country": "global",
            "available_countries": [],
            "message": "No UK or US current-month SKU-wise data is available yet.",
            "conversion": {
                "from": "GBP",
                "to": "USD",
                "rate": 1.0,
                "month": month_name,
                "year": now_utc.year,
            },
            "skuwise_tables": {
                "us": {
                    "name": us_table,
                    "saved": False,
                    "rows": 0,
                    "available": False,
                },
                "uk": {
                    "name": uk_table,
                    "saved": False,
                    "rows": 0,
                    "available": False,
                    "currency": "USD",
                    "converted_from": "GBP",
                    "conversion_rate": 1.0,
                },
                "global": {
                    "name": global_table,
                    "saved": False,
                    "rows": 0,
                    "available": False,
                },
            },
            "skuwise_table": {
                "name": global_table,
                "saved": False,
                "rows": 0,
            },
            "derived_totals_global": {},
            "skuwise_items_us": [],
            "skuwise_items_uk": [],
            "skuwise_items_global": [],
        }

    # -------------------------------------------------------------------------
    # SPLIT GRAND TOTAL ROWS SAFELY
    # -------------------------------------------------------------------------
    def split_grand_total(df):
        if df is None or df.empty:
            return pd.DataFrame(), pd.DataFrame()

        df = df.copy()

        if "sku" not in df.columns:
            df["sku"] = ""

        if "product_name" not in df.columns:
            df["product_name"] = ""

        sku_upper = df["sku"].fillna("").astype(str).str.strip().str.upper()
        product_lower = df["product_name"].fillna("").astype(str).str.strip().str.lower()

        total_mask = (
            sku_upper.isin(["GRAND_TOTAL", "TOTAL"])
            | product_lower.isin(["grand total", "total"])
        )

        gt = df[total_mask].copy()
        body = df[~total_mask].copy()

        return gt, body

    # remove old grand total before combining
    uk_gt, uk_df = split_grand_total(uk_df)
    us_gt, us_df = split_grand_total(us_df)

    uk_to_usd_rate = fetch_conversion_rate(
        country="us",
        year=now_utc.year,
        month_name=month_name,
        user_currency="gbp",
        selected_currency="usd",
    ) or 1.0

    uk_reimbursement = 0
    us_reimbursement = 0

    if not uk_gt.empty and "current_net_reimbursement" in uk_gt.columns:
        uk_reimbursement = (
            pd.to_numeric(uk_gt["current_net_reimbursement"], errors="coerce")
            .fillna(0)
            .sum()
            * float(uk_to_usd_rate)
        )

    if not us_gt.empty and "current_net_reimbursement" in us_gt.columns:
        us_reimbursement = (
            pd.to_numeric(us_gt["current_net_reimbursement"], errors="coerce")
            .fillna(0)
            .sum()
        )

    global_current_net_reimbursement = float(uk_reimbursement) + float(us_reimbursement)

    def gt_money_total(df, col, rate=1):
        if df is None or df.empty or col not in df.columns:
            return 0
        return float(
            pd.to_numeric(df[col], errors="coerce").fillna(0).sum()
        ) * float(rate)
    
    global_product_spend = (
        gt_money_total(uk_gt, "product_spend", uk_to_usd_rate)
        + gt_money_total(us_gt, "product_spend", 1)
    )

    global_display_spend = (
        gt_money_total(uk_gt, "display_spend", uk_to_usd_rate)
        + gt_money_total(us_gt, "display_spend", 1)
    )

    global_ads_spend = global_product_spend + global_display_spend

    global_brand_spend = (
        gt_money_total(uk_gt, "brand_spend", uk_to_usd_rate)
        + gt_money_total(us_gt, "brand_spend", 1)
    )

    global_platform_fee_inventory_storage = (
        gt_money_total(uk_gt, "platform_fee_inventory_storage", uk_to_usd_rate)
        + gt_money_total(us_gt, "platform_fee_inventory_storage", 1)
    )
    global_short_term_storage_fee = (
        gt_money_total(uk_gt, "short_term_storage_fee", uk_to_usd_rate)
        + gt_money_total(us_gt, "short_term_storage_fee", 1)
    )

    global_long_term_storage_fee = (
        gt_money_total(uk_gt, "long_term_storage_fee", uk_to_usd_rate)
        + gt_money_total(us_gt, "long_term_storage_fee", 1)
    )

    global_awd_storage_fee = (
        gt_money_total(uk_gt, "awd_storage_fee", uk_to_usd_rate)
        + gt_money_total(us_gt, "awd_storage_fee", 1)
    )

    global_storage_fee = (
        gt_money_total(uk_gt, "storage_fee", uk_to_usd_rate)
        + gt_money_total(us_gt, "storage_fee", 1)
    )

    global_platform_management_fees = (
        gt_money_total(uk_gt, "platform_management_fees", uk_to_usd_rate)
        + gt_money_total(us_gt, "platform_management_fees", 1)
    )

    global_placement_fee = (
        gt_money_total(uk_gt, "placement_fee", uk_to_usd_rate)
        + gt_money_total(us_gt, "placement_fee", 1)
    )

    global_customs_fee = (
        gt_money_total(uk_gt, "customs_fee", uk_to_usd_rate)
        + gt_money_total(us_gt, "customs_fee", 1)
    )

    global_shipping_charges = (
        gt_money_total(uk_gt, "shipping_charges", uk_to_usd_rate)
        + gt_money_total(us_gt, "shipping_charges", 1)
    )

    global_shipment_fees = (
        gt_money_total(uk_gt, "shipment_fees", uk_to_usd_rate)
        + gt_money_total(us_gt, "shipment_fees", 1)
    )

    global_fba_disposal = (
        gt_money_total(uk_gt, "fba_disposal", uk_to_usd_rate)
        + gt_money_total(us_gt, "fba_disposal", 1)
    )

    global_platformfeenew = (
        gt_money_total(uk_gt, "platformfeenew", uk_to_usd_rate)
        + gt_money_total(us_gt, "platformfeenew", 1)
    )

    global_dealsvouchar_ads = (
        gt_money_total(uk_gt, "dealsvouchar_ads", uk_to_usd_rate)
        + gt_money_total(us_gt, "dealsvouchar_ads", 1)
    )

    global_misc_transaction = (
        gt_money_total(uk_gt, "misc_transaction", uk_to_usd_rate)
        + gt_money_total(us_gt, "misc_transaction", 1)
    )

    global_other_adjustment = (
        gt_money_total(uk_gt, "other_adjustment", uk_to_usd_rate)
        + gt_money_total(us_gt, "other_adjustment", 1)
    )
    global_debt_payment = (
        gt_money_total(uk_gt, "debt_payment", uk_to_usd_rate)
        + gt_money_total(us_gt, "debt_payment", 1)
    )

    global_disbursement = (
        gt_money_total(uk_gt, "disbursement", uk_to_usd_rate)
        + gt_money_total(us_gt, "disbursement", 1)
    )

    def recalc_response_grand_total(row_df):
        if row_df is None or row_df.empty:
            return row_df

        row_df = row_df.copy()

        product_ads_total = (
            abs(float(row_df.iloc[0].get("product_spend", 0.0) or 0.0))
            + abs(float(row_df.iloc[0].get("display_spend", 0.0) or 0.0))
        )

        cost_ads_total = (
            abs(float(row_df.iloc[0].get("brand_spend", 0.0) or 0.0))
            + abs(float(row_df.iloc[0].get("dealsvouchar_ads", 0.0) or 0.0))
        )

        total_ads = product_ads_total + cost_ads_total

        net_sales = float(row_df.iloc[0].get("net_sales", 0.0) or 0.0)
        profit = float(row_df.iloc[0].get("profit", 0.0) or 0.0)

        ads_spend = (
            abs(float(row_df.iloc[0].get("product_spend", 0.0) or 0.0))
            + abs(float(row_df.iloc[0].get("display_spend", 0.0) or 0.0))
        )

        cm2_profit_productwise = profit - ads_spend

        other_transactions_total = (
            abs(float(row_df.iloc[0].get("misc_transaction", 0.0) or 0.0))
            + abs(float(row_df.iloc[0].get("lost_total", 0.0) or 0.0))
            - abs(float(row_df.iloc[0].get("platform_fee_inventory_storage", 0.0) or 0.0))
            - abs(float(row_df.iloc[0].get("platformfeenew", 0.0) or 0.0))
        )

        inventory_reimbursement_total = (
            abs(float(row_df.iloc[0].get("lost_total", 0.0) or 0.0))
            - abs(float(row_df.iloc[0].get("fba_disposal", 0.0) or 0.0))
        )
        other_fees_total = (
            abs(float(row_df.iloc[0].get("platform_management_fees", 0.0) or 0.0))
            - abs(float(row_df.iloc[0].get("other_adjustment", 0.0) or 0.0))
        )

        total_cm2_profit = (
            cm2_profit_productwise
            - cost_ads_total
            - abs(float(row_df.iloc[0].get("shipping_charges", 0.0) or 0.0))
            - abs(float(row_df.iloc[0].get("storage_fee", 0.0) or 0.0))
            + inventory_reimbursement_total
            - other_fees_total
        )

        row_df.loc[:, "total_ads"] = round(total_ads, 2)
        row_df.loc[:, "advertising_fees"] = round(total_ads, 2)
        row_df.loc[:, "total_cm2_profit"] = round(total_cm2_profit, 2)
        row_df.loc[:, "total_cm2_margins"] = round(
            (total_cm2_profit / net_sales * 100) if net_sales else 0,
            2
        )
        row_df.loc[:, "tacos_total_advertising_cost_of_sale"] = round(
            (total_ads / net_sales * 100) if net_sales else 0,
            2
        )

        ads_sale_amount = float(row_df.iloc[0].get("ads_sale_amount", 0.0) or 0.0)
        ads_clicks = float(row_df.iloc[0].get("ads_clicks", 0.0) or 0.0)
        ads_sale_units = float(row_df.iloc[0].get("ads_sale_units", 0.0) or 0.0)

        row_df.loc[:, "ads_acos"] = round(
            (total_ads / ads_sale_amount * 100) if ads_sale_amount else 0,
            2
        )
        row_df.loc[:, "ads_roas"] = round(
            (ads_sale_amount / total_ads) if total_ads else 0,
            2
        )
        row_df.loc[:, "ads_conversion_rate"] = round(
            (ads_sale_units / ads_clicks * 100) if ads_clicks else 0,
            2
        )

        row_df.loc[:, "cm2_profit"] = round(cm2_profit_productwise, 2)
        row_df.loc[:, "platform_fee"] = round(-other_transactions_total, 2)

        return row_df

    # -------------------------------------------------------------------------
    # CONVERT UK MONEY COLUMNS TO USD
    # -------------------------------------------------------------------------
    current_conversion = {"from": "GBP", "to": "USD", "rate": uk_to_usd_rate}
    def convert_uk_frame(frame):
        if frame.empty:
            return frame
        return pd.DataFrame([
            convert_uk_financial_values_to_usd(row, current_conversion)
            for row in frame.replace({np.nan: None}).to_dict(orient="records")
        ])

    uk_df = convert_uk_frame(uk_df)

    # -------------------------------------------------------------------------
    # ADD COUNTRY METADATA SAFELY
    # -------------------------------------------------------------------------
    def add_country_metadata(df, country):
        if df is None or df.empty:
            return pd.DataFrame()

        df = df.copy()
        df["country"] = country
        df["month"] = month_name
        df["year"] = now_utc.year
        df["user_id"] = user_id
        df["generated_at_utc"] = now_utc.isoformat()
        return df

    us_df = add_country_metadata(us_df, "us")
    uk_df = add_country_metadata(uk_df, "uk")

    us_response_df = us_df.copy() if not us_df.empty else pd.DataFrame()
    uk_response_df = uk_df.copy() if not uk_df.empty else pd.DataFrame()

    def _add_country_growth_fields(df):
        if df is None or df.empty:
            return df

        df = df.copy()

        for col in ["net_sales", "quantity", "profit"]:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

        if "quantity" in df.columns and "profit" in df.columns:
            df["unit_wise_profitability"] = df.apply(
                lambda r: float(r["profit"]) / float(r["quantity"])
                if float(r.get("quantity", 0) or 0) else 0,
                axis=1,
            )

        if "net_sales" in df.columns:
            total_net_sales = float(
                pd.to_numeric(df["net_sales"], errors="coerce").fillna(0).sum()
            )

            if total_net_sales:
                df["sales_mix"] = (
                    pd.to_numeric(df["net_sales"], errors="coerce").fillna(0)
                    / total_net_sales
                    * 100
                )
            else:
                df["sales_mix"] = 0.0

        return df
    
    def _recalc_asp_after_currency_conversion(df):
        if df is None or df.empty:
            return df

        df = df.copy()

        for col in ["net_sales", "total_quantity", "quantity", "return_quantity"]:
            if col not in df.columns:
                df[col] = 0.0
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)

        net_units = df["total_quantity"].where(
            df["total_quantity"] != 0,
            (df["quantity"] - df["return_quantity"]).clip(lower=0)
        )

        df["asp"] = df["net_sales"] / net_units.replace(0, pd.NA)
        df["asp"] = pd.to_numeric(df["asp"], errors="coerce").fillna(0.0)

        return df

    us_response_df = _add_country_growth_fields(us_response_df)
    uk_response_df = _add_country_growth_fields(uk_response_df)

    if not us_gt.empty:
        us_gt_response = us_gt.copy()
        us_gt_response = recalc_response_grand_total(us_gt_response)

        us_gt_response["country"] = "us"
        us_gt_response["month"] = month_name
        us_gt_response["year"] = now_utc.year
        us_gt_response["user_id"] = user_id
        us_gt_response["generated_at_utc"] = now_utc.isoformat()

        us_response_df = pd.concat([us_response_df, us_gt_response], ignore_index=True)

    if not uk_gt.empty:
        uk_gt_response = uk_gt.copy()

        uk_gt_response = convert_uk_frame(uk_gt_response)

        uk_gt_response = recalc_response_grand_total(uk_gt_response)

        uk_gt_response["country"] = "uk"
        uk_gt_response["month"] = month_name
        uk_gt_response["year"] = now_utc.year
        uk_gt_response["user_id"] = user_id
        uk_gt_response["generated_at_utc"] = now_utc.isoformat()

        uk_response_df = pd.concat([uk_response_df, uk_gt_response], ignore_index=True)

    skuwise_items_us = (
        with_amazon_fee_percentage(us_response_df).replace({np.nan: None}).to_dict(orient="records")
        if us_response_df is not None and not us_response_df.empty
        else []
    )

    skuwise_items_uk = (
        with_amazon_fee_percentage(uk_response_df).replace({np.nan: None}).to_dict(orient="records")
        if uk_response_df is not None and not uk_response_df.empty
        else []
    )

    # -------------------------------------------------------------------------
    # COMBINE ONLY AVAILABLE COUNTRIES
    # -------------------------------------------------------------------------
    frames_to_combine = []

    if not us_df.empty:
        frames_to_combine.append(us_df)

    if not uk_df.empty:
        frames_to_combine.append(uk_df)

    combined_df = pd.concat(frames_to_combine, ignore_index=True)

    if not combined_df.empty:
        if "sku" not in combined_df.columns:
            combined_df["sku"] = ""

        if "product_name" not in combined_df.columns:
            combined_df["product_name"] = ""

        sku_upper = combined_df["sku"].fillna("").astype(str).str.strip().str.upper()
        product_lower = combined_df["product_name"].fillna("").astype(str).str.strip().str.lower()

        combined_df = combined_df[
            ~(
                sku_upper.isin(["GRAND_TOTAL", "TOTAL"])
                | product_lower.isin(["grand total", "total"])
            )
        ].copy()

    if "product_name" not in combined_df.columns:
        combined_df["product_name"] = ""

    if "sku" not in combined_df.columns:
        combined_df["sku"] = ""

    if "tax" in combined_df.columns:
        combined_df["tax"] = pd.to_numeric(
            combined_df["tax"],
            errors="coerce",
        ).fillna(0.0).abs()

    sum_cols = combined_df.select_dtypes(include=["number"]).columns.tolist()

    for remove_col in ["user_id", "year", "amazon_fee_percentage"]:
        if remove_col in sum_cols:
            sum_cols.remove(remove_col)

    combined_df["product_name"] = (
        combined_df["product_name"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.lower()
    )

    combined_df["product_name_group"] = combined_df.apply(
        lambda r: r["product_name"] if r["product_name"] else str(r["sku"]),
        axis=1
    )

    global_df = combined_df.groupby("product_name_group", as_index=False)[sum_cols].sum()
    global_df.rename(columns={"product_name_group": "product_name"}, inplace=True)
    global_df["sku"] = ""

    # ---------------- GLOBAL P&L FORMULA FIX ----------------
    # Make global use the same formula as UK/US productwise table.

    for col in [
        "quantity",
        "net_sales",
        "cogs",
        "marketplace_fees",
        "tax",
        "credits",
        "tax_and_credits",
        "ads_spend",
        "product_spend",
        "display_spend",
        "misc_transaction",
    ]:
        if col not in global_df.columns:
            global_df[col] = 0.0
        global_df[col] = pd.to_numeric(global_df[col], errors="coerce").fillna(0.0)

    # If ads_spend is missing / stale, rebuild it from product + display.
    global_df["ads_spend"] = (
        pd.to_numeric(global_df["product_spend"], errors="coerce").fillna(0.0)
        + pd.to_numeric(global_df["display_spend"], errors="coerce").fillna(0.0)
    )

    credit_values = pd.to_numeric(global_df["credits"], errors="coerce").fillna(0.0)
    tax_values = pd.to_numeric(global_df["tax"], errors="coerce").fillna(0.0).abs()
    existing_tax_and_credits = pd.to_numeric(
        global_df["tax_and_credits"],
        errors="coerce",
    ).fillna(0.0)
    global_df["tax_and_credits"] = np.where(
        (credit_values != 0) | (tax_values != 0),
        credit_values - tax_values,
        existing_tax_and_credits,
    )

    # Other Transactions = US other + UK other converted to USD
    # Do NOT rebuild this from tax_and_credits globally.
    if "other" not in global_df.columns:
        global_df["other"] = 0.0

    global_df["other"] = pd.to_numeric(
        global_df["other"],
        errors="coerce"
    ).fillna(0.0)

    # CM1 Profit = Net Sales - COGS - Marketplace Fees + Tax and Credits
    global_df["profit"] = (
        pd.to_numeric(global_df["net_sales"], errors="coerce").fillna(0.0)
        - pd.to_numeric(global_df["cogs"], errors="coerce").fillna(0.0)
        - pd.to_numeric(global_df["marketplace_fees"], errors="coerce").fillna(0.0)
        + pd.to_numeric(global_df["tax_and_credits"], errors="coerce").fillna(0.0)
    ).round(2)

    # CM2 Profit = CM1 Profit - Ads Spend
    global_df["cm2_profit"] = (
        pd.to_numeric(global_df["profit"], errors="coerce").fillna(0.0)
        - pd.to_numeric(global_df["ads_spend"], errors="coerce").fillna(0.0)
    ).round(2)

    def _net_units_for_asp(row):
        total_quantity = float(row.get("total_quantity", 0) or 0)

        if total_quantity:
            return total_quantity

        quantity = float(row.get("quantity", 0) or 0)
        return_quantity = float(row.get("return_quantity", 0) or 0)

        return max(quantity - return_quantity, 0)


    global_df["asp"] = global_df.apply(
        lambda r: (
            float(r.get("net_sales", 0) or 0) / _net_units_for_asp(r)
            if _net_units_for_asp(r)
            else 0
        ),
        axis=1
    )

    global_df["cm1_profit_per_unit"] = global_df.apply(
        lambda r: float(r["profit"]) / float(r["quantity"])
        if float(r.get("quantity", 0) or 0) else 0,
        axis=1
    )

    # IMPORTANT:
    # calculate_growth() expects this exact field name.
    global_df["unit_wise_profitability"] = global_df.apply(
        lambda r: float(r["profit"]) / float(r["quantity"])
        if float(r.get("quantity", 0) or 0) else 0,
        axis=1
    )

    global_df["cm1_profit_per"] = global_df.apply(
        lambda r: float(r["profit"]) / float(r["net_sales"]) * 100
        if float(r.get("net_sales", 0) or 0) else 0,
        axis=1
    )

    # IMPORTANT:
    # calculate_growth() uses this to produce Sales Mix (Current).
    total_global_net_sales = float(
        pd.to_numeric(global_df["net_sales"], errors="coerce").fillna(0).sum()
    ) if "net_sales" in global_df.columns else 0.0

    if total_global_net_sales:
        global_df["sales_mix"] = (
            pd.to_numeric(global_df["net_sales"], errors="coerce").fillna(0)
            / total_global_net_sales
            * 100
        )
    else:
        global_df["sales_mix"] = 0.0

    global_df["cm2_profit_per_unit"] = global_df.apply(
        lambda r: float(r["cm2_profit"]) / float(r["quantity"])
        if float(r.get("quantity", 0) or 0) else 0,
        axis=1
    )

    global_df["cm2_profit_per"] = global_df.apply(
        lambda r: float(r["cm2_profit"]) / float(r["net_sales"]) * 100
        if float(r.get("net_sales", 0) or 0) else 0,
        axis=1
    )

    global_df["country"] = "global"
    global_df["month"] = month_name
    global_df["year"] = now_utc.year
    global_df["user_id"] = user_id
    global_df["generated_at_utc"] = now_utc.isoformat()

    # Recompute numeric columns after derived columns were added.
    total_sum_cols = global_df.select_dtypes(include=["number"]).columns.tolist()
    for remove_col in ["user_id", "year", "amazon_fee_percentage"]:
        if remove_col in total_sum_cols:
            total_sum_cols.remove(remove_col)

    total_row = {"sku": "GRAND_TOTAL", "product_name": "Grand Total"}

    for col in total_sum_cols:
        total_row[col] = float(global_df[col].sum()) if col in global_df.columns else 0

    total_qty = float(total_row.get("total_quantity", 0) or 0)

    if not total_qty:
        total_qty = max(
            float(total_row.get("quantity", 0) or 0)
            - float(total_row.get("return_quantity", 0) or 0),
            0
        )

    total_net_sales = float(total_row.get("net_sales", 0) or 0)

    # Global total Other Transactions = sum of country-wise Other Transactions
    total_row["other"] = round(
        float(pd.to_numeric(global_df["other"], errors="coerce").fillna(0.0).sum())
        if "other" in global_df.columns else 0.0,
        2,
    )

    # Global total CM1 Profit
    # CM1 = Net Sales - COGS - Marketplace Fees + Tax and Credits
    total_row["profit"] = round(
        float(total_row.get("net_sales", 0.0) or 0.0)
        - float(total_row.get("cogs", 0.0) or 0.0)
        - float(total_row.get("marketplace_fees", 0.0) or 0.0)
        + float(total_row.get("tax_and_credits", 0.0) or 0.0),
        2,
    )

    # Global total CM2 Profit
    total_row["cm2_profit"] = round(
        float(total_row.get("profit", 0.0) or 0.0)
        - float(total_row.get("ads_spend", 0.0) or 0.0),
        2,
    )

    total_profit = float(total_row.get("profit", 0) or 0)
    total_cm2 = float(total_row.get("cm2_profit", 0) or 0)

    total_row["asp"] = round(total_net_sales / total_qty, 2) if total_qty else 0
    total_row["cm1_profit_per_unit"] = round(total_profit / total_qty, 2) if total_qty else 0
    total_row["unit_wise_profitability"] = round(total_profit / total_qty, 2) if total_qty else 0
    total_row["cm1_profit_per"] = round(total_profit / total_net_sales * 100, 2) if total_net_sales else 0
    total_row["cm2_profit_per_unit"] = round(total_cm2 / total_qty, 2) if total_qty else 0
    total_row["cm2_profit_per"] = round(total_cm2 / total_net_sales * 100, 2) if total_net_sales else 0
    total_row["sales_mix"] = 100.0 if total_net_sales else 0.0
    total_row["promotional_rebates_percentage"] = round(
        (
            float(total_row.get("promotional_rebates", 0.0) or 0.0)
            / total_net_sales
            * 100.0
        ) if total_net_sales else 0.0,
        2,
    )

    # total_row["acos"] = round(
    #     (float(total_row.get("ads_spend", 0.0) or 0.0) / total_net_sales * 100)
    #     if total_net_sales else 0,
    #     2
    # )

    total_row["country"] = "global"
    total_row["month"] = month_name
    total_row["year"] = now_utc.year
    total_row["user_id"] = user_id
    total_row["generated_at_utc"] = now_utc.isoformat()

    amazon_fees = (
        abs(float(total_row.get("selling_fees", 0.0) or 0.0))
        + abs(float(total_row.get("fba_fees", 0.0) or 0.0))
    )

    total_row["product_spend"] = round(global_product_spend, 2)
    total_row["display_spend"] = round(global_display_spend, 2)
    total_row["ads_spend"] = round(global_ads_spend, 2)
    total_row["ads_spend_raw"] = round(global_ads_spend, 2)

    total_row["acos"] = round(
        (float(total_row.get("ads_spend", 0.0) or 0.0) / total_net_sales * 100)
        if total_net_sales else 0,
        2
    )

    total_row["brand_spend"] = round(global_brand_spend, 2)
    total_row["platform_fee_inventory_storage"] = round(global_platform_fee_inventory_storage, 2)
    total_row["short_term_storage_fee"] = round(global_short_term_storage_fee, 2)
    total_row["long_term_storage_fee"] = round(global_long_term_storage_fee, 2)
    total_row["awd_storage_fee"] = round(global_awd_storage_fee, 2)
    total_row["storage_fee"] = round(global_storage_fee, 2)
    total_row["platform_management_fees"] = round(global_platform_management_fees, 2)
    total_row["placement_fee"] = round(global_placement_fee, 2)
    total_row["customs_fee"] = round(global_customs_fee, 2)
    total_row["shipping_charges"] = round(global_shipping_charges, 2)
    total_row["shipment_fees"] = round(global_shipment_fees, 2)
    total_row["fba_disposal"] = round(global_fba_disposal, 2)
    total_row["platformfeenew"] = round(global_platformfeenew, 2)
    total_row["dealsvouchar_ads"] = round(global_dealsvouchar_ads, 2)
    total_row["misc_transaction"] = round(global_misc_transaction, 2)
    total_row["other_adjustment"] = round(global_other_adjustment, 2)

    other_transactions_total = (
        abs(float(total_row.get("misc_transaction", 0.0) or 0.0))
        + abs(float(total_row.get("lost_total", 0.0) or 0.0))
        - abs(float(total_row.get("platform_fee_inventory_storage", 0.0) or 0.0))
        - abs(float(total_row.get("platformfeenew", 0.0) or 0.0))
    )

    total_row["platform_fee"] = round(-other_transactions_total, 2)

    product_ads_total = abs(float(total_row.get("ads_spend", 0.0) or 0.0))

    cost_ads_total = (
        abs(float(total_row.get("brand_spend", 0.0) or 0.0))
        + abs(float(total_row.get("dealsvouchar_ads", 0.0) or 0.0))
    )

    total_ads = product_ads_total + cost_ads_total

    # Productwise CM2 Profit
    # CM2 Profit = CM1 Profit - Ads Spend
    cm2_profit_productwise = (
        float(total_row.get("profit", 0.0) or 0.0)
        - float(total_row.get("ads_spend", 0.0) or 0.0)
    )

    inventory_reimbursement_total = (
        abs(float(total_row.get("lost_total", 0.0) or 0.0))
        - abs(float(total_row.get("fba_disposal", 0.0) or 0.0))
    )
    other_fees_total = (
        abs(float(total_row.get("platform_management_fees", 0.0) or 0.0))
        - abs(float(total_row.get("other_adjustment", 0.0) or 0.0))
    )

    # Global Total CM2 follows the lower P&L section:
    # productwise CM2 - cost ads - shipping - storage
    # + inventory reimbursement - other fees.
    total_cm2_profit = (
        cm2_profit_productwise
        - cost_ads_total
        - abs(float(total_row.get("shipping_charges", 0.0) or 0.0))
        - abs(float(total_row.get("storage_fee", 0.0) or 0.0))
        + inventory_reimbursement_total
        - other_fees_total
    )

    total_row["cm2_profit"] = round(cm2_profit_productwise, 2)
    total_row["total_cm2_profit"] = round(total_cm2_profit, 2)

    total_cm2_margins = (
        total_cm2_profit / float(total_row.get("net_sales", 0.0) or 0.0) * 100.0
    ) if float(total_row.get("net_sales", 0.0) or 0.0) else 0.0

    tacos = (
        total_ads / total_net_sales * 100
    ) if total_net_sales else 0

    ads_clicks = float(total_row.get("ads_clicks", 0.0) or 0.0)
    ads_sale_units = float(total_row.get("ads_sale_units", 0.0) or 0.0)
    ads_sale_amount = float(total_row.get("ads_sale_amount", 0.0) or 0.0)

    total_row["amazon_fees"] = round(amazon_fees, 2)
    total_row["advertising_fees"] = round(total_ads, 2)
    total_row["profit_percentage"] = round(
        (total_cm2_profit / total_net_sales * 100) if total_net_sales else 0,
        2
    )
    total_row["current_net_reimbursement"] = round(global_current_net_reimbursement, 2)
    total_row["debt_payment"] = round(global_debt_payment, 2)
    total_row["disbursement"] = round(global_disbursement, 2)

    total_row["reimbursement_vs_cm2_margins"] = round(
        (global_current_net_reimbursement / total_cm2_profit * 100)
        if total_cm2_profit else 0,
        2
    )

    total_row["reimbursement_vs_sales"] = round(
        (global_current_net_reimbursement / total_net_sales * 100)
        if total_net_sales else 0,
        2
    )

    total_row["total_ads"] = round(total_ads, 2)
    total_row["total_cm2_profit"] = round(total_cm2_profit, 2)
    total_row["total_cm2_margins"] = round(total_cm2_margins, 2)
    total_row["tacos_total_advertising_cost_of_sale"] = round(tacos, 2)

    total_row["ads_conversion_rate"] = round(
        (ads_sale_units / ads_clicks * 100) if ads_clicks else 0,
        2
    )
    total_row["ads_roas"] = round(
        (ads_sale_amount / total_ads) if total_ads else 0,
        2
    )
    total_row["ads_acos"] = round(
        (total_ads / ads_sale_amount * 100) if ads_sale_amount else 0,
        2
    )

    global_df = pd.concat([global_df, pd.DataFrame([total_row])], ignore_index=True)
    with_amazon_fee_percentage(global_df)
    global_numeric_columns = global_df.select_dtypes(include=["number"]).columns
    global_df[global_numeric_columns] = global_df[global_numeric_columns].round(2)

    if persist:
        global_df.to_sql(
            global_table,
            PHORMULA_ENGINE,
            schema="public",
            if_exists="replace",
            index=False,
            method="multi",
            chunksize=1000,
        )

    derived_totals_global = {
        "lost_total": round(float(total_row.get("lost_total", 0.0) or 0.0), 2),
        # Keep the backend KPI contract self-contained. Per-unit dashboard
        # values (including ad cost per unit) use this as their denominator.
        "total_quantity": round(total_qty, 2),
        "amazon_fees": round(amazon_fees, 2),
        "platform_fee": round(float(total_row.get("platform_fee", 0.0) or 0.0), 2),
        "platform_fee_inventory_storage": round(float(total_row.get("platform_fee_inventory_storage", 0.0) or 0.0), 2),
        "short_term_storage_fee": round(float(total_row.get("short_term_storage_fee", 0.0) or 0.0), 2),
        "long_term_storage_fee": round(float(total_row.get("long_term_storage_fee", 0.0) or 0.0), 2),
        "awd_storage_fee": round(float(total_row.get("awd_storage_fee", 0.0) or 0.0), 2),
        "storage_fee": round(float(total_row.get("storage_fee", 0.0) or 0.0), 2),
        "platform_management_fees": round(float(total_row.get("platform_management_fees", 0.0) or 0.0), 2),
        "placement_fee": round(float(total_row.get("placement_fee", 0.0) or 0.0), 2),
        "customs_fee": round(float(total_row.get("customs_fee", 0.0) or 0.0), 2),
        "shipping_charges": round(float(total_row.get("shipping_charges", 0.0) or 0.0), 2),
        "fba_disposal": round(float(total_row.get("fba_disposal", 0.0) or 0.0), 2),
        "advertising_fees": round(total_ads, 2),
        "ads_spend": round(float(total_row.get("ads_spend", 0.0) or 0.0), 2),
        "misc_transaction": round(float(total_row.get("misc_transaction", 0.0) or 0.0), 2),
        "other_adjustment": round(float(total_row.get("other_adjustment", 0.0) or 0.0), 2),
        "product_spend": round(float(total_row.get("product_spend", 0.0) or 0.0), 2),
        "display_spend": round(float(total_row.get("display_spend", 0.0) or 0.0), 2),
        "brand_spend": round(float(total_row.get("brand_spend", 0.0) or 0.0), 2),
        "net_sales": round(total_net_sales, 2),
        "gross_sales": round(float(total_row.get("gross_sales", 0.0) or 0.0), 2),
        "promotional_rebates": round(float(total_row.get("promotional_rebates", 0.0) or 0.0), 2),
        "promotional_rebates_percentage": round(
            (
                float(total_row.get("promotional_rebates", 0.0) or 0.0)
                / total_net_sales
                * 100
            ) if total_net_sales else 0,
            2
        ),
        "asp": round(float(total_row.get("asp", 0.0) or 0.0), 2),
        "profit": round(float(total_row.get("profit", 0.0) or 0.0), 2),
        "tax_and_credits": round(float(total_row.get("tax_and_credits", 0.0) or 0.0), 2),
        "cm2_profit": round(cm2_profit_productwise, 2),
        "profit_percentage": round(
            (total_cm2_profit / total_net_sales * 100) if total_net_sales else 0,
            2
        ),
        "current_net_reimbursement": round(global_current_net_reimbursement, 2),
        "debt_payment": round(float(total_row.get("debt_payment", 0.0) or 0.0), 2),
        "disbursement": round(float(total_row.get("disbursement", 0.0) or 0.0), 2),
        "total_ads": round(total_ads, 2),
        "total_cm2_profit": round(total_cm2_profit, 2),
        "total_cm2_margins": round(total_cm2_margins, 2),
        "tacos_total_advertising_cost_of_sale": round(tacos, 2),
        "reimbursement_vs_cm2_margins": total_row["reimbursement_vs_cm2_margins"],
        "reimbursement_vs_sales": total_row["reimbursement_vs_sales"],
    }

    payload_country = "global" if len(available_countries) > 1 else available_countries[0]

    payload_out = {
        "success": True,
        "country": payload_country,
        "requested_country": "global",
        "available_countries": available_countries,
        "message": (
            "Live GLOBAL data built from UK and US"
            if len(available_countries) > 1
            else f"Live GLOBAL fallback data built from {available_countries[0].upper()} only"
        ),
        "conversion": {
            "from": "GBP",
            "to": "USD",
            "rate": uk_to_usd_rate,
            "month": month_name,
            "year": now_utc.year,
        },
        "skuwise_tables": {
            "us": {
                "name": us_table,
                "saved": False,
                "rows": len(us_response_df) if us_response_df is not None else 0,
                "available": "us" in available_countries,
            },
            "uk": {
                "name": uk_table,
                "saved": False,
                "rows": len(uk_response_df) if uk_response_df is not None else 0,
                "available": "uk" in available_countries,
                "currency": "USD",
                "converted_from": "GBP",
                "conversion_rate": uk_to_usd_rate,
            },
            "global": {
                "name": global_table,
                "saved": True,
                "rows": len(global_df),
                "available": True,
            },
        },
        "skuwise_table": {
            "name": global_table,
            "saved": True,
            "rows": len(global_df),
        },
        "derived_totals_global": derived_totals_global,
        "skuwise_items_us": skuwise_items_us,
        "skuwise_items_uk": skuwise_items_uk,
        "skuwise_items_global": global_df.replace({np.nan: None}).to_dict(orient="records"),
    }

    return payload_out

def _normalize_previous_skuwise_acos(entry):
    """Repair historical ad ratios from the source spend and sales columns."""
    if not isinstance(entry, dict):
        return entry

    for row in entry.get("items") or []:
        if not isinstance(row, dict):
            continue

        def number(*keys):
            for key in keys:
                try:
                    value = float(row.get(key) or 0.0)
                    if math.isfinite(value) and value != 0:
                        return value
                except (TypeError, ValueError, OverflowError):
                    continue
            return 0.0

        ad_spend = number("ads_spend")
        if ad_spend == 0:
            ad_spend = sum(number(key) for key in ("product_spend", "display_spend", "brand_spend"))

        tacos_spend = number(
            "advertising_total_final", "total_ads", "advertising_fees", "ads_spend"
        )
        if tacos_spend == 0:
            tacos_spend = sum(number(key) for key in ("product_spend", "display_spend", "brand_spend"))

        ad_sales = number("ads_sale_amount")
        if ad_sales == 0:
            ad_sales = sum(number(key) for key in ("sp_ads_sales", "sd_ads_sales", "sb_ads_sales"))
            if ad_sales:
                row["ads_sale_amount"] = round(ad_sales, 2)

        net_sales = number("net_sales")
        # This dashboard's legacy `acos` field is used for TACoS; keep it on
        # total advertising spend / net sales. `ads_acos` uses ad-attributed sales.
        row["acos"] = round(tacos_spend / net_sales * 100.0, 2) if net_sales else 0.0
        row["tacos_total_advertising_cost_of_sale"] = row["acos"]
        row["tacos_pct"] = row["acos"]
        row["ads_acos"] = round(ad_spend / ad_sales * 100.0, 2) if ad_sales else 0.0

    return entry


def _load_previous_skuwise_months(user_id, country, now_utc, count=2):
    """Read full historical monthly SKU tables, without mutating them."""
    from sqlalchemy import text as sql_text
    from datetime import date
    from decimal import Decimal

    out = []
    for offset in range(1, count + 1):
        year = now_utc.year
        month = now_utc.month - offset
        while month <= 0:
            month += 12
            year -= 1

        table_name = _build_skuwise_table_name(user_id, country, month, year)
        entry = {"year": year, "month": month, "table": table_name,
                 "found": False, "count": 0, "items": []}
        try:
            with PHORMULA_ENGINE.connect() as conn:
                exists = conn.execute(
                    sql_text("SELECT to_regclass(:table_name)"),
                    {"table_name": f"public.{table_name}"},
                ).scalar()
                if exists is not None:
                    # Identifier originates solely from validated internal components.
                    rows = conn.execute(
                        sql_text(f'SELECT * FROM public."{table_name}" ORDER BY id ASC')
                    ).mappings().all()
                    entry["found"] = True
                    entry["items"] = [
                        {key: (value.isoformat() if isinstance(value, (datetime, date))
                               else float(value) if isinstance(value, Decimal)
                               else value)
                         for key, value in row.items()}
                        for row in rows
                    ]
                    entry["count"] = len(entry["items"])
        except Exception as exc:
            entry["error"] = str(exc)
        out.append(_normalize_previous_skuwise_acos(entry))
    return out


@amazon_api_bp.route("/amazon_api/finances/mtd_transactions", methods=["GET"])
def finances_mtd_transactions():
    
    def _json_safe(obj):
        """Recursively convert NaN/Inf to None so jsonify returns valid JSON."""
        if obj is None:
            return None
        if isinstance(obj, float):
            return obj if math.isfinite(obj) else None
        if isinstance(obj, dict):
            return {k: _json_safe(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [_json_safe(x) for x in obj]
        return obj

    # ---------------- Auth ----------------
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"success": False, "error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]
    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = int(payload["user_id"])
    except jwt.ExpiredSignatureError:
        return jsonify({"success": False, "error": "Token has expired"}), 401
    except jwt.InvalidTokenError:
        return jsonify({"success": False, "error": "Invalid token"}), 401

    # ---------------- Params ----------------
    marketplace_id = request.args.get("marketplace_id")
    transaction_type_filter = request.args.get("transaction_type")
    response_format = (request.args.get("format") or "json").lower()
    store_in_db = (request.args.get("store_in_db", "true").lower() != "false")
    placement_only = request.args.get("placement_only", "false").lower() == "true"
    if placement_only:
        store_in_db = False
    
    ui_country = (request.args.get("country") or "").strip().lower() or "uk"
    promotions_placement = request.args.get(
        "promotions_placement", "in_net_sales"
    )
    amazon_fees_placement = request.args.get(
        "amazon_fees_placement", "before_cm1"
    )
    if promotions_placement not in VALID_PROMOTIONS_PLACEMENTS:
        return jsonify({"success": False, "error": "Invalid promotions placement"}), 400
    if amazon_fees_placement not in VALID_AMAZON_FEES_PLACEMENTS:
        return jsonify({"success": False, "error": "Invalid Amazon Fees placement"}), 400

    if ui_country == "global":
        payload_out = get_current_global_data_for_live_bi(
            user_id,
            persist=not placement_only,
        )
        apply_pnl_column_placements_to_payload(
            payload_out,
            {
                "skuwise_items_global": (
                    "derived_totals_global",
                    "dashboard_totals_global",
                ),
                "skuwise_items_uk": ("derived_totals_uk", "dashboard_totals_uk"),
                "skuwise_items_us": ("derived_totals_us", "dashboard_totals_us"),
            },
            promotions_placement,
            amazon_fees_placement,
        )
        previous_global = {}
        try:
            # Import at request time to avoid a module-level circular import.
            from app.routes.live_data_bi_routes import get_previous_global_data_for_live_bi

            previous_global = get_previous_global_data_for_live_bi(
                user_id,
                as_of=request.args.get("as_of"),
                start_day=request.args.get("start_day", type=int),
                end_day=request.args.get("end_day", type=int),
                end_day_uk=request.args.get("end_day_uk", type=int),
                end_day_us=request.args.get("end_day_us", type=int),
            )
        except Exception:
            previous_global = {}

        payload_out["dashboard_card_metrics"] = _build_dashboard_card_metrics(
            payload_out.get("derived_totals_global") or {},
            previous_source,
        )
        payload_out["previous_skuwise_items_global"] = previous_global.get("skuwise_items_global") or []
        payload_out["previous_skuwise_items_uk"] = previous_global.get("skuwise_items_uk") or []
        payload_out["previous_skuwise_items_us"] = previous_global.get("skuwise_items_us") or []
        payload_out["dashboard_card_metrics_by_country"] = {}
        for card_country in ("uk", "us"):
            current_rows = payload_out.get(f"skuwise_items_{card_country}") or []
            current_total = next(
                (
                    row for row in current_rows
                    if str(row.get("sku") or "").strip().upper() in {"TOTAL", "GRAND_TOTAL"}
                    or str(row.get("product_name") or "").strip().lower() in {"total", "grand total"}
                ),
                {},
            )
            previous_country_source = previous_global.get(f"dashboard_totals_{card_country}") or {
                **(previous_global.get(f"derived_totals_{card_country}") or {}),
                **(previous_global.get(f"aligned_totals_{card_country}") or {}),
            }
            payload_out["dashboard_card_metrics_by_country"][card_country] = (
                _build_dashboard_card_metrics(current_total, previous_country_source)
            )
        try:
            from app.routes.live_data_bi_routes import _build_unit_economics_comparisons

            payload_out["unit_economics_comparisons"] = _build_unit_economics_comparisons(
                payload_out.get("skuwise_items_global") or [],
                payload_out.get("previous_skuwise_items_global") or [],
                country="global",
                currency="USD",
                label_a="Current MTD",
                label_b="Previous MTD",
                promotions_placement=promotions_placement,
            )
        except Exception:
            current_app.logger.exception("Global MTD Unit Economics cache build failed")
            payload_out["unit_economics_comparisons"] = {}
        selected_sku = request.args.get("unit_economics_sku")
        if selected_sku:
            raw_identity = selected_sku.strip().lower()
            payload_out["unit_economics_comparison"] = (
                payload_out["unit_economics_comparisons"].get(raw_identity)
            )
        return jsonify(_json_safe(payload_out)), 200

    transaction_status = (
        request.args.get("transaction_status", "all")
        .strip()
        .upper()
    )

    # ---------------- Region + marketplace ----------------
    client = AmazonSPAPIClient()
    _apply_region_and_marketplace_from_request(client)

    au = amazon_user.query.filter_by(
        user_id=user_id,
        marketplace_id=client.marketplace_id
    ).first()
    if not au or not au.refresh_token:
        return (
            jsonify(
                {
                    "success": False,
                    "error": "Amazon account not connected for this region",
                    "status": "no_refresh_token",
                }
            ),
            400,
        )

    client.set_refresh_token(au.refresh_token)

    now_utc = datetime.now(timezone.utc)
    posted_after, posted_before = _month_to_date_range_utc_safe(now_utc, safety_minutes=10)

    # ---------------- Month meta ----------------
    month_name = _month_name_lower(now_utc.month)  # e.g. "february"

    # ---------------- COGS meta ----------------
    user_currency = DEFAULT_SKU_PRICE_CURRENCY
    selected_currency = COUNTRY_TO_SELECTED_CURRENCY.get(ui_country, user_currency)

    sku_price_map = fetch_sku_price_map(user_id=user_id, country=ui_country)
    conversion_rate_fx = fetch_conversion_rate(
        country=ui_country,
        year=now_utc.year,
        month_name=month_name,
        user_currency=user_currency,
        selected_currency=selected_currency,
    )

    # ---------------- Fetch MTD ----------------
    params = {
        "postedAfter": posted_after,
        "postedBefore": posted_before,
        "marketplaceId": marketplace_id or client.marketplace_id,
    }
    if transaction_status and transaction_status.lower() not in ("all", ""):
        params["transactionStatus"] = transaction_status

    all_rows = []

    while True:
        res = client.make_api_call(
            "/finances/2024-06-19/transactions",
            method="GET",
            params=params,
        )

        if not res or "error" in res:
            return jsonify({
                "success": False,
                "error": res or {
                    "error": "Unknown SP-API error"
                },
            }), 502

        payload_res = res.get("payload") or res
        transactions = payload_res.get("transactions") or []

        for tx in transactions:
            tx = tx or {}

            tstatus = tx.get("transactionStatus")
            ttype = tx.get("transactionType")

            if transaction_status not in {"ALL", ""}:
                if (
                    str(tstatus or "").strip().upper()
                    != transaction_status
                ):
                    continue

            if (
                transaction_type_filter
                and str(ttype or "").strip()
                != str(transaction_type_filter).strip()
            ):
                continue

            for row in _flatten_transaction_to_rows(tx):
                sku = str(row.get("sku") or "").strip()
                qty = _i(row.get("quantity")) or 0
                price = sku_price_map.get(sku) if sku else None

                row["cogs"] = (
                    float(qty)
                    * float(price)
                    * float(conversion_rate_fx)
                    if (
                        price is not None
                        and qty > 0
                        and conversion_rate_fx is not None
                    )
                    else 0.0
                )

                all_rows.append(row)

        next_token = payload_res.get("nextToken")

        if not next_token:
            break

        params = {"nextToken": next_token}


    # Outside while loop
    count_before_status_dedupe = len(all_rows)

    all_rows = dedupe_rows_by_order_id(all_rows)

    count_after_status_dedupe = len(all_rows)

    status_dedupe_rows_removed = (
        count_before_status_dedupe
        - count_after_status_dedupe
    )


    # Must also be outside the while loop
    before_previous_month_filter_count = len(all_rows)

    try:
        all_rows, previous_month_filter = (
            _remove_orders_existing_in_previous_month(
                all_rows,
                user_id=user_id,
                country=ui_country,
                year=now_utc.year,
                month=now_utc.month,
                db_url=db_url,
            )
        )
    except Exception as exc:
        return jsonify({
            "success": False,
            "error": "Previous-month liveorder comparison failed",
            "details": str(exc),
        }), 500

    after_previous_month_filter_count = len(all_rows)

    previous_month_rows_removed = (
        before_previous_month_filter_count
        - after_previous_month_filter_count
    )

    add_profit_column_from_uk_profit(
        all_rows,
        country=ui_country,
    )

    # Gross Sales business rule: product_sales only.
    for r in all_rows:
        r["gross_sales"] = round(float(r.get("product_sales", 0.0) or 0.0), 2)

    marketplace_name = (
        "Amazon.com"
        if ui_country in ("us", "usa", "united_states")
        else "Amazon.co.uk"
    )

    db_result = None

    if store_in_db:
        try:
            with AMAZON_ENGINE.begin() as conn:
                conn.execute(
                    text("""
                        DELETE FROM public.liveorders
                        WHERE user_id = :user_id
                        AND marketplace = :marketplace
                    """),
                    {
                        "user_id": user_id,
                        "marketplace": marketplace_name,
                    },
                )

            db_result = upsert_liveorders_from_rows(
                all_rows,
                user_id=user_id,
                country=ui_country,
                now_utc=now_utc,
            )

        except Exception as exc:
            db.session.rollback()

            return jsonify({
                "success": False,
                "error": f"DB store failed: {str(exc)}",
            }), 500

    # ---------------- totals ----------------
    totals = compute_totals(all_rows)

    tax_and_credits_total = (
        float(totals.get("postage_credits", 0.0))
        + float(totals.get("gift_wrap_credits", 0.0))
        + float(totals.get("product_sales_tax", 0.0))
        + float(totals.get("shipping_credits_tax", 0.0))
        + float(totals.get("giftwrap_credits_tax", 0.0))
        + float(totals.get("promotional_rebates_tax", 0.0))
        + float(totals.get("marketplace_facilitator_tax", 0.0))
    )
    totals["tax_and_credits"] = round(tax_and_credits_total, 2)

    selling_fees = float(totals.get("selling_fees", 0.0))
    fba_fees = float(totals.get("fba_fees", 0.0))
    amazon_fees = abs(selling_fees) + abs(fba_fees)

    gross_sales_total = float(totals.get("gross_sales", 0.0))
    net_sales = 0.0

    qty_total = float(totals.get("quantity", 0.0)) or 0.0
    return_qty_total = 0.0

    df_all_for_asp = pd.DataFrame(all_rows) if all_rows else pd.DataFrame()

    if not df_all_for_asp.empty and "quantity" in df_all_for_asp.columns:
        for col in ["description", "type", "transaction_type"]:
            if col not in df_all_for_asp.columns:
                df_all_for_asp[col] = ""

        desc_lower = df_all_for_asp["description"].fillna("").astype(str).str.lower()
        type_lower = df_all_for_asp["type"].fillna("").astype(str).str.lower()
        transaction_type_lower = df_all_for_asp["transaction_type"].fillna("").astype(str).str.lower()

        return_mask = (
            desc_lower.str.contains("refund|return", case=False, na=False, regex=True)
            | type_lower.str.contains("refund|return", case=False, na=False, regex=True)
            | transaction_type_lower.str.contains("refund|return", case=False, na=False, regex=True)
        )

        return_qty_total = float(
            pd.to_numeric(df_all_for_asp.loc[return_mask, "quantity"], errors="coerce")
            .fillna(0.0)
            .abs()
            .sum()
        )

    net_qty_total = max(qty_total - return_qty_total, 0.0)

    asp = 0.0

    profit_total = float(totals.get("profit", 0.0))

    # ---------------- platform + advertising fees (dashboard) ----------------
    df_all = pd.DataFrame(all_rows) if all_rows else pd.DataFrame()

    # ---------------- REFUND SALES FIX ----------------
    refund_sales_df = pd.DataFrame(columns=["sku", "refund_sales"])
    refund_sales_total = 0.0

    if not df_all.empty:
        for col, default in [
            ("sku", ""),
            ("type", ""),
            ("transaction_type", ""),
            ("description", ""),
            ("product_sales", 0.0),
        ]:
            if col not in df_all.columns:
                df_all[col] = default

        df_all["sku"] = df_all["sku"].fillna("").astype(str).str.strip()
        df_all["type"] = df_all["type"].fillna("").astype(str).str.strip()
        df_all["transaction_type"] = df_all["transaction_type"].fillna("").astype(str).str.strip()
        df_all["description"] = df_all["description"].fillna("").astype(str).str.strip()

        df_all["product_sales"] = pd.to_numeric(
            df_all["product_sales"],
            errors="coerce"
        ).fillna(0.0)

        refund_mask_all = (
            df_all["type"].str.contains("refund|return", case=False, na=False, regex=True)
            | df_all["transaction_type"].str.contains("refund|return", case=False, na=False, regex=True)
            | df_all["description"].str.contains("refund|return", case=False, na=False, regex=True)
        )

        refund_sales_df = (
            df_all.loc[
                refund_mask_all
                & df_all["sku"].notna()
                & (df_all["sku"] != "")
                & (df_all["sku"] != "0"),
                ["sku", "product_sales"]
            ]
            .groupby("sku", as_index=False)["product_sales"]
            .sum()
            .rename(columns={"product_sales": "refund_sales"})
        )

        refund_sales_df["refund_sales"] = pd.to_numeric(
            refund_sales_df["refund_sales"],
            errors="coerce"
        ).fillna(0.0).abs()

        refund_sales_total = float(refund_sales_df["refund_sales"].sum()) if not refund_sales_df.empty else 0.0

        # Net Sales business rule:
        # gross_sales - refund_sales - absolute promotional_rebates.
        promotional_rebates_total = float(totals.get("promotional_rebates", 0.0) or 0.0)
        net_sales = round(
            float(gross_sales_total or 0.0)
            - abs(float(refund_sales_total or 0.0))
            - abs(promotional_rebates_total),
            2,
        )

        # Recalculate ASP using final net_sales
        asp = (net_sales / net_qty_total) if net_qty_total else 0.0

        platform_fee_total = 0.0
        advertising_fee_total = 0.0
        shipment_fees = 0.0

    # totals stored in SKU-wise table
    platformfeenew_total = 0.0
    platform_fee_inventory_storage_total = 0.0
    short_term_storage_fee_total = 0.0
    long_term_storage_fee_total = 0.0
    awd_storage_fee_total = 0.0
    storage_fee_total = 0.0
    platform_management_fees_total = 0.0
    placement_fee_total = 0.0
    customs_fee_total = 0.0
    shipping_charges_total = 0.0
    fba_disposal_total = 0.0
    dealsvouchar_ads_total = 0.0
    short_term_storage_fee_df = pd.DataFrame(columns=["sku", "short_term_storage_fee"])
    long_term_storage_fee_df = pd.DataFrame(columns=["sku", "long_term_storage_fee"])
    awd_storage_fee_df = pd.DataFrame(columns=["sku", "awd_storage_fee"])
    platform_management_fees_df = pd.DataFrame(columns=["sku", "platform_management_fees"])
    placement_fee_df = pd.DataFrame(columns=["sku", "placement_fee"])
    customs_fee_df = pd.DataFrame(columns=["sku", "customs_fee"])
    shipment_fees_df = pd.DataFrame(columns=["sku", "shipment_fees"])
    fba_disposal_df = pd.DataFrame(columns=["sku", "fba_disposal"])
    lost_total_df = pd.DataFrame(columns=["sku", "lost_total"])
    misc_transaction_df = pd.DataFrame(columns=["sku", "misc_transaction"])
    misc_transaction_total = 0.0
    other_adjustment_df = pd.DataFrame(columns=["sku", "other_adjustment"])
    other_adjustment_total = 0.0

    if not df_all.empty:
        for col, default in [
            ("description", ""),
            ("total", 0.0),
            ("platform_fees", 0.0),
            ("advertising_cost", 0.0),
            ("sku", ""),
            ("type", ""),
        ]:
            if col not in df_all.columns:
                df_all[col] = default

        platform_fee_total, _, _ = uk_platform_fee(df_all, country=ui_country, want_breakdown=False)
        advertising_fee_total, _, _ = uk_advertising(df_all, country=ui_country, want_breakdown=False)

        desc_all = df_all["description"].fillna("").astype(str)

        duplicate_prone_account_fee_keywords = (
            "fbainboundconvenience",
            "awdprocessingfee",
            "agsglobalinboundtransportation",
            "awdtransportationfee",
            "fbastoragebilling",
            "fbalongtermstoragebilling",
            "starstoragebilling",
            "fbastoragefeeadjustment",
            "storagereservationbilling",
        )

        def _keywords_need_account_fee_duplicate_guard(keywords):
            normalized = [str(keyword or "").strip().casefold() for keyword in keywords]
            return any(
                fee_keyword in keyword or keyword in fee_keyword
                for keyword in normalized
                for fee_keyword in duplicate_prone_account_fee_keywords
                if keyword
            )

        def _dedupe_duplicate_prone_account_fee_rows(df_fee):
            dedupe_cols = [
                col
                for col in [
                    "date_time",
                    "settlement_id",
                    "type",
                    "transaction_type",
                    "order_id",
                    "sku",
                    "description",
                    "quantity",
                    "total",
                ]
                if col in df_fee.columns
            ]
            if not dedupe_cols:
                return df_fee
            return df_fee.drop_duplicates(subset=dedupe_cols)

        def sum_total_where_desc_contains(keywords):
            if "total" not in df_all.columns:
                return 0.0
            pattern = "|".join([re.escape(k) for k in keywords])
            mask = desc_all.str.contains(pattern, case=False, na=False, regex=True)
            matched = df_all.loc[mask].copy()
            if _keywords_need_account_fee_duplicate_guard(keywords):
                matched = _dedupe_duplicate_prone_account_fee_rows(matched)
            return float(pd.to_numeric(matched["total"], errors="coerce").fillna(0.0).sum())
        
        def sku_sum_total_where_desc_contains(keywords, out_col):
            if "total" not in df_all.columns:
                return pd.DataFrame(columns=["sku", out_col])

            pattern = "|".join([re.escape(k) for k in keywords])
            mask = desc_all.str.contains(pattern, case=False, na=False, regex=True)
            matched = df_all.loc[mask].copy()
            if _keywords_need_account_fee_duplicate_guard(keywords):
                matched = _dedupe_duplicate_prone_account_fee_rows(matched)

            tmp = matched.loc[
                matched["sku"].notna()
                & (matched["sku"].astype(str).str.strip() != "")
                & (matched["sku"].astype(str).str.strip() != "0"),
                ["sku", "total"]
            ].copy()

            tmp["sku"] = tmp["sku"].astype(str).str.strip()
            tmp["total"] = pd.to_numeric(tmp["total"], errors="coerce").fillna(0.0)

            out = (
                tmp.groupby("sku", as_index=False)["total"]
                .sum()
                .rename(columns={"total": out_col})
            )

            out[out_col] = pd.to_numeric(out[out_col], errors="coerce").fillna(0.0).abs()
            return out
        # ---------------- SHIPMENT FEES ----------------
        shipment_keywords = [
            "FBA international shipping charge",
            "FBA Inbound Placement Service Fee",
            "FBA international shipping customs charge",
            "FBAInboundConvenience",
        ]

        shipment_fees = abs(
            sum_total_where_desc_contains(shipment_keywords)
)

        platformfeenew_total = sum_total_where_desc_contains(["Subscription"])

        platform_fee_inventory_storage_total = sum_total_where_desc_contains(
            [
                "FBA Return Fee",
                "FBA Long-Term Storage Fee",
                "FBA storage fee",
                "FBADisposal",
                "FBAStorageBilling",
                "FBALongTermStorageBilling",
                "STARStorageBilling",
                "INCORRECT_FEES_NON_ITEMIZED",
                "StorageReservationBilling",
            ]
        )
        short_term_storage_fee_total = abs(sum_total_where_desc_contains([
            "FBAStorageBilling"
        ]))

        long_term_storage_fee_total = abs(sum_total_where_desc_contains([
            "FBALongTermStorageBilling"
        ]))

        awd_storage_fee_total = abs(sum_total_where_desc_contains([
            "STARStorageBilling"
        ]))
        storage_fee_total = short_term_storage_fee_total + long_term_storage_fee_total + awd_storage_fee_total

        platform_management_fees_total = abs(sum_total_where_desc_contains([
            "PaidServicesCharge",
            "Subscription",
        ]))

        placement_fee_total = sum_total_where_desc_contains([
            "FBAInboundConvenience",
            "AWDProcessingFee",
        ])
        customs_fee_total = sum_total_where_desc_contains([
            "AGSGlobalInboundTransportation",
        ])
        shipment_fees = abs(sum_total_where_desc_contains([
            "AWDTransportationFee",
        ]))
        shipping_charges_total = (
            abs(placement_fee_total)
            + abs(customs_fee_total)
            + abs(shipment_fees)
        )

        fba_disposal_total = abs(sum_total_where_desc_contains([
            "FBADisposal"
        ]))

        # FBA storage fee adjustments are tracked separately and must not
        # be included in misc_transaction. Preserve the report amount as
        # a positive dashboard metric.
        other_adjustment_total = abs(sum_total_where_desc_contains([
            "FBAStorageFeeAdjustment"
        ]))

        short_term_storage_fee_df = sku_sum_total_where_desc_contains(
            ["FBAStorageBilling"],
            "short_term_storage_fee"
        )

        long_term_storage_fee_df = sku_sum_total_where_desc_contains(
            ["FBALongTermStorageBilling"],
            "long_term_storage_fee"
        )

        awd_storage_fee_df = sku_sum_total_where_desc_contains(
            ["STARStorageBilling"],
            "awd_storage_fee"
        )

        platform_management_fees_df = sku_sum_total_where_desc_contains(
            ["PaidServicesCharge", "Subscription"],
            "platform_management_fees"
        )
        placement_fee_df = sku_sum_total_where_desc_contains(
            ["FBAInboundConvenience", "AWDProcessingFee"],
            "placement_fee"
        )
        customs_fee_df = sku_sum_total_where_desc_contains(
            ["AGSGlobalInboundTransportation"],
            "customs_fee"
        )
        shipment_fees_df = sku_sum_total_where_desc_contains(
            ["AWDTransportationFee"],
            "shipment_fees"
        )

        fba_disposal_df = sku_sum_total_where_desc_contains(
            ["FBADisposal"],
            "fba_disposal"
        )

        other_adjustment_df = sku_sum_total_where_desc_contains(
            ["FBAStorageFeeAdjustment"],
            "other_adjustment"
        )

        dealsvouchar_ads_total = sum_total_where_desc_contains(
            [
                "Cost of Advertising",
                "Coupon Redemption Fee",
                "Deals",
                "Lightning Deal",
                "CouponPerformanceEvent",
                "CouponParticipationEvent",
                "SellerDealComplete",
                "VineCharge",
                "SellerPoweredCoupon",
                "DealParticipationEvent",
                "DealPerformanceEvent",
            ]
        )

        LOST_DESCRIPTIONS = {
            "REVERSAL_REIMBURSEMENT",
            "WAREHOUSE_LOST",
            "WAREHOUSE_DAMAGE",
            "MISSING_FROM_INBOUND",
            "MISSING_FROM_INBOUND_CLAWBACK",
            "COMPENSATED_CLAWBACK",
            "FREE_REPLACEMENT_REFUND_ITEMS",
        }
        lost_mask = df_all["description"].fillna("").astype(str).str.strip().isin(LOST_DESCRIPTIONS)

        tmp = df_all.loc[lost_mask, ["sku", "total"]].copy()
        tmp["sku"] = tmp["sku"].fillna("").astype(str).str.strip()
        tmp["total"] = pd.to_numeric(tmp["total"], errors="coerce").fillna(0.0)

        lost_total_df = (
            tmp[tmp["sku"] != ""]
            .groupby("sku", as_index=False)["total"]
            .sum()
            .rename(columns={"total": "lost_total"})
        )

        # Store lost_total as positive value
        lost_total_df["lost_total"] = (
            pd.to_numeric(lost_total_df["lost_total"], errors="coerce")
            .fillna(0.0)
            .abs()
        )
        # ---------------- MISC TRANSACTION ----------------

        def _norm_key(x):
            return re.sub(r"\s+", " ", str(x or "").strip()).casefold()

        df_all["sku"] = df_all["sku"].fillna("").astype(str).str.strip()
        df_all["description"] = df_all["description"].fillna("").astype(str).str.strip()
        df_all["total"] = pd.to_numeric(df_all["total"], errors="coerce").fillna(0.0)

        # Some rows may have transaction type in transaction_type instead of type
        if "type" not in df_all.columns:
            df_all["type"] = ""

        df_all["type_norm"] = df_all["type"].fillna("").astype(str).str.strip()

        if "transaction_type" in df_all.columns:
            df_all["type_norm"] = df_all["type_norm"].where(
                df_all["type_norm"] != "",
                df_all["transaction_type"].fillna("").astype(str).str.strip()
            )

        df_all["desc_key"] = df_all["description"].map(_norm_key)
        df_all["type_key"] = df_all["type_norm"].map(_norm_key)

        EXCLUDE_DESCRIPTIONS = {
            # Advertising / deals
            "Cost of Advertising",
            "Coupon Redemption Fee",
            "Deals",
            "Lightning Deal",
            "ProductAdsPayment",
            "CouponPerformanceEvent",
            "CouponParticipationEvent",
            "SellerDealComplete",
            "VineCharge",
            "SellerPoweredCoupon",
            "DealParticipationEvent",
            "DealPerformanceEvent",

            # Platform / storage / shipment buckets
            "FBA Return Fee",
            "FBA Long-Term Storage Fee",
            "FBA storage fee",
            "FBADisposal",
            "FBAStorageBilling",
            "FBALongTermStorageBilling",
            "STARStorageBilling",
            "INCORRECT_FEES_NON_ITEMIZED",
            "StorageReservationBilling",
            "FBAStorageFeeAdjustment",
            "Subscription",
            "PaidServicesCharge",
            "FBAInboundConvenience",
            "AWDProcessingFee",
            "AWDTransportationFee",
            "AGSGlobalInboundTransportation",

            # Normal payment / refund / transfer buckets
            "Order Payment",
            "Refund",
            "Disbursement",
            "DebtPayment",

            # Lost / reimbursement bucket
            "REVERSAL_REIMBURSEMENT",
            "WAREHOUSE_LOST",
            "WAREHOUSE_DAMAGE",
            "MISSING_FROM_INBOUND",
            "MISSING_FROM_INBOUND_CLAWBACK",
            "COMPENSATED_CLAWBACK",
            "FREE_REPLACEMENT_REFUND_ITEMS",
        }

        EXCLUDE_TYPES = {
            "Transfer",
            "Refund",
        }

        exclude_desc_keys = {_norm_key(x) for x in EXCLUDE_DESCRIPTIONS}
        exclude_type_keys = {_norm_key(x) for x in EXCLUDE_TYPES}

        leftout_mask = (
            ~df_all["desc_key"].isin(exclude_desc_keys)
            & ~df_all["desc_key"].str.contains("starstoragebilling", case=False, regex=False, na=False)
            & ~df_all["type_key"].isin(exclude_type_keys)
        )

        all_misc_transaction_total = (
            pd.to_numeric(
                df_all.loc[leftout_mask, "total"],
                errors="coerce"
            )
            .fillna(0.0)
            .sum()
        )

        # misc_transaction is SKU-wise only; blank/unassigned misc rows move
        # to other_adjustment so the displayed grand total matches SKU rows.
        tmp_misc = df_all.loc[
            leftout_mask
            & df_all["sku"].notna()
            & (df_all["sku"].astype(str).str.strip() != "")
            & (df_all["sku"].astype(str).str.strip() != "0")
            & (df_all["sku"].astype(str).str.strip().str.lower() != "none"),
            ["sku", "total"]
        ].copy()
        tmp_misc["sku"] = tmp_misc["sku"].astype(str).str.strip()
        tmp_misc["total"] = pd.to_numeric(tmp_misc["total"], errors="coerce").fillna(0.0)

        misc_transaction_df = (
            tmp_misc.groupby("sku", as_index=False)["total"]
            .sum()
            .rename(columns={"total": "misc_transaction"})
        )

        misc_transaction_df["misc_transaction"] = pd.to_numeric(
            misc_transaction_df["misc_transaction"],
            errors="coerce"
        ).fillna(0.0)

        misc_transaction_total = float(misc_transaction_df["misc_transaction"].sum())
        unassigned_misc_transaction_total = (
            float(all_misc_transaction_total or 0.0)
            - misc_transaction_total
        )
        other_adjustment_total = (
            float(other_adjustment_total or 0.0)
            + abs(unassigned_misc_transaction_total)
        )

    platform_fee_total = float(platform_fee_total or 0.0)
    advertising_fee_total = float(advertising_fee_total or 0.0)

    cm2_profit_dashboard = profit_total - advertising_fee_total - platform_fee_total
    profit_percentage = (cm2_profit_dashboard / net_sales * 100) if net_sales else 0.0
    current_net_reimbursement = compute_net_reimbursement_from_df(df_all) if not df_all.empty else 0.0
    payment_breakup = (
        compute_debt_payment_disbursement_from_df(df_all)
        if not df_all.empty
        else {"debt_payment": 0.0, "disbursement": 0.0}
    )

    debt_payment_total = payment_breakup["debt_payment"]
    disbursement_total = payment_breakup["disbursement"]
    # ================= NEW CALCULATIONS =================

    total_ads = float(advertising_fee_total or 0.0)

    total_cm2_profit = float(cm2_profit_dashboard or 0.0)
    promotional_rebates_total = float(totals.get("promotional_rebates", 0.0) or 0.0)
    promotional_rebates_percentage = (
        promotional_rebates_total / float(net_sales) * 100.0
    ) if float(net_sales or 0.0) else 0.0

    total_cm2_margins = (
        total_cm2_profit / float(net_sales) * 100.0
    ) if float(net_sales or 0.0) else 0.0

    tacos = (
        total_ads / float(net_sales) * 100.0
    ) if float(net_sales or 0.0) else 0.0

    reimbursement_vs_cm2_margins = (
        float(current_net_reimbursement or 0.0) / total_cm2_profit * 100.0
    ) if total_cm2_profit else 0.0

    reimbursement_vs_sales = (
        float(current_net_reimbursement or 0.0) / float(net_sales) * 100.0
    ) if float(net_sales or 0.0) else 0.0

    derived_totals = {
        "lost_total": round(float(lost_total_df["lost_total"].sum()), 2),
        "amazon_fees": round(amazon_fees, 2),
        "platform_fee": round(platform_fee_total, 2),
        "platform_fee_inventory_storage": round(float(platform_fee_inventory_storage_total or 0.0), 2),
        "short_term_storage_fee": round(float(short_term_storage_fee_total or 0.0), 2),
        "long_term_storage_fee": round(float(long_term_storage_fee_total or 0.0), 2),
        "awd_storage_fee": round(float(awd_storage_fee_total or 0.0), 2),
        "storage_fee": round(float(storage_fee_total or 0.0), 2),
        "platform_management_fees": round(float(platform_management_fees_total or 0.0), 2),
        "placement_fee": round(float(placement_fee_total or 0.0), 2),
        "customs_fee": round(float(customs_fee_total or 0.0), 2),
        "shipping_charges": round(float(shipping_charges_total or 0.0), 2),
        "fba_disposal": round(float(fba_disposal_total or 0.0), 2),
        "other_adjustment": round(float(other_adjustment_total or 0.0), 2),
        "advertising_fees": round(advertising_fee_total, 2),
        "shipment_fees": round(float(shipment_fees or 0.0), 2),
        "net_sales": round(net_sales, 2),
        "gross_sales": round(gross_sales_total, 2),
        "refund_sales": round(float(refund_sales_total or 0.0), 2),
        "promotional_rebates": round(promotional_rebates_total, 2),
        "promotional_rebates_percentage": round(promotional_rebates_percentage, 2),
        "asp": round(asp, 2),
        "profit": round(profit_total, 2),
        "cm2_profit": round(cm2_profit_dashboard, 2),
        "profit_percentage": round(profit_percentage, 2),
        "current_net_reimbursement": round(float(current_net_reimbursement or 0.0), 2),
        "debt_payment": round(float(debt_payment_total or 0.0), 2),
        "disbursement": round(float(disbursement_total or 0.0), 2),
        # new columns
        "total_ads": round(total_ads, 2),
        "total_cm2_profit": round(total_cm2_profit, 2),
        "total_cm2_margins": round(total_cm2_margins, 2),
        "tacos_total_advertising_cost_of_sale": round(tacos, 2),
        "reimbursement_vs_cm2_margins": round(reimbursement_vs_cm2_margins, 2),
        "reimbursement_vs_sales": round(reimbursement_vs_sales, 2),
    }

    previous_period = get_previous_month_mtd_payload(
        user_id=user_id,
        country=ui_country,
        now_utc=now_utc,
        as_of=request.args.get("as_of"),
        start_day=request.args.get("start_day", type=int),
        end_day=request.args.get("end_day", type=int),
    )
    try:
        previous_months_count = int(request.args.get("previous_months", "2"))
        if not 1 <= previous_months_count <= 24:
            raise ValueError
    except (TypeError, ValueError):
        return jsonify({"success": False, "error": "previous_months must be 1 to 24"}), 400
    previous_months_skuwise = _load_previous_skuwise_months(
        user_id, ui_country, now_utc, previous_months_count
    )

    # ============================================================
    # SKU-WISE TABLE
    # ============================================================
    skuwise_table_name = f"skuwisemonthly_{int(user_id)}_{_safe_ident(ui_country)}_{_safe_ident(month_name)}{int(now_utc.year)}"
    ads_table_name = _build_adsmonthly_table_name(user_id, ui_country, now_utc.month, now_utc.year)

    sku_summary_saved = False
    sku_summary_rows = 0
    skuwise_items = []

    if not df_all.empty:
        # safe sku column
        if "sku" not in df_all.columns:
            df_all["sku"] = ""
        df_all["sku"] = df_all["sku"].fillna("").astype(str).str.strip()

        df_skus = df_all[df_all["sku"] != ""].copy()

        # ------------------------------------------------------------
        # QUANTITY / RETURN QUANTITY FIX
        # ------------------------------------------------------------

        for col, default in [
            ("description", ""),
            ("type", ""),
            ("transaction_type", ""),
            ("quantity", 0.0),
        ]:
            if col not in df_skus.columns:
                df_skus[col] = default

        df_skus["quantity"] = pd.to_numeric(
            df_skus["quantity"], errors="coerce"
        ).fillna(0.0)

        desc_lower = df_skus["description"].fillna("").astype(str).str.lower()
        type_lower = df_skus["type"].fillna("").astype(str).str.lower()
        transaction_type_lower = df_skus["transaction_type"].fillna("").astype(str).str.lower()

        return_mask = (
            desc_lower.str.contains("refund|return", case=False, na=False, regex=True)
            | type_lower.str.contains("refund|return", case=False, na=False, regex=True)
            | transaction_type_lower.str.contains("refund|return", case=False, na=False, regex=True)
        )

        sales_mask = ~return_mask
        if ui_country in {"uk", "us"}:
            # UK/US unit counts come only from the transaction type. Inventory
            # reimbursements and other adjustments must not count as units.
            unit_type = type_lower.str.strip()
            sales_mask = unit_type.eq("shipment")
            return_mask = unit_type.eq("refund")

        # UK/US sales quantity counts Shipment rows only.
        df_skus["sales_quantity"] = 0.0
        df_skus.loc[sales_mask, "sales_quantity"] = (
            df_skus.loc[sales_mask, "quantity"].abs()
        )

        # Return quantity only from refund/return rows
        df_skus["return_quantity"] = 0.0
        df_skus.loc[return_mask, "return_quantity"] = (
            df_skus.loc[return_mask, "quantity"].abs()
        )

        preferred_sum_cols = [
            "sales_quantity", "return_quantity","quantity", "product_sales", "product_sales_tax", "postage_credits", "gift_wrap_credits",
            "shipping_credits_tax", "giftwrap_credits_tax", "promotional_rebates", "promotional_rebates_tax",
            "marketplace_facilitator_tax", "selling_fees", "fba_fees", "other", "gross_sales", "cogs", "profit",
        ]
        sum_cols = [c for c in preferred_sum_cols if c in df_skus.columns]

        for c in sum_cols:
            df_skus[c] = pd.to_numeric(df_skus[c], errors="coerce").fillna(0.0)

        df_sku = df_skus.groupby("sku", as_index=False)[sum_cols].sum()

        # ---------------- REFUND SALES SKU-WISE FIX ----------------
        df_sku["sku"] = df_sku["sku"].astype(str).str.strip()

        df_sku = df_sku.drop(columns=["refund_sales"], errors="ignore")
        df_sku = df_sku.merge(refund_sales_df, on="sku", how="left")

        df_sku["refund_sales"] = pd.to_numeric(
            df_sku.get("refund_sales", 0.0),
            errors="coerce"
        ).fillna(0.0)
        
        # ------------------------------------------------------------
        # FINAL REQUIRED QUANTITY COLUMNS
        # ------------------------------------------------------------

        if "sales_quantity" not in df_sku.columns:
            df_sku["sales_quantity"] = 0.0

        if "return_quantity" not in df_sku.columns:
            df_sku["return_quantity"] = 0.0

        df_sku["sales_quantity"] = pd.to_numeric(
            df_sku["sales_quantity"], errors="coerce"
        ).fillna(0.0)

        df_sku["return_quantity"] = pd.to_numeric(
            df_sku["return_quantity"], errors="coerce"
        ).fillna(0.0)

        # Final required quantity columns
        # UK/US quantity is Shipment units; deduct Refund units only once below.
        df_sku["quantity"] = df_sku["sales_quantity"]
        if ui_country not in {"uk", "us"}:
            df_sku["quantity"] = df_sku["quantity"] + df_sku["return_quantity"]

        # total_quantity = quantity - return_quantity
        df_sku["total_quantity"] = (
            pd.to_numeric(df_sku["quantity"], errors="coerce").fillna(0.0)
            - pd.to_numeric(df_sku["return_quantity"], errors="coerce").fillna(0.0)
        )

        df_sku["total_quantity"] = df_sku["total_quantity"].clip(lower=0)

        df_sku["shipment_fees"] = 0.0

        # merge lost_total
        if lost_total_df is not None and not lost_total_df.empty:
            df_sku = df_sku.merge(lost_total_df, on="sku", how="left")

        if "lost_total" not in df_sku.columns:
            df_sku["lost_total"] = 0.0
        df_sku["lost_total"] = pd.to_numeric(df_sku["lost_total"], errors="coerce").fillna(0.0)

        # merge misc_transaction
        if misc_transaction_df is not None and not misc_transaction_df.empty:
            df_sku = df_sku.merge(misc_transaction_df, on="sku", how="left")

        if "misc_transaction" not in df_sku.columns:
            df_sku["misc_transaction"] = 0.0

        df_sku["misc_transaction"] = pd.to_numeric(
            df_sku["misc_transaction"],
            errors="coerce"
        ).fillna(0.0)

        # merge storage fee breakup columns
        for fee_df in [
            short_term_storage_fee_df,
            long_term_storage_fee_df,
            awd_storage_fee_df,
            platform_management_fees_df,
            placement_fee_df,
            customs_fee_df,
            shipment_fees_df,
            fba_disposal_df,
            other_adjustment_df,
        ]:
            if fee_df is not None and not fee_df.empty:
                df_sku = df_sku.merge(fee_df, on="sku", how="left")

        for col in [
            "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee",
            "platform_management_fees", "fba_disposal", "other_adjustment",
        ]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(
                df_sku[col], errors="coerce"
            ).fillna(0.0).abs()

        for col in ["placement_fee", "customs_fee"]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(
                df_sku[col], errors="coerce"
            ).fillna(0.0)

        if "shipment_fees" not in df_sku.columns:
            df_sku["shipment_fees"] = 0.0
        df_sku["shipment_fees"] = pd.to_numeric(
            df_sku["shipment_fees"], errors="coerce"
        ).fillna(0.0).abs()

        df_sku["storage_fee"] = (
            df_sku["short_term_storage_fee"]
            + df_sku["long_term_storage_fee"]
            + df_sku["awd_storage_fee"]
        )
        df_sku["shipping_charges"] = (
            df_sku["placement_fee"].abs()
            + df_sku["customs_fee"].abs()
            + df_sku["shipment_fees"].abs()
        )

        # finance derived
        if "product_sales" not in df_sku.columns:
            df_sku["product_sales"] = 0.0
        if "promotional_rebates" not in df_sku.columns:
            df_sku["promotional_rebates"] = 0.0

        def _col(df: pd.DataFrame, name: str) -> pd.Series:
            return pd.to_numeric(df[name], errors="coerce").fillna(0.0) if name in df.columns else pd.Series([0.0] * len(df), index=df.index)

        # ---------------- TAX AND CREDITS FIRST ----------------
        df_sku["credits"] = (
            _col(df_sku, "postage_credits")
            + _col(df_sku, "gift_wrap_credits")
        ).fillna(0.0)

        df_sku["tax"] = (
            _col(df_sku, "product_sales_tax")
            + _col(df_sku, "shipping_credits_tax")
            + _col(df_sku, "giftwrap_credits_tax")
            + _col(df_sku, "promotional_rebates_tax")
            + _col(df_sku, "marketplace_facilitator_tax")
        ).fillna(0.0)

        df_sku["tax_and_credits"] = (
            df_sku["credits"] + df_sku["tax"]
        ).round(2)

        # Gross Sales business rule: product_sales only.
        df_sku["gross_sales"] = _col(df_sku, "product_sales").round(2)

        # Net Sales business rule:
        # gross_sales - refund_sales - absolute promotional_rebates.
        for col in ["gross_sales", "refund_sales", "promotional_rebates"]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(df_sku[col], errors="coerce").fillna(0.0)

        df_sku["net_sales"] = (
            df_sku["gross_sales"]
            - df_sku["refund_sales"].abs()
            - df_sku["promotional_rebates"].abs()
        ).round(2)

        # ---------------- PROMOTIONAL REBATES % FIX ----------------
        if "promotional_rebates" not in df_sku.columns:
            df_sku["promotional_rebates"] = 0.0

        df_sku["promotional_rebates"] = pd.to_numeric(
            df_sku["promotional_rebates"],
            errors="coerce"
        ).fillna(0.0)

        df_sku["promotional_rebates_percentage"] = df_sku.apply(
            lambda r: (
                float(r.get("promotional_rebates", 0.0) or 0.0)
                / float(r.get("net_sales", 0.0) or 0.0)
                * 100.0
            ) if float(r.get("net_sales", 0.0) or 0.0) else 0.0,
            axis=1,
        )

        if "quantity" not in df_sku.columns:
            df_sku["quantity"] = 0.0

        df_sku["quantity"] = pd.to_numeric(
            df_sku["quantity"],
            errors="coerce"
        ).fillna(0.0)

        df_sku["asp"] = df_sku.apply(
            lambda r: (float(r["net_sales"]) / float(r["total_quantity"]))
            if float(r["total_quantity"]) else 0.0,
            axis=1,
        )
        # ---------------- CM1 PROFIT FIX ----------------
        # Marketplace Fees = Selling Fees + FBA Fees
        df_sku["marketplace_fees"] = (
            pd.to_numeric(df_sku["selling_fees"], errors="coerce").fillna(0.0).abs()
            + pd.to_numeric(df_sku["fba_fees"], errors="coerce").fillna(0.0).abs()
        )

        # Other Transactions
        if "other" not in df_sku.columns:
            df_sku["other"] = 0.0

        df_sku["other"] = pd.to_numeric(df_sku["other"], errors="coerce").fillna(0.0)

        # CM1 Profit = Net Sales - COGS - Marketplace Fees + Other Transactions
        df_sku["profit"] = (
            pd.to_numeric(df_sku["net_sales"], errors="coerce").fillna(0.0)
            - pd.to_numeric(df_sku["cogs"], errors="coerce").fillna(0.0)
            - df_sku["marketplace_fees"]
            + df_sku["tax_and_credits"].fillna(0.0)
        ).round(2)

        # -------- ADS merge --------
        ads_total_product_spend = 0.0
        ads_total_display_spend = 0.0
        ads_total_brand_spend = 0.0

        ads_total_sp_ads_sales = 0.0
        ads_total_sd_ads_sales = 0.0
        ads_total_sb_ads_sales = 0.0

        ads_agg = pd.DataFrame()

        try:
            sql = f'''
                SELECT
                    products,
                    ad_type,
                    impressions,
                    clicks,
                    spend,
                    sale_units,
                    sale_amount,
                    sp_ads_sales,
                    sd_ads_sales,
                    sb_ads_sales,
                    product_spend,
                    display_spend,
                    brand_spend
                FROM public."{ads_table_name}"
            '''
            ads_df = pd.read_sql_query(sql, PHORMULA_ENGINE)

            if "products" not in ads_df.columns:
                ads_df["products"] = ""
            ads_df["products"] = ads_df["products"].fillna("").astype(str).str.strip()

            total_product_names = {"grand total", "grand_total", "total"}
            gt_mask = ads_df["products"].str.lower().isin(total_product_names)

            for c in [
                "product_spend", "display_spend", "brand_spend",
                "sp_ads_sales", "sd_ads_sales", "sb_ads_sales",
            ]:
                if c not in ads_df.columns:
                    ads_df[c] = 0.0

            ads_total_rows = ads_df.loc[gt_mask].copy()
            ads_rows_for_totals = ads_df.loc[
                ads_df["products"].ne("") & ~gt_mask
            ].copy()
            if ads_rows_for_totals.empty and gt_mask.any():
                ads_rows_for_totals = ads_total_rows.copy()

            ads_total_product_spend = float(pd.to_numeric(ads_rows_for_totals["product_spend"], errors="coerce").fillna(0.0).sum())
            ads_total_display_spend = float(pd.to_numeric(ads_rows_for_totals["display_spend"], errors="coerce").fillna(0.0).sum())
            ads_total_brand_spend = float(pd.to_numeric(ads_rows_for_totals["brand_spend"], errors="coerce").fillna(0.0).sum())
            ads_total_sp_ads_sales = float(pd.to_numeric(ads_rows_for_totals["sp_ads_sales"], errors="coerce").fillna(0.0).sum())
            ads_total_sd_ads_sales = float(pd.to_numeric(ads_rows_for_totals["sd_ads_sales"], errors="coerce").fillna(0.0).sum())
            ads_total_sb_ads_sales = float(pd.to_numeric(ads_rows_for_totals["sb_ads_sales"], errors="coerce").fillna(0.0).sum())
            if ads_total_brand_spend == 0 and not ads_total_rows.empty:
                ads_total_brand_spend = float(pd.to_numeric(ads_total_rows["brand_spend"], errors="coerce").fillna(0.0).sum())
            if ads_total_sb_ads_sales == 0 and not ads_total_rows.empty:
                ads_total_sb_ads_sales = float(pd.to_numeric(ads_total_rows["sb_ads_sales"], errors="coerce").fillna(0.0).sum())

            ads_df = ads_df.loc[ads_df["products"].ne("") & ~gt_mask].copy()

            # safe ad_type
            if "ad_type" not in ads_df.columns:
                ads_df["ad_type"] = ""
            ads_df["ad_type"] = ads_df["ad_type"].fillna("").astype(str).str.strip()

            for col in ["impressions", "clicks", "spend", "sale_units", "sale_amount", "sp_ads_sales", "sd_ads_sales", "sb_ads_sales", "product_spend", "display_spend", "brand_spend"]:
                if col not in ads_df.columns:
                    ads_df[col] = 0.0
                ads_df[col] = pd.to_numeric(ads_df[col], errors="coerce").fillna(0.0)

            ads_num = ads_df.groupby("products", as_index=False)[
                ["impressions", "clicks", "spend", "sale_units", "sale_amount","sp_ads_sales" ,"sd_ads_sales", "sb_ads_sales", "product_spend", "display_spend", "brand_spend"]
            ].sum()

            ads_type = (
                ads_df[ads_df["ad_type"] != ""]
                .groupby("products")["ad_type"]
                .apply(lambda s: ", ".join(sorted(set([str(x).strip() for x in s if str(x).strip()]))))
                .reset_index()
            )

            ads_agg = ads_num.merge(ads_type, on="products", how="left")
            if "ad_type" not in ads_agg.columns:
                ads_agg["ad_type"] = ""
            ads_agg["ad_type"] = ads_agg["ad_type"].fillna("")

            ads_agg.rename(
                columns={
                    "impressions": "ads_impressions",
                    "clicks": "ads_clicks",
                    "sale_units": "ads_sale_units",
                    "sale_amount": "ads_sale_amount",
                    "sp_ads_sales": "sp_ads_sales",
                    "sd_ads_sales": "sd_ads_sales",
                    "sb_ads_sales": "sb_ads_sales",
                },
                inplace=True,
            )
            if "spend" in ads_agg.columns:
                ads_agg.rename(columns={"spend": "ads_spend_raw"}, inplace=True)

        except Exception as e:
            ads_agg = pd.DataFrame()

        if not ads_agg.empty:
            df_sku = (
                df_sku.merge(ads_agg, how="left", left_on="sku", right_on="products")
                .drop(columns=["products"], errors="ignore")
            )

        # ensure ad_type exists
        if "ad_type" not in df_sku.columns:
            df_sku["ad_type"] = ""
        else:
            df_sku["ad_type"] = df_sku["ad_type"].fillna("").astype(str)

        # ensure spend cols exist
        for col in ["product_spend", "display_spend", "brand_spend"]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(df_sku[col], errors="coerce").fillna(0.0)

        # ✅ ads_spend = product + display
        df_sku["ads_spend"] = (df_sku["product_spend"] + df_sku["display_spend"]).fillna(0.0)
        # ✅ ACOS column
        df_sku["acos"] = df_sku.apply(
            lambda r: (float(r["ads_spend"]) / float(r["net_sales"]) * 100.0)
            if float(r["net_sales"]) else 0.0,
            axis=1,
        )

        # ensure ads metrics exist
        for col in ["ads_impressions", "ads_clicks", "ads_sale_units", "ads_sale_amount","sp_ads_sales","sd_ads_sales","sb_ads_sales",]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(df_sku[col], errors="coerce").fillna(0.0)

        df_sku["ads_sale_amount"] = (
            df_sku["sp_ads_sales"]
            + df_sku["sd_ads_sales"]
            + df_sku["sb_ads_sales"]
        )

        df_sku["platform_fee_inventory_storage"] = 0.0
        df_sku["platformfeenew"] = 0.0
        df_sku["dealsvouchar_ads"] = 0.0

        for col in [
            "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee",
            "platform_management_fees", "fba_disposal", "other_adjustment",
        ]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(df_sku[col], errors="coerce").fillna(0.0).abs()

        for col in ["placement_fee", "customs_fee"]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(df_sku[col], errors="coerce").fillna(0.0)

        if "shipment_fees" not in df_sku.columns:
            df_sku["shipment_fees"] = 0.0
        df_sku["shipment_fees"] = pd.to_numeric(df_sku["shipment_fees"], errors="coerce").fillna(0.0).abs()

        df_sku["storage_fee"] = df_sku["short_term_storage_fee"] + df_sku["long_term_storage_fee"] + df_sku["awd_storage_fee"]
        df_sku["shipping_charges"] = (
            df_sku["placement_fee"].abs()
            + df_sku["customs_fee"].abs()
            + df_sku["shipment_fees"].abs()
        )

        # platform_fee per SKU row
        df_sku["platform_fee"] = (
            pd.to_numeric(df_sku["platform_fee_inventory_storage"], errors="coerce").fillna(0.0).abs()
            + pd.to_numeric(df_sku["platformfeenew"], errors="coerce").fillna(0.0).abs()
            - pd.to_numeric(df_sku["lost_total"], errors="coerce").fillna(0.0).abs()
            - pd.to_numeric(df_sku["misc_transaction"], errors="coerce").fillna(0.0).abs()
        )

        # profit and cm2
        if "profit" not in df_sku.columns:
            df_sku["profit"] = 0.0
        df_sku["profit"] = pd.to_numeric(df_sku["profit"], errors="coerce").fillna(0.0)

        df_sku["cm2_profit"] = (df_sku["profit"] - df_sku["ads_spend"]).fillna(0.0)

        df_sku["cm1_profit_per_unit"] = df_sku.apply(
            lambda r: (float(r["profit"]) / float(r["total_quantity"])) if float(r["total_quantity"]) else 0.0,
            axis=1,
        )
        df_sku["cm1_profit_per"] = df_sku.apply(
            lambda r: (float(r["profit"]) / float(r["net_sales"]) * 100.0) if float(r["net_sales"]) else 0.0,
            axis=1,
        )
        df_sku["cm2_profit_per_unit"] = df_sku.apply(
            lambda r: (float(r["cm2_profit"]) / float(r["total_quantity"])) if float(r["total_quantity"]) else 0.0,
            axis=1,
        )
        df_sku["cm2_profit_per"] = df_sku.apply(
            lambda r: (float(r["cm2_profit"]) / float(r["net_sales"]) * 100.0) if float(r["net_sales"]) else 0.0,
            axis=1,
        )

        for col in ["cm2_profit", "cm1_profit_per_unit", "cm1_profit_per", "cm2_profit_per_unit", "cm2_profit_per"]:
            if col not in df_sku.columns:
                df_sku[col] = 0.0
            df_sku[col] = pd.to_numeric(df_sku[col], errors="coerce").fillna(0.0)

        # product_name mapping
        df_sku["product_name"] = ""
        sku_data_table = _build_sku_data_table_name(user_id)
        sku_col = _country_to_sku_col(ui_country)

        try:
            map_sql = f'SELECT product_name, "{sku_col}" AS sku_key FROM public."{sku_data_table}"'
            map_df = pd.read_sql_query(map_sql, PHORMULA_ENGINE)

            if not map_df.empty:
                map_df["sku_key"] = map_df["sku_key"].fillna("").astype(str).str.strip()
                map_df["product_name"] = map_df["product_name"].fillna("").astype(str).str.strip()
                map_df = (
                    map_df[map_df["sku_key"] != ""]
                    .sort_values(by=["sku_key"])
                    .drop_duplicates(subset=["sku_key"], keep="first")
                )

                df_sku = df_sku.merge(map_df, how="left", left_on="sku", right_on="sku_key").drop(columns=["sku_key"], errors="ignore")

                if "product_name_y" in df_sku.columns and "product_name_x" in df_sku.columns:
                    df_sku["product_name"] = df_sku["product_name_y"].fillna(df_sku["product_name_x"]).fillna("")
                    df_sku.drop(columns=["product_name_x", "product_name_y"], inplace=True, errors="ignore")
                elif "product_name_y" in df_sku.columns:
                    df_sku.rename(columns={"product_name_y": "product_name"}, inplace=True)

                if "product_name" not in df_sku.columns:
                    df_sku["product_name"] = ""
                df_sku["product_name"] = df_sku["product_name"].fillna("").astype(str)

        except Exception as e:
            if "product_name" not in df_sku.columns:
                df_sku["product_name"] = ""
            df_sku["product_name"] = df_sku["product_name"].fillna("").astype(str)

        # meta
        df_sku["user_id"] = int(user_id)
        df_sku["country"] = ui_country
        df_sku["month"] = _safe_ident(month_name)
        df_sku["year"] = int(now_utc.year)
        df_sku["generated_at_utc"] = now_utc.isoformat()

        # -------- GRAND TOTAL row --------
        total_row = {"sku": "GRAND_TOTAL", "product_name": "Grand Total"}

        for c in sum_cols:
            total_row[c] = float(df_sku[c].sum()) if c in df_sku.columns else 0.0

        total_row["lost_total"] = (
            float(pd.to_numeric(df_sku["lost_total"], errors="coerce").fillna(0.0).abs().sum())
            if "lost_total" in df_sku.columns else 0.0
        )
        total_row["misc_transaction"] = round(float(misc_transaction_total or 0.0), 2)
        total_row["other_adjustment"] = round(float(other_adjustment_total or 0.0), 2)

        total_row["gross_sales"] = round(
            float(pd.to_numeric(df_sku["gross_sales"], errors="coerce").fillna(0.0).sum())
            if "gross_sales" in df_sku.columns else 0.0,
            2
        )

        total_row["refund_sales"] = round(
            float(pd.to_numeric(df_sku["refund_sales"], errors="coerce").fillna(0.0).sum())
            if "refund_sales" in df_sku.columns else 0.0,
            2
        )

        total_row["tax_and_credits"] = round(
            float(pd.to_numeric(df_sku["tax_and_credits"], errors="coerce").fillna(0.0).sum())
            if "tax_and_credits" in df_sku.columns else 0.0,
            2
        )

        # The grand total must exactly equal the sum of displayed SKU net_sales.
        total_row["net_sales"] = round(
            float(pd.to_numeric(df_sku["net_sales"], errors="coerce").fillna(0.0).sum())
            if "net_sales" in df_sku.columns else 0.0,
            2,
        )
        total_row["promotional_rebates_percentage"] = round(
            (
                float(total_row.get("promotional_rebates", 0.0) or 0.0)
                / float(total_row.get("net_sales", 0.0) or 0.0)
                * 100.0
            ) if float(total_row.get("net_sales", 0.0) or 0.0) else 0.0,
            2
        )

        total_quantity = float(df_sku["quantity"].sum()) if "quantity" in df_sku.columns else 0.0
        total_return_quantity = float(df_sku["return_quantity"].sum()) if "return_quantity" in df_sku.columns else 0.0
        total_total_quantity = float(df_sku["total_quantity"].sum()) if "total_quantity" in df_sku.columns else 0.0

        total_row["quantity"] = total_quantity
        total_row["return_quantity"] = total_return_quantity
        total_row["total_quantity"] = total_total_quantity

        # Use total_quantity after returns for ASP and per-unit calculations
        total_qty = total_total_quantity

        total_row["asp"] = (
            total_row["net_sales"] / total_qty
            if total_qty
            else 0.0
        )
        # Grand Total Marketplace Fees
        total_row["marketplace_fees"] = round(
            float(pd.to_numeric(df_sku["marketplace_fees"], errors="coerce").fillna(0.0).sum())
            if "marketplace_fees" in df_sku.columns else 0.0,
            2,
        )

        # Grand Total Tax and Credits / Other Transactions
        total_row["credits"] = round(
            float(pd.to_numeric(df_sku["credits"], errors="coerce").fillna(0.0).sum())
            if "credits" in df_sku.columns else 0.0,
            2,
        )

        signed_tax_total = (
            float(pd.to_numeric(df_sku["tax"], errors="coerce").fillna(0.0).sum())
            if "tax" in df_sku.columns else 0.0
        )
        total_row["tax"] = round(
            float(pd.to_numeric(df_sku["tax"], errors="coerce").fillna(0.0).abs().sum())
            if "tax" in df_sku.columns else 0.0,
            2,
        )

        total_row["tax_and_credits"] = round(
            float(pd.to_numeric(df_sku["tax_and_credits"], errors="coerce").fillna(0.0).sum())
            if "tax_and_credits" in df_sku.columns
            else float(total_row["credits"]) + signed_tax_total,
            2,
        )

        # Keep TOTAL net_sales aligned with SKU rows:
        # gross_sales - refund_sales - absolute promotional_rebates.
        total_row["net_sales"] = round(
            float(total_row.get("gross_sales", 0.0) or 0.0)
            - float(total_row.get("refund_sales", 0.0) or 0.0)
            - abs(float(total_row.get("promotional_rebates", 0.0) or 0.0)),
            2
        )

        # If frontend displays "Other Transactions" from `other`,
        # keep it same as tax_and_credits.
        total_row["other"] = abs(float(total_row.get("tax_and_credits", 0.0) or 0.0))

        # Grand Total CM1 Profit must match the displayed SKU profit rows.
        # Recomputing from aggregate components can drift when report-level
        # adjustments are not SKU-attributed.
        total_row["profit"] = round(
            float(pd.to_numeric(df_sku["profit"], errors="coerce").fillna(0.0).sum())
            if "profit" in df_sku.columns else 0.0,
            2,
        )

        total_row["ads_impressions"] = float(df_sku["ads_impressions"].sum()) if "ads_impressions" in df_sku.columns else 0.0
        total_row["ads_clicks"] = float(df_sku["ads_clicks"].sum()) if "ads_clicks" in df_sku.columns else 0.0
        total_row["ads_sale_units"] = float(df_sku["ads_sale_units"].sum()) if "ads_sale_units" in df_sku.columns else 0.0
        total_row["sp_ads_sales"] = round(float(ads_total_sp_ads_sales or 0.0), 2)
        total_row["sd_ads_sales"] = round(float(ads_total_sd_ads_sales or 0.0), 2)
        total_row["sb_ads_sales"] = round(float(ads_total_sb_ads_sales or 0.0), 2)

        total_row["ads_sale_amount"] = round(
            total_row["sp_ads_sales"]
            + total_row["sd_ads_sales"]
            + total_row["sb_ads_sales"],
            2
        )

        total_row["product_spend"] = round(
            float(pd.to_numeric(df_sku["product_spend"], errors="coerce").fillna(0.0).sum())
            if "product_spend" in df_sku.columns else 0.0,
            2,
        )
        total_row["display_spend"] = round(
            float(pd.to_numeric(df_sku["display_spend"], errors="coerce").fillna(0.0).sum())
            if "display_spend" in df_sku.columns else 0.0,
            2,
        )
        total_row["brand_spend"] = round(float(ads_total_brand_spend or 0.0), 2)
        total_row["ads_spend"] = round(total_row["product_spend"] + total_row["display_spend"], 2)
        unsku_product_display_spend = max(
            float(ads_total_product_spend or 0.0)
            - float(total_row["product_spend"] or 0.0),
            0.0,
        ) + max(
            float(ads_total_display_spend or 0.0)
            - float(total_row["display_spend"] or 0.0),
            0.0,
        )
        # ✅ ACOS for total
        g_spend = float(total_row["ads_spend"])
        g_net_sales = float(total_row["net_sales"])

        total_row["acos"] = (g_spend / g_net_sales * 100.0) if g_net_sales else 0.0

        # store totals
        total_row["platform_fee_inventory_storage"] = round(float(platform_fee_inventory_storage_total or 0.0), 2)
        total_row["short_term_storage_fee"] = round(float(short_term_storage_fee_total or 0.0), 2)
        total_row["long_term_storage_fee"] = round(float(long_term_storage_fee_total or 0.0), 2)
        total_row["awd_storage_fee"] = round(float(awd_storage_fee_total or 0.0), 2)
        total_row["storage_fee"] = round(float(storage_fee_total or 0.0), 2)
        total_row["platform_management_fees"] = round(float(platform_management_fees_total or 0.0), 2)
        total_row["placement_fee"] = round(float(placement_fee_total or 0.0), 2)
        total_row["customs_fee"] = round(float(customs_fee_total or 0.0), 2)
        total_row["shipping_charges"] = round(float(shipping_charges_total or 0.0), 2)
        total_row["fba_disposal"] = round(float(fba_disposal_total or 0.0), 2)
        total_row["other_adjustment"] = round(float(other_adjustment_total or 0.0), 2)
        total_row["shipment_fees"] = round(float(shipment_fees or 0.0), 2)
        total_row["platformfeenew"] = round(float(platformfeenew_total or 0.0), 2)
        total_row["dealsvouchar_ads"] = round(
            float(dealsvouchar_ads_total or 0.0) + unsku_product_display_spend,
            2,
        )
        if ui_country in {"us", "uk", "gb"}:
            # Include any reported advertising expense not covered by
            # Product/Display, Brand and the existing deals/voucher costs.
            # Recompute from this request's totals so refreshes do not compound.
            accounted_ads = (
                abs(float(total_row["ads_spend"] or 0.0))
                + abs(float(total_row["brand_spend"] or 0.0))
                + abs(float(total_row["dealsvouchar_ads"] or 0.0))
            )
            remaining_ads = max(abs(advertising_fee_total) - accounted_ads, 0.0)
            total_row["dealsvouchar_ads"] = round(
                abs(float(total_row["dealsvouchar_ads"] or 0.0)) + remaining_ads,
                2,
            )

        # Other Transactions:
        # Misc Transactions (+) + Reimbursement for lost Inventory (+)
        # - Inventory Storage Fees (-) - Other Platform Fees (-)
        other_transactions_value = (
            abs(float(total_row.get("misc_transaction", 0.0) or 0.0))
            + abs(float(total_row.get("lost_total", 0.0) or 0.0))
            - abs(float(total_row.get("platform_fee_inventory_storage", 0.0) or 0.0))
            - abs(float(total_row.get("platformfeenew", 0.0) or 0.0))
        )

        # Keep platform_fee negative for UI display.
        total_row["platform_fee"] = round(-other_transactions_value, 2)

        total_row["ad_type"] = "All"

        g_clicks = float(total_row["ads_clicks"])
        g_spend = float(total_row["ads_spend"])
        g_units = float(total_row["ads_sale_units"])
        g_sales = float(total_row["ads_sale_amount"])

        total_row["ads_conversion_rate"] = (g_units / g_clicks * 100.0) if g_clicks else 0.0
        total_row["ads_roas"] = (g_sales / g_spend) if g_spend else 0.0
        total_row["ads_acos"] = (g_spend / g_sales * 100.0) if g_sales else 0.0

        g_profit = float(total_row.get("profit", 0.0))
        g_net_sales = float(total_row.get("net_sales", 0.0))

        total_row["cm2_profit"] = g_profit - g_spend
        total_row["cm1_profit_per_unit"] = (g_profit / total_qty) if total_qty else 0.0
        total_row["cm1_profit_per"] = (g_profit / g_net_sales * 100.0) if g_net_sales else 0.0
        total_row["profit_percentage"] = total_row["cm1_profit_per"]
        total_row["cm2_profit_per_unit"] = (total_row["cm2_profit"] / total_qty) if total_qty else 0.0
        total_row["cm2_profit_per"] = (total_row["cm2_profit"] / g_net_sales * 100.0) if g_net_sales else 0.0

        # total_row["credits"] = float(df_sku["credits"].sum()) if "credits" in df_sku.columns else 0.0
        # total_row["tax"] = float(df_sku["tax"].sum()) if "tax" in df_sku.columns else 0.0
        # total_row["tax_and_credits"] = round(float(total_row["credits"]) - abs(float(total_row["tax"])), 2)
        # ================= DASHBOARD SUMMARY VALUES =================

        cost_ads_total = (
            abs(float(total_row.get("brand_spend", 0.0) or 0.0))
            + abs(float(total_row.get("dealsvouchar_ads", 0.0) or 0.0))
        )

        product_ads_total = (
            abs(float(total_row.get("product_spend", 0.0) or 0.0))
            + abs(float(total_row.get("display_spend", 0.0) or 0.0))
        )

        # Productwise CM2 Profit
        # CM2 Profit = CM1 Profit - Ads Spend
        cm2_profit_productwise = (
            float(total_row.get("profit", 0.0) or 0.0)
            - float(total_row.get("ads_spend", 0.0) or 0.0)
        )

        total_row["cm2_profit"] = round(cm2_profit_productwise, 2)

        # Productwise CM2 Profit
        # CM2 Profit = CM1 Profit - Ads Spend
        cm2_profit_productwise = (
            float(total_row.get("profit", 0.0) or 0.0)
            - float(total_row.get("ads_spend", 0.0) or 0.0)
        )

        total_row["cm2_profit"] = round(cm2_profit_productwise, 2)

        # Other Transactions:
        # Misc Transactions (+) + Reimbursement for lost Inventory (+)
        # - Inventory Storage Fees (-) - Other Platform Fees (-)
        other_transactions_total = (
            abs(float(total_row.get("misc_transaction", 0.0) or 0.0))
            + abs(float(total_row.get("lost_total", 0.0) or 0.0))
            - abs(float(total_row.get("platform_fee_inventory_storage", 0.0) or 0.0))
            - abs(float(total_row.get("platformfeenew", 0.0) or 0.0))
        )

        # keep UI platform_fee negative, same as global
        total_row["platform_fee"] = round(-other_transactions_total, 2)

        inventory_reimbursement_total = (
            abs(float(total_row.get("lost_total", 0.0) or 0.0))
            - abs(float(total_row.get("fba_disposal", 0.0) or 0.0))
        )
        other_fees_total = (
            abs(float(total_row.get("platform_management_fees", 0.0) or 0.0))
            - abs(float(total_row.get("other_adjustment", 0.0) or 0.0))
        )

        # Total CM2 follows the lower P&L section:
        # productwise CM2 - cost ads - shipping - storage
        # + inventory reimbursement - other fees.
        total_cm2_profit = (
            cm2_profit_productwise
            - cost_ads_total
            - abs(float(total_row.get("shipping_charges", 0.0) or 0.0))
            - abs(float(total_row.get("storage_fee", 0.0) or 0.0))
            + inventory_reimbursement_total
            - other_fees_total
        )

        total_cm2_margins = (
            total_cm2_profit / float(total_row.get("net_sales", 0.0) or 0.0) * 100.0
        ) if float(total_row.get("net_sales", 0.0) or 0.0) else 0.0

        tacos = (
            (product_ads_total + cost_ads_total) / float(total_row.get("net_sales", 0.0) or 0.0) * 100.0
        ) if float(total_row.get("net_sales", 0.0) or 0.0) else 0.0

        reimbursement_vs_cm2_margins = (
            float(current_net_reimbursement or 0.0) / total_cm2_profit * 100.0
        ) if total_cm2_profit else 0.0

        reimbursement_vs_sales = (
            float(current_net_reimbursement or 0.0) / float(total_row.get("net_sales", 0.0) or 0.0) * 100.0
        ) if float(total_row.get("net_sales", 0.0) or 0.0) else 0.0

        total_row["total_ads"] = round(product_ads_total + cost_ads_total, 2)
        total_row["debt_payment"] = round(float(debt_payment_total or 0.0), 2)
        total_row["disbursement"] = round(float(disbursement_total or 0.0), 2)
        total_row["total_cm2_profit"] = round(total_cm2_profit, 2)
        total_row["total_cm2_margins"] = round(total_cm2_margins, 2)
        total_row["tacos_total_advertising_cost_of_sale"] = round(tacos, 2)
        total_row["reimbursement_vs_cm2_margins"] = round(reimbursement_vs_cm2_margins, 2)
        total_row["reimbursement_vs_sales"] = round(reimbursement_vs_sales, 2)

        total_row["user_id"] = int(user_id)
        total_row["country"] = ui_country
        total_row["month"] = _safe_ident(month_name)
        total_row["year"] = int(now_utc.year)
        total_row["generated_at_utc"] = now_utc.isoformat()

        # ✅ Put all derived_totals values into SKU-wise table Grand Total row
        DERIVED_TOTAL_COLUMNS = [
            "amazon_fees",
            "platform_fee",
            "advertising_fees",
            "shipment_fees",
            "net_sales",
            "gross_sales",
            "other_adjustment",
            "refund_sales",
            "promotional_rebates",
            "promotional_rebates_percentage",
            "asp",
            "profit",
            "cm2_profit",
            "profit_percentage",
            "current_net_reimbursement",
            "debt_payment",
            "disbursement",
            # new columns
            "total_ads",
            "total_cm2_profit",
            "total_cm2_margins",
            "tacos_total_advertising_cost_of_sale",
            "reimbursement_vs_cm2_margins",
            "reimbursement_vs_sales",
        ]

        for col in DERIVED_TOTAL_COLUMNS:
            if col not in df_sku.columns:
                df_sku[col] = 0.0

        for col, val in derived_totals.items():
            if col not in [
                "asp",          # do not overwrite total row ASP
                "platform_fee",
                "profit",
                "cm2_profit",
                "profit_percentage",
                "total_ads",
                "total_cm2_profit",
                "total_cm2_margins",
                "tacos_total_advertising_cost_of_sale",
                "reimbursement_vs_cm2_margins",
                "reimbursement_vs_sales",
            ]:
                total_row[col] = val

        df_sku = pd.concat([df_sku, pd.DataFrame([total_row])], ignore_index=True)
        df_sku = filter_seller_product_rows(df_sku)

        # Remove helper column from final DB table
        df_sku.drop(columns=["sales_quantity"], inplace=True, errors="ignore")

        # Optional: make grand total row same as your old table
        df_sku.loc[df_sku["sku"].astype(str).str.upper() == "GRAND_TOTAL", "sku"] = "TOTAL"
        df_sku.loc[df_sku["product_name"].astype(str).str.lower() == "grand total", "product_name"] = "TOTAL"

        # ------------------------------------------------------------
        # FINAL COLUMN ORDER FIX
        # Keep quantity, return_quantity, total_quantity together
        # ------------------------------------------------------------
        preferred_first_cols = [
            "sku",
            "product_name",
            "quantity",
            "return_quantity",
            "total_quantity",
            "asp",
            "net_sales",
            "product_sales",
            "product_sales_tax",
            "postage_credits",
            "gift_wrap_credits",
            "shipping_credits_tax",
            "giftwrap_credits_tax",
            "promotional_rebates",
            "promotional_rebates_percentage",
            "promotional_rebates_tax",
            "marketplace_facilitator_tax",
            "cogs",
            "selling_fees",
            "fba_fees",
            "marketplace_fees",
            "credits",
            "tax",
            "tax_and_credits",
            "other",
            "gross_sales",
            "refund_sales",
            "other_adjustment",
            "profit",
            "ads_spend",
            "acos",
            "cm2_profit",
        ]

        existing_first_cols = [c for c in preferred_first_cols if c in df_sku.columns]
        remaining_cols = [c for c in df_sku.columns if c not in existing_first_cols]

        df_sku = df_sku[existing_first_cols + remaining_cols]

        with_amazon_fee_percentage(df_sku)
        sku_numeric_columns = df_sku.select_dtypes(include=["number"]).columns
        df_sku[sku_numeric_columns] = df_sku[sku_numeric_columns].round(2)
        skuwise_items = df_sku.to_dict(orient="records")

        if placement_only:
            sku_summary_rows = int(len(df_sku))
        else:
            # store SKU-wise table
            try:
                df_sku.to_sql(
                    skuwise_table_name,
                    PHORMULA_ENGINE,
                    schema="public",
                    if_exists="replace",
                    index=False,
                    method="multi",
                    chunksize=1000,
                )
                sku_summary_saved = True
                sku_summary_rows = int(len(df_sku))
            except Exception:
                sku_summary_saved = False

    # ---------------- Excel response ----------------
    # ------------------------------------------------------------
    # CREATE EMPTY SKU-WISE TABLE EVEN WHEN NO MTD DATA FOUND
    # ------------------------------------------------------------
    if df_all.empty:
        empty_columns = [
            "sku",
            "product_name",
            "quantity",
            "return_quantity",
            "total_quantity",
            "asp",
            "net_sales",
            "product_sales",
            "product_sales_tax",
            "postage_credits",
            "gift_wrap_credits",
            "shipping_credits_tax",
            "giftwrap_credits_tax",
            "promotional_rebates",
            "promotional_rebates_percentage",
            "promotional_rebates_tax",
            "marketplace_facilitator_tax",
            "cogs",
            "selling_fees",
            "fba_fees",
            "marketplace_fees",
            "credits",
            "tax",
            "tax_and_credits",
            "other",
            "gross_sales",
            "refund_sales",
            "profit",
            "ads_spend",
            "acos",
            "cm2_profit",
            "amazon_fees",
            "platform_fee",
            "short_term_storage_fee",
            "long_term_storage_fee",
            "awd_storage_fee",
            "storage_fee",
            "platform_management_fees",
            "placement_fee",
            "customs_fee",
            "shipping_charges",
            "fba_disposal",
            "advertising_fees",
            "shipment_fees",
            "profit_percentage",
            "current_net_reimbursement",
            "debt_payment",
            "disbursement",
            "total_ads",
            "total_cm2_profit",
            "total_cm2_margins",
            "tacos_total_advertising_cost_of_sale",
            "reimbursement_vs_cm2_margins",
            "reimbursement_vs_sales",
            "user_id",
            "country",
            "month",
            "year",
            "generated_at_utc",
        ]

        empty_df = pd.DataFrame(columns=empty_columns)

        # Optional TOTAL row so frontend has one row to read
        total_row = {
            "sku": "TOTAL",
            "product_name": "TOTAL",
            "quantity": 0.0,
            "return_quantity": 0.0,
            "total_quantity": 0.0,
            "asp": 0.0,
            "net_sales": 0.0,
            "product_sales": 0.0,
            "product_sales_tax": 0.0,
            "postage_credits": 0.0,
            "gift_wrap_credits": 0.0,
            "shipping_credits_tax": 0.0,
            "giftwrap_credits_tax": 0.0,
            "promotional_rebates": 0.0,
            "promotional_rebates_percentage": 0.0,
            "promotional_rebates_tax": 0.0,
            "marketplace_facilitator_tax": 0.0,
            "cogs": 0.0,
            "selling_fees": 0.0,
            "fba_fees": 0.0,
            "marketplace_fees": 0.0,
            "credits": 0.0,
            "tax": 0.0,
            "tax_and_credits": 0.0,
            "other": 0.0,
            "gross_sales": 0.0,
            "refund_sales": 0.0,
            "profit": 0.0,
            "ads_spend": 0.0,
            "acos": 0.0,
            "cm2_profit": 0.0,
            "amazon_fees": 0.0,
            "platform_fee": 0.0,
            "advertising_fees": 0.0,
            "shipment_fees": 0.0,
            "profit_percentage": 0.0,
            "current_net_reimbursement": 0.0,
            "debt_payment": 0.0,
            "disbursement": 0.0,
            "total_ads": 0.0,
            "total_cm2_profit": 0.0,
            "total_cm2_margins": 0.0,
            "tacos_total_advertising_cost_of_sale": 0.0,
            "reimbursement_vs_cm2_margins": 0.0,
            "reimbursement_vs_sales": 0.0,
            "user_id": int(user_id),
            "country": ui_country,
            "month": _safe_ident(month_name),
            "year": int(now_utc.year),
            "generated_at_utc": now_utc.isoformat(),
        }

        empty_df = with_amazon_fee_percentage(pd.DataFrame([total_row], columns=empty_columns))

        skuwise_items = empty_df.to_dict(orient="records")
        if placement_only:
            sku_summary_rows = int(len(empty_df))
        else:
            try:
                empty_df.to_sql(
                    skuwise_table_name,
                    PHORMULA_ENGINE,
                    schema="public",
                    if_exists="replace",
                    index=False,
                    method="multi",
                    chunksize=1000,
                )

                sku_summary_saved = True
                sku_summary_rows = int(len(empty_df))

            except Exception as e:
                sku_summary_saved = False
                sku_summary_rows = 0
                skuwise_items = []

    if ui_country in {"uk", "us"}:
        aligned = _align_dashboard_quantities({
            "totals": totals,
            "derived_totals": derived_totals,
            "skuwise_items": skuwise_items,
            "previous_period": previous_period,
        })
        totals = aligned["totals"]
        derived_totals = aligned["derived_totals"]
        net_qty_total = float(totals.get("total_quantity", net_qty_total))

    if response_format == "excel":
        df = pd.DataFrame(all_rows) if all_rows else pd.DataFrame()
        df = df.reindex(
            columns=MTD_COLUMNS + [
                "cogs",
                "profit",
                "gross_sales",
                "refund_sales",
                "tax_and_credits",
                "misc_transaction",
            ],
        )
        text_columns = {
            "date_time", "transaction_release_date", "settlement_id", "type",
            "order_id", "sku", "description", "marketplace", "fulfilment",
            "order_city", "order_state", "order_postal",
            "tax_collection_model", "account_type", "bucket",
        }
        for column in text_columns.intersection(df.columns):
            df[column] = df[column].fillna("").astype(str)
        for column in set(df.columns) - text_columns:
            df[column] = pd.to_numeric(df[column], errors="coerce").fillna(0.0)

        output = io.BytesIO()
        with pd.ExcelWriter(output, engine="xlsxwriter") as writer:
            df.to_excel(writer, index=False, sheet_name="Transactions")
            pd.DataFrame([totals]).to_excel(writer, index=False, sheet_name="Totals")
            pd.DataFrame([derived_totals]).to_excel(writer, index=False, sheet_name="DerivedTotals")
            pd.DataFrame([previous_period]).to_excel(writer, index=False, sheet_name="PrevPeriodMeta")
            if db_result:
                pd.DataFrame([db_result]).to_excel(writer, index=False, sheet_name="DBMeta")
            if skuwise_items:
                pd.DataFrame(skuwise_items).to_excel(writer, index=False, sheet_name="SKUWiseMonthly")

        output.seek(0)
        filename = f"finances_transactions_MTD_{now_utc.year}_{now_utc.month:02d}.xlsx"
        return send_file(
            output,
            as_attachment=True,
            download_name=filename,
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )

    # ---------------- JSON response ----------------
    apply_pnl_column_placements_to_payload(
        {"skuwise_items": skuwise_items, "totals": totals, "derived_totals": derived_totals},
        {"skuwise_items": ("totals", "derived_totals")},
        promotions_placement,
        amazon_fees_placement,
    )

    payload_out = {
        "success": True,
        "posted_after": posted_after,
        "posted_before": posted_before,
        "count": len(all_rows),
        "stored": bool(store_in_db),
        "db_result": db_result,
        "cogs_meta": {
            "country": ui_country,
            "month": month_name,
            "year": now_utc.year,
            "pair": f"{user_currency}->{selected_currency}",
            "conversion_rate": conversion_rate_fx,
        },
        "totals": totals,
        "derived_totals": derived_totals,
        "previous_period": previous_period,
        "previous_months_skuwise": previous_months_skuwise,
        "dashboard_card_metrics": _build_dashboard_card_metrics(
            {
                **totals,
                **derived_totals,
                "total_quantity": net_qty_total,
            },
            previous_period.get("totals") or {},
        ),
        "skuwise_table": {
            "name": skuwise_table_name,
            "saved": sku_summary_saved,
            "rows": sku_summary_rows,
        },
        "skuwise_items": skuwise_items,
        "transactions": all_rows,
    }

    try:
        from app.routes.live_data_bi_routes import _build_unit_economics_comparisons
        from app.utils.live_bi_utils import fetch_adsdaily_sku_mtd_ads

        previous_start = datetime.fromisoformat(
            str(previous_period.get("prev_start") or "").split("T", 1)[0]
        ).date()
        previous_end = datetime.fromisoformat(
            str(previous_period.get("prev_end") or "").split("T", 1)[0]
        ).date()
        current_start = datetime.fromisoformat(
            str(posted_after).replace("Z", "+00:00")
        ).date()
        current_end = datetime.fromisoformat(
            str(posted_before).replace("Z", "+00:00")
        ).date()
        current_ads_by_sku, _ = fetch_adsdaily_sku_mtd_ads(
            user_id, ui_country, current_start, current_end
        )
        previous_ads_by_sku, _ = fetch_adsdaily_sku_mtd_ads(
            user_id, ui_country, previous_start, previous_end
        )
        payload_out["currency"] = selected_currency
        payload_out["unit_economics_comparisons"] = _build_unit_economics_comparisons(
            skuwise_items,
            previous_period.get("sku_metrics") or [],
            country=ui_country,
            currency=selected_currency,
            label_a="Current MTD",
            label_b="Previous MTD",
            current_ads_by_sku=current_ads_by_sku,
            previous_ads_by_sku=previous_ads_by_sku,
            user_id=user_id,
            current_period_end=current_end,
            previous_period_end=previous_end,
            promotions_placement=promotions_placement,
        )
        selected_sku = request.args.get("unit_economics_sku")
        if selected_sku:
            payload_out["unit_economics_comparison"] = payload_out[
                "unit_economics_comparisons"
            ].get(selected_sku.strip().lower())
    except Exception:
        current_app.logger.exception("MTD Unit Economics cache build failed")
        payload_out["unit_economics_comparisons"] = {}
        payload_out["unit_economics_comparison"] = None

    def get_total_from_month_entry(entry):
        if not entry or not entry.get("items"):
            return {}
        for row in entry["items"]:
            sku = str(row.get("sku") or "").strip().upper()
            product_name = str(row.get("product_name") or "").strip().upper()
            if sku in ("TOTAL", "GRAND_TOTAL") or product_name in ("TOTAL", "GRAND TOTAL"):
                return row
        return {}

    # Find October (10) and September (9) from the previous_months_skuwise array
    oct_entry = next((m for m in previous_months_skuwise if m.get("month") == 10), None)
    sep_entry = next((m for m in previous_months_skuwise if m.get("month") == 9), None)

    oct_totals = get_total_from_month_entry(oct_entry)
    sep_totals = get_total_from_month_entry(sep_entry)

    # 1. Build card_metrics for October vs September (as requested)
    october_card_metrics = _build_card_metrics_response(oct_totals, sep_totals)
    # Historic P&L uses the stored `acos` percentage for the prior month. The
    # raw total_ads field can differ from that displayed TACoS (14.38 vs 15.68
    # in this response), which incorrectly inflated the recap delta to 18.53%.
    # Use the same displayed percentages for the comparison, rounded to the
    # precision shown on the cards.
    october_tacos = oct_totals.get("tacos_total_advertising_cost_of_sale")
    september_tacos = sep_totals.get("tacos_total_advertising_cost_of_sale")
    if october_tacos is not None and september_tacos is not None:
        october_card_metrics["deltas"]["tacos_pct"] = _dashboard_delta(
            october_tacos,
            september_tacos,
        )
    payload_out["card_metrics"] = october_card_metrics
    
    # 2. Also build card_metrics for Current MTD vs October (useful for the top cards)
    current_mtd_totals = {**totals, **derived_totals, "total_quantity": net_qty_total}
    payload_out["card_metrics_mtd_vs_oct"] = _build_card_metrics_response(current_mtd_totals, oct_totals)

    # 3. FIX THE RAW HISTORICAL DATA FOR THE FRONTEND MODAL
    # The modal calculates TACoS from the raw items array. We overwrite the historical TACoS 
    # to use `advertising_total_final` instead of `total_ads`.
    for entry in previous_months_skuwise:
        if not entry.get("items"):
            continue
        for row in entry["items"]:
            sku = str(row.get("sku") or "").strip().upper()
            product_name = str(row.get("product_name") or "").strip().upper()
            if sku in ("TOTAL", "GRAND_TOTAL") or product_name in ("TOTAL", "GRAND TOTAL"):
                net_sales = float(row.get("net_sales") or 0)
                # Use advertising_total_final to match the top dashboard
                ads = float(row.get("advertising_total_final") or row.get("total_ads") or 0)
                if net_sales:
                    row["tacos_total_advertising_cost_of_sale"] = round((ads / net_sales) * 100, 2)
                    row["tacos_pct"] = row["tacos_total_advertising_cost_of_sale"]
                else:
                    row["tacos_total_advertising_cost_of_sale"] = 0.0
                    row["tacos_pct"] = 0.0

    return jsonify(_json_safe(payload_out)), 200





# Live dashboard cache schema is managed by migrations/live_dashboard_cache.sql.
# No CREATE/ALTER/INDEX statements execute in normal web requests.

def _live_cache_optional_int(raw, name, minimum, maximum):
    if raw is None or raw == "" or raw == "null":
        return None
    if isinstance(raw, bool):
        raise ValueError(f"{name} must be an integer")
    try:
        value = int(str(raw))
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{name} must be an integer") from None
    if str(raw).strip() != str(value):
        raise ValueError(f"{name} must be an integer")
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


def _live_cache_parameters(values, *, post=False):
    country_raw = values.get("country")
    if not isinstance(country_raw, str) or not country_raw.strip():
        raise ValueError("country is required")
    aliases = {"gb": "uk", "usa": "us", "canada": "ca"}
    country = aliases.get(country_raw.strip().lower(), country_raw.strip().lower())
    if country not in {"uk", "us", "ca", "global"}:
        raise ValueError("Unsupported country")
    platform = str(values.get("platform") or "").strip().lower()
    region = str(values.get("region") or "").strip()
    if len(platform) > 64 or len(region) > 64:
        raise ValueError("platform or region is too long")
    month = _live_cache_optional_int(values.get("month"), "month", 1, 12)
    year = _live_cache_optional_int(values.get("year"), "year", 2000, 2100)
    start = _live_cache_optional_int(
        values.get("startDay", values.get("start_day")), "start_day", 1, 31
    )
    end = _live_cache_optional_int(
        values.get("endDay", values.get("end_day")), "end_day", 1, 31
    )
    if (start is None) != (end is None):
        raise ValueError("start_day and end_day must both be supplied")
    if start is not None:
        if month is None or year is None or start > end:
            raise ValueError("Invalid custom day range")
        import calendar
        if end > calendar.monthrange(year, month)[1]:
            raise ValueError("end_day is outside the selected month")
    if (month is None) != (year is None):
        raise ValueError("month and year must both be supplied")
    cache_key = (
        f"{values.get('_authenticated_user_id')}:"
        f"{country}:{platform}:{region}:"
        f"{year if year is not None else 'na'}:"
        f"{month if month is not None else 'na'}:"
        f"{start if start is not None else 'na'}:"
        f"{end if end is not None else 'na'}"
    )
    return dict(country=country, platform=platform, region=region, month=month,
                year=year, start_day=start, end_day=end, cache_key=cache_key)


def _restore_previous_month_skuwise_items(snapshot, user_id, country):
    """Rehydrate omitted historical SKU rows in dashboard cache snapshots.

    Some clients save metadata (found/count/table) but discard the heavier
    items array.  The source of truth is the user-scoped monthly SKU table.
    Never invent rows or overwrite a non-empty items array.
    """
    if not isinstance(snapshot, dict) or country not in {"uk", "us"}:
        return snapshot

    from datetime import date as _date
    from decimal import Decimal as _Decimal

    def json_value(value):
        if isinstance(value, (datetime, _date)):
            return value.isoformat()
        if isinstance(value, _Decimal):
            return float(value)
        if isinstance(value, bytes):
            return value.decode("utf-8", errors="replace")
        return value

    # Support both direct MTD payloads and the nested dashboard cache shape.
    candidates = [snapshot]
    if isinstance(snapshot.get("data"), dict):
        candidates.append(snapshot["data"])

    for candidate in candidates:
        history = candidate.get("previous_months_skuwise")
        if not isinstance(history, list):
            continue

        # Old saved snapshots may contain only one previous month. Rebuild
        # the missing month from the user-scoped monthly table during reads,
        # without modifying the stored snapshot or existing nonempty items.
        target_months = _load_previous_skuwise_months(
            user_id, country, datetime.now(timezone.utc), count=2
        )
        existing = {}
        for entry in history:
            if not isinstance(entry, dict):
                continue
            try:
                key = (int(entry["year"]), int(entry["month"]))
                expected = _build_skuwise_table_name(user_id, country, key[1], key[0])
                if entry.get("table") == expected:
                    existing[key] = entry
            except (KeyError, ValueError, TypeError):
                continue

        merged = []
        for fresh in target_months:
            key = (fresh["year"], fresh["month"])
            saved = existing.get(key)
            if saved is not None and isinstance(saved.get("items"), list) and saved["items"]:
                merged.append(saved)
            else:
                merged.append(fresh)
        # Only the two immediately preceding calendar months are returned.
        candidate["previous_months_skuwise"] = [
            _normalize_previous_skuwise_acos(entry) for entry in merged
        ]
    return snapshot


def _live_cache_json_safe(obj):
    # Preserve precision and payload fields; convert only non-finite floats,
    # which are invalid JSON, rather than rounding every numeric data point.
    if isinstance(obj, dict):
        return {k: _live_cache_json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_live_cache_json_safe(v) for v in obj]
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    return obj


# Refresh tracking is persisted separately from the published dashboard snapshot.
# Apply migrations/dashboard_refresh_runs.sql once before using these endpoints.
# The frontend starts a run, acknowledges the result of each awaited API call,
# and sends refreshId with the ONE final cache save. Failed/incomplete runs do
# not replace the last published snapshot.
_DASHBOARD_REFRESH_STEPS = frozenset({
    "mtd_transactions", "inventory_aged", "inventory_awd",
    "current_inventory", "inventory_current", "inventory_age_summary",
    "sp_report", "sb_report", "sd_report", "monthly_ads_db",
    "daily_ads_db", "live_mtd_bi", "live_last_30_days", "action_items", "card_deltas",
    "target_summary", "currency_rates", "previous_month_table",
})


def _refresh_user_id():
    header = request.headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        raise PermissionError("Missing token")
    try:
        claims, uid, _ = get_effective_user_id_from_token(header.split(" ", 1)[1])
        uid = int(uid or claims.get("user_id"))
        if uid <= 0:
            raise ValueError("Invalid user")
        return uid
    except Exception as exc:
        raise PermissionError("Invalid token") from exc


def _refresh_public(row):
    data = dict(row)
    data["refresh_id"] = str(data["refresh_id"])
    for key in ("started_at", "updated_at", "expires_at", "finished_at"):
        if data.get(key) is not None:
            data[key] = data[key].isoformat()
    steps = data.get("steps") or {}
    data["completed"] = sum(v == "completed" for v in steps.values())
    data["total"] = len(steps)
    data["failed_steps"] = [k for k, v in steps.items() if v == "failed"]
    data["current_step"] = next((k for k, v in steps.items() if v == "running"), None)
    data["cache_updated"] = data["status"] == "completed"
    return data


def _recover_stalled_global_refresh(row, user_id):
    """Release abandoned browser merges when polled, preserving the saved dashboard."""
    if not row or row["country"] != "global" or row["status"] not in ("running", "saving"):
        return row
    now = datetime.now(timezone.utc)
    if row["expires_at"] > now and (now - row["updated_at"]).total_seconds() < 300:
        return row
    with PHORMULA_ENGINE.begin() as conn:
        recovered = conn.execute(text("""
            UPDATE public.dashboard_refresh_runs
               SET status='failed', error='Global refresh stopped making progress. Please refresh again.',
                   updated_at=now(), finished_at=now()
             WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid AND country='global'
               AND status IN ('running','saving')
               AND (expires_at <= now() OR updated_at <= now() - interval '5 minutes')
             RETURNING *
        """), {"rid": str(row["refresh_id"]), "uid": user_id}).mappings().first()
    return recovered or row


@amazon_api_bp.route("/amazon_api/live-dashboard/refresh", methods=["POST", "PATCH", "GET"])
def dashboard_refresh_status():
    try:
        uid = _refresh_user_id()
    except PermissionError as exc:
        return jsonify({"success": False, "error": str(exc)}), 401

    body = (request.get_json(silent=True) or {}) if request.method != "GET" else request.args
    if not isinstance(body, dict) and request.method != "GET":
        return jsonify({"success": False, "error": "Expected JSON object"}), 400

    try:
        if request.method == "POST":
            params = _live_cache_parameters({**body, "_authenticated_user_id": uid})
            steps = body.get("steps")
            if (not isinstance(steps, list) or not steps or len(steps) > len(_DASHBOARD_REFRESH_STEPS)
                or any(not isinstance(x, str) or x not in _DASHBOARD_REFRESH_STEPS for x in steps)
                or len(set(steps)) != len(steps)):
                return jsonify({"success": False, "error": "Invalid refresh steps"}), 400
            from uuid import uuid4
            rid = str(uuid4())
            # Prevent overlapping refreshes, including from a newly logged-in tab.
            # Global refreshes run in the browser, so a closed tab can otherwise
            # leave a live lock until the 45-minute hard expiry. Treat a run with
            # no acknowledged progress for 15 minutes as abandoned and recover it.
            with PHORMULA_ENGINE.begin() as conn:
                conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
                             {"key": params["cache_key"]})
                conn.execute(text("""
                    UPDATE public.dashboard_refresh_runs
                       SET status='failed', error='Refresh expired', updated_at=now(), finished_at=now()
                     WHERE user_id=:uid AND cache_key=:cache_key
                       AND status IN ('running','saving')
                       AND (expires_at <= now() OR updated_at <= now() - interval '15 minutes')
                """), {"uid": uid, "cache_key": params["cache_key"]})
                active = conn.execute(text("""
                    SELECT * FROM public.dashboard_refresh_runs
                     WHERE user_id=:uid AND cache_key=:cache_key
                       AND status IN ('running','saving') AND expires_at > now()
                       AND updated_at > now() - interval '15 minutes'
                     ORDER BY started_at DESC LIMIT 1
                """), {"uid": uid, "cache_key": params["cache_key"]}).mappings().first()
                if active:
                    if body.get("replace_active") is True and params["country"] == "global":
                        # An explicit Global refresh request is also the user's
                        # recovery action for a run stranded in another/closed tab.
                        # The advisory lock serializes replacement and the old
                        # run can no longer publish because it is marked failed.
                        conn.execute(text("""
                            UPDATE public.dashboard_refresh_runs
                               SET status='failed', error='Superseded by a new Global refresh',
                                   updated_at=now(), finished_at=now()
                             WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid
                        """), {"rid": active["refresh_id"], "uid": uid})
                    else:
                        return jsonify({"success": False, "error": "Refresh already in progress",
                                        **_refresh_public(active)}), 409
                row = conn.execute(text("""
                    INSERT INTO public.dashboard_refresh_runs
                       (refresh_id,user_id,cache_key,country,steps,expires_at)
                    VALUES (CAST(:rid AS uuid),:uid,:cache_key,:country,
                            CAST(:steps AS jsonb),now()+interval '45 minutes')
                    RETURNING *
                """), {"rid": rid, "uid": uid, "cache_key": params["cache_key"],
                        "country": params["country"],
                        "steps": json.dumps({x: "pending" for x in steps})}).mappings().one()
            return jsonify({"success": True, **_refresh_public(row)}), 201

        rid = str(body.get("refresh_id") or body.get("refreshId") or "")
        if request.method == "GET" and not rid:
            # On login / F5 the browser may have no stored refresh ID.
            # Resolve the latest run for the authenticated user AND exact dashboard.
            params = _live_cache_parameters({**dict(request.args), "_authenticated_user_id": uid})
            with PHORMULA_ENGINE.connect() as conn:
                row = conn.execute(text("""
                    SELECT * FROM public.dashboard_refresh_runs
                     WHERE user_id=:uid AND cache_key=:cache_key
                     ORDER BY started_at DESC LIMIT 1
                """), {"uid": uid, "cache_key": params["cache_key"]}).mappings().first()
            if not row:
                return jsonify({"success": True, "status": "idle", "refresh_id": None,
                                "completed": 0, "total": 0}), 200
            row = _recover_stalled_global_refresh(row, uid)
            result = _refresh_public(row)
            # Expose whether the early, non-Ads cache has been published.
            # No migration needed: phase is embedded in the saved JSON payload.
            with PHORMULA_ENGINE.connect() as cache_conn:
                early = cache_conn.execute(text("""
                    SELECT payload->>'refreshPhase' AS phase,
                           payload->>'refreshRunId' AS run_id
                      FROM public.live_dashboard_cache
                     WHERE user_id=:uid AND cache_key=:cache_key
                """), {"uid": uid, "cache_key": row["cache_key"]}).mappings().first()
            result["published_phase"] = (early["phase"] if early and
                early["run_id"] == str(row["refresh_id"]) else None)
            if row["status"] in ("running", "saving") and row["expires_at"] <= datetime.now(timezone.utc):
                result["status"] = "failed"
                result["error"] = "Refresh expired before completion"
            return jsonify({"success": True, **result}), 200
        from uuid import UUID
        rid = str(UUID(rid))
        if request.method == "GET":
            with PHORMULA_ENGINE.connect() as conn:
                row = conn.execute(text("""
                    SELECT * FROM public.dashboard_refresh_runs
                    WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid
                """), {"rid": rid, "uid": uid}).mappings().first()
            if not row:
                return jsonify({"success": False, "error": "Unknown refresh"}), 404
            row = _recover_stalled_global_refresh(row, uid)
            result = _refresh_public(row)
            # Expose whether the early, non-Ads cache has been published.
            # No migration needed: phase is embedded in the saved JSON payload.
            with PHORMULA_ENGINE.connect() as cache_conn:
                early = cache_conn.execute(text("""
                    SELECT payload->>'refreshPhase' AS phase,
                           payload->>'refreshRunId' AS run_id
                      FROM public.live_dashboard_cache
                     WHERE user_id=:uid AND cache_key=:cache_key
                """), {"uid": uid, "cache_key": row["cache_key"]}).mappings().first()
            result["published_phase"] = (early["phase"] if early and
                early["run_id"] == str(row["refresh_id"]) else None)
            if row["status"] in ("running", "saving") and row["expires_at"] <= datetime.now(timezone.utc):
                result["status"] = "failed"
                result["error"] = "Refresh expired"
            return jsonify({"success": True, **result}), 200

        # PATCH reports the outcome of one awaited call (or fails the entire run).
        step = body.get("step")
        state = body.get("state")
        if state not in ("running", "completed", "failed"):
            return jsonify({"success": False, "error": "Invalid state"}), 400
        if step not in _DASHBOARD_REFRESH_STEPS:
            return jsonify({"success": False, "error": "Invalid step"}), 400
        with PHORMULA_ENGINE.begin() as conn:
            row = conn.execute(text("""
                SELECT * FROM public.dashboard_refresh_runs
                 WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid FOR UPDATE
            """), {"rid": rid, "uid": uid}).mappings().first()
            if not row:
                return jsonify({"success": False, "error": "Unknown refresh"}), 404
            if row["status"] != "running" or row["expires_at"] <= datetime.now(timezone.utc):
                return jsonify({"success": False, "error": "Refresh is no longer active"}), 409
            steps = dict(row["steps"])
            if step not in steps:
                return jsonify({"success": False, "error": "Step not registered"}), 400
            if steps[step] in ("completed", "failed"):
                return jsonify({"success": False, "error": "Step already finalized"}), 409
            steps[step] = state
            status = "failed" if state == "failed" else "running"
            error = str(body.get("error") or "Refresh step failed")[:500] if state == "failed" else None
            updated = conn.execute(text("""
                UPDATE public.dashboard_refresh_runs
                   SET steps=CAST(:steps AS jsonb), status=:status,
                       error=:error, updated_at=now(),
                       finished_at=CASE WHEN :status='failed' THEN now() ELSE finished_at END
                 WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid RETURNING *
            """), {"steps": json.dumps(steps), "status": status, "error": error,
                    "rid": rid, "uid": uid}).mappings().one()
        return jsonify({"success": True, **_refresh_public(updated)}), 200
    except (ValueError, TypeError) as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except Exception:
        return jsonify({"success": False, "error": "Refresh tracking unavailable"}), 500




@amazon_api_bp.route("/amazon_api/live-dashboard/refresh/background", methods=["POST"])
def launch_background_dashboard_refresh():
    """Queue a durable UK/US refresh; dedupe by authenticated user and cache key."""
    try:
        uid = _refresh_user_id()
    except PermissionError as exc:
        return jsonify({"success": False, "error": str(exc)}), 401
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return jsonify({"success": False, "error": "Expected JSON object"}), 400
    try:
        params = _live_cache_parameters({**body, "_authenticated_user_id": uid})
        country = params["country"]
        if country not in ("uk", "us") or params["month"] is None or params["year"] is None:
            return jsonify({"success": False, "error": "Background refresh currently supports UK/US monthly dashboards"}), 400
        # Don't use a historical date for Amazon live report generation.
        from datetime import date as _date
        now = _date.today()
        if (params["year"], params["month"]) != (now.year, now.month):
            return jsonify({"success": False, "error": "Background sync supports current month only"}), 400
        from uuid import uuid4
        rid = str(uuid4())
        steps = ["mtd_transactions", "inventory_current", "sp_report", "sb_report", "sd_report",
                 "monthly_ads_db", "daily_ads_db", "live_mtd_bi", "live_last_30_days"]
        with PHORMULA_ENGINE.begin() as conn:
            conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:key))"), {"key": params["cache_key"]})
            conn.execute(text("""
                UPDATE public.dashboard_refresh_runs SET status='failed',
                    error='Refresh expired', updated_at=now(), finished_at=now()
                WHERE user_id=:uid AND cache_key=:key AND status IN ('running','saving') AND expires_at<=now()
            """), {"uid": uid, "key": params["cache_key"]})
            active = conn.execute(text("""
                SELECT * FROM public.dashboard_refresh_runs WHERE user_id=:uid AND cache_key=:key
                AND status IN ('running','saving') AND expires_at>now()
                ORDER BY started_at DESC LIMIT 1
            """), {"uid": uid, "key": params["cache_key"]}).mappings().first()
            if active:
                return jsonify({"success": False, "error": "Refresh already in progress", **_refresh_public(active)}), 409
            row = conn.execute(text("""
                INSERT INTO public.dashboard_refresh_runs
                (refresh_id,user_id,cache_key,country,steps,expires_at)
                VALUES(CAST(:rid AS uuid),:uid,:key,:country,CAST(:steps AS jsonb),now()+interval '90 minutes')
                RETURNING *
            """), {"rid": rid, "uid": uid, "key": params["cache_key"], "country": country,
                    "steps": json.dumps({name: "pending" for name in steps})}).mappings().one()
        try:
            # App extension is initialized during create_app; it is not necessary
            # to import tasks.py within a Flask request.
            from flask import current_app
            current_app.extensions["celery"].send_task(
                "tasks.refresh_dashboard_background", kwargs={"refresh_id": rid, "user_id": uid,
                "params": {key: params[key] for key in ("country", "platform", "region", "month", "year", "start_day", "end_day", "cache_key")}}
            )
        except Exception:
            with PHORMULA_ENGINE.begin() as conn:
                conn.execute(text("""
                    UPDATE public.dashboard_refresh_runs SET status='failed',
                    error='Celery enqueue failed',finished_at=now(),updated_at=now()
                    WHERE refresh_id=CAST(:rid AS uuid)
                """), {"rid": rid})
            return jsonify({"success": False, "error": "Celery worker unavailable; refresh not queued"}), 503
        return jsonify({"success": True, **_refresh_public(row)}), 202
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400
    except Exception:
        return jsonify({"success": False, "error": "Unable to start background refresh"}), 500


def _hydrate_cached_unit_economics(snapshot, user_id, country):
    """Add server-formatted SKU comparisons to saved MTD and 30-day payloads."""
    if not isinstance(snapshot, dict):
        return snapshot
    try:
        from app.routes.live_data_bi_routes import _build_unit_economics_comparisons
        from app.utils.live_bi_utils import fetch_adsdaily_sku_mtd_ads

        mtd_data = snapshot.get("data")
        if isinstance(mtd_data, dict) and not mtd_data.get("unit_economics_comparisons"):
            if country == "global":
                current_rows = mtd_data.get("skuwise_items_global") or []
                previous_rows = mtd_data.get("previous_skuwise_items_global") or []
                cached_live = snapshot.get("liveBiPayload") or {}
                if not previous_rows:
                    cached_pair = cached_live.get("skuwise_items") or {}
                    previous_rows = cached_pair.get("previous_global") or []
                currency = "USD"
                ads_current = ads_previous = None
            else:
                current_rows = mtd_data.get("skuwise_items") or []
                previous_rows = (mtd_data.get("previous_period") or {}).get("sku_metrics") or []
                currency = mtd_data.get("currency") or ("GBP" if country == "uk" else "USD")
                ads_current = ads_previous = None
                try:
                    start = datetime.fromisoformat(
                        str(mtd_data.get("posted_after") or "").replace("Z", "+00:00")
                    ).date()
                    end = datetime.fromisoformat(
                        str(mtd_data.get("posted_before") or "").replace("Z", "+00:00")
                    ).date()
                    previous_period = mtd_data.get("previous_period") or {}
                    previous_start = datetime.fromisoformat(str(previous_period.get("prev_start") or "")).date()
                    previous_end = datetime.fromisoformat(str(previous_period.get("prev_end") or "")).date()
                    ads_current, _ = fetch_adsdaily_sku_mtd_ads(user_id, country, start, end)
                    ads_previous, _ = fetch_adsdaily_sku_mtd_ads(user_id, country, previous_start, previous_end)
                except (TypeError, ValueError):
                    pass
            mtd_data["unit_economics_comparisons"] = _build_unit_economics_comparisons(
                current_rows,
                previous_rows,
                country=country,
                currency=currency,
                label_a="Current MTD",
                label_b="Previous MTD",
                current_ads_by_sku=ads_current,
                previous_ads_by_sku=ads_previous,
                user_id=user_id,
            )

        last30_data = snapshot.get("last30BiPayload")
        if isinstance(last30_data, dict) and not last30_data.get("unit_economics_comparisons"):
            is_global = country == "global"
            current_rows = last30_data.get("skuwise_items_global" if is_global else "skuwise_items") or []
            previous_rows = last30_data.get(
                "previous_skuwise_items_global" if is_global else "previous_skuwise_items"
            ) or []
            last30_data["unit_economics_comparisons"] = _build_unit_economics_comparisons(
                current_rows,
                previous_rows,
                country=country,
                currency=last30_data.get("currency") or ("USD" if is_global else "GBP" if country == "uk" else "USD"),
                label_a="Last 30 Days",
                label_b="Previous 30 Days",
            )
    except Exception:
        current_app.logger.exception("Could not hydrate cached Unit Economics comparisons")
    return snapshot


@amazon_api_bp.route("/amazon_api/live-dashboard/save", methods=["POST", "GET"])
def save_live_dashboard_data():
    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        return jsonify({"success": False, "error": "Missing token"}), 401
    try:
        token = auth_header.split(" ", 1)[1]
        claims, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = int(user_id or claims.get("user_id"))
        if user_id <= 0:
            raise ValueError("Invalid user")
    except Exception:
        return jsonify({"success": False, "error": "Invalid token"}), 401

    body = request.get_json(silent=True) if request.method == "POST" else request.args
    if request.method == "POST" and not isinstance(body, dict):
        return jsonify({"success": False, "error": "Expected a JSON object"}), 400
    try:
        params = _live_cache_parameters({**dict(body), "_authenticated_user_id": user_id})
    except ValueError as exc:
        return jsonify({"success": False, "error": str(exc)}), 400

    table_name = "live_dashboard_cache"
    if request.method == "POST":
        snapshot = body.get("cachePayload")
        if not isinstance(snapshot, dict) or not snapshot:
            return jsonify({"success": False, "error": "cachePayload must be a non-empty JSON object"}), 400
        if snapshot.get("complete") is False:
            return jsonify({"success": False, "error": "Incomplete snapshot not published"}), 422
        try:
            snapshot = _repair_cached_previous_period(snapshot, user_id, params["country"])
            snapshot = _align_live_dashboard_cache_quantities(
                snapshot, params["country"], params["start_day"], params["end_day"]
            )
            snapshot = _restore_previous_month_skuwise_items(
                snapshot, user_id, params["country"]
            )
            snapshot = _hydrate_cached_unit_economics(
                snapshot, user_id, params["country"]
            )
            snapshot = _live_cache_json_safe(snapshot)
            payload_json = json.dumps(snapshot, ensure_ascii=False, allow_nan=False,
                                      separators=(",", ":"))
            max_bytes = int(os.getenv("LIVE_DASHBOARD_CACHE_MAX_BYTES", "20971520"))
            if len(payload_json.encode("utf-8")) > max_bytes:
                return jsonify({"success": False, "error": "Dashboard snapshot exceeds configured size limit"}), 413
            now_ms = int(time.time() * 1000)
            supplied = body.get("savedAt")
            saved_at = _live_cache_optional_int(supplied, "savedAt", 1, 99999999999999) if supplied is not None else now_ms
            if saved_at > now_ms + 300000:
                raise ValueError("savedAt cannot be more than five minutes in the future")
        except (TypeError, ValueError) as exc:
            return jsonify({"success": False, "error": str(exc)}), 400

        # A refresh session, if active, protects the OLD published snapshot.
        # Legacy saves remain compatible when no refresh session is active.
        refresh_id = body.get("refreshId") or body.get("refresh_id")
        refresh_phase = body.get("refreshPhase", "final")
        if refresh_phase not in ("core", "final"):
            return jsonify({"success": False, "error": "Invalid refresh phase"}), 400
        if refresh_phase == "core" and not refresh_id:
            return jsonify({"success": False, "error": "Core publish requires refreshId"}), 400
        try:
            from uuid import UUID
            if refresh_id is not None:
                refresh_id = str(UUID(str(refresh_id)))
            with PHORMULA_ENGINE.connect() as conn:
                active_run = conn.execute(text("""
                    SELECT refresh_id FROM public.dashboard_refresh_runs
                     WHERE user_id=:uid AND cache_key=:cache_key
                       AND status='running' AND expires_at > now()
                     ORDER BY started_at DESC LIMIT 1
                """), {"uid": user_id, "cache_key": params["cache_key"]}).mappings().first()
            if active_run and str(active_run["refresh_id"]) != refresh_id:
                return jsonify({"success": False, "error": "Refresh in progress; old cache retained"}), 409
        except (ValueError, TypeError):
            return jsonify({"success": False, "error": "Invalid refreshId"}), 400
        except Exception:
            return jsonify({"success": False, "error": "Refresh status unavailable"}), 503

        # Existing API response shape remains unchanged. Conditional UPSERT
        # prevents an older timestamp from replacing a newer persisted snapshot.
        upsert_sql = """
        INSERT INTO public.live_dashboard_cache
          (user_id, country, platform, region, month, year,
           start_day, end_day, cache_key, saved_at, payload)
        VALUES
          (:user_id, :country, :platform, :region, :month, :year,
           :start_day, :end_day, :cache_key, :saved_at, CAST(:payload AS jsonb))
        ON CONFLICT (cache_key) DO UPDATE SET
          payload = EXCLUDED.payload,
          saved_at = EXCLUDED.saved_at,
          updated_at = CURRENT_TIMESTAMP
        WHERE EXCLUDED.saved_at > COALESCE(live_dashboard_cache.saved_at, 0)
        RETURNING id, user_id, country, platform, region, month, year,
                  start_day, end_day, cache_key, saved_at, created_at, updated_at
        """
        try:
            started = time.monotonic()
            with PHORMULA_ENGINE.begin() as conn:
                if refresh_id:
                    tracked = conn.execute(text("""
                        SELECT * FROM public.dashboard_refresh_runs
                         WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid FOR UPDATE
                    """), {"rid": refresh_id, "uid": user_id}).mappings().first()
                    if (not tracked or tracked["cache_key"] != params["cache_key"]
                        or tracked["status"] != "running"
                        or tracked["expires_at"] <= datetime.now(timezone.utc)):
                        return jsonify({"success": False, "error": "Refresh session invalid; old cache retained"}), 409
                    tracked_steps = tracked["steps"] or {}
                    if refresh_phase == "core":
                        needed = ("mtd_transactions", "inventory_current", "live_mtd_bi")
                        # An early publish must never overwrite a complete run or
                        # publish an unverified frontend payload.
                        allowed = (all(tracked_steps.get(x) == "completed" for x in needed)
                                   and all(tracked_steps.get(x) == "pending" for x in
                                       ("sp_report", "sb_report", "sd_report", "monthly_ads_db", "daily_ads_db", "live_last_30_days"))
                                   and snapshot.get("refreshRunId") == refresh_id
                                   and snapshot.get("refreshPhase") == "core")
                    else:
                        allowed = (all(x == "completed" for x in tracked_steps.values())
                                   and snapshot.get("refreshPhase", "final") == "final")
                    if not allowed:
                        return jsonify({"success": False, "error": "Refresh steps incomplete or invalid publish phase"}), 409
                row = conn.execute(text(upsert_sql), {
                    **params, "user_id": user_id, "saved_at": saved_at,
                    "payload": payload_json,
                }).mappings().first()
                if refresh_id and refresh_phase == "final":
                    conn.execute(text("""
                        UPDATE public.dashboard_refresh_runs
                           SET status=:status, error=:error, updated_at=now(), finished_at=now()
                         WHERE refresh_id=CAST(:rid AS uuid) AND user_id=:uid
                    """), {"rid": refresh_id, "uid": user_id,
                            "status": "completed" if row else "failed",
                            "error": None if row else "Cache write rejected as stale"})
            return jsonify({"success": True, "table": table_name,
                            "cache_key": params["cache_key"],
                            "data": dict(row) if row else None,
                            "stale_ignored": row is None}), 200
        except Exception:
            return jsonify({"success": False,
                            "error": "Failed to save live dashboard cache"}), 500

    select_sql = """
        SELECT id, user_id, country, platform, region, month, year,
               start_day, end_day, cache_key, saved_at, payload,
               created_at, updated_at
        FROM public.live_dashboard_cache
        WHERE user_id = :user_id AND cache_key = :cache_key
        LIMIT 1
    """
    try:
        started = time.monotonic()
        with PHORMULA_ENGINE.connect() as conn:
            row = conn.execute(text(select_sql), {
                "user_id": user_id, "cache_key": params["cache_key"],
            }).mappings().first()
        if not row:
            return jsonify({"success": True, "found": False, "data": None}), 200
        # Compatibility with snapshots saved before this patch: align in memory
        # only; never lock or rewrite JSONB when serving an ordinary GET.
        data = dict(row)
        data["payload"] = _repair_cached_previous_period(data["payload"], user_id, params["country"])
        data["payload"] = _align_live_dashboard_cache_quantities(
            data["payload"], params["country"],
            params["start_day"], params["end_day"]
        )
        data["payload"] = _restore_previous_month_skuwise_items(
            data["payload"], user_id, params["country"]
        )
        data["payload"] = _hydrate_cached_unit_economics(
            data["payload"], user_id, params["country"]
        )
        # Backfill the derived SKU field in older cache responses without rewriting them.
        if isinstance(data["payload"], dict):
            for section in ("data", "liveBiPayload"):
                source = data["payload"].get(section)
                if isinstance(source, dict):
                    for key, rows in source.items():
                        if (key.startswith(("skuwise_items", "previous_skuwise_items"))
                                and isinstance(rows, list)):
                            for row in rows:
                                if isinstance(row, dict):
                                    row.pop("amazon_fees_percentage", None)
                                    if row.get("amazon_fee_percentage") is None:
                                        set_amazon_fee_percentage(row)
        if (isinstance(data["payload"], dict) and "dashboardActionItems" in data["payload"]
                and (member_id is not None or claims.get("is_member"))):
            member = Member.query.filter_by(id=member_id, owner_user_id=user_id).first()
            if not member_has_country(member, params["country"]):
                data["payload"].pop("dashboardActionItems", None)
        response = jsonify({"success": True, "found": True, "data": data})
        response.headers["Cache-Control"] = "private, no-store"
        return response, 200
    except Exception:
        return jsonify({"success": False,
                        "error": "Failed to fetch live dashboard cache"}), 500
