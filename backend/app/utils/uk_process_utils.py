from flask import  jsonify
from sqlalchemy import create_engine,  inspect
from sqlalchemy.pool import NullPool
from sqlalchemy.orm import sessionmaker
from sqlalchemy import text
from config import Config
SECRET_KEY = Config.SECRET_KEY
from config import basedir
import os
import pandas as pd
from app.utils.dashboard_card_metrics import with_amazon_fee_percentage
import numpy as np
from app.models.user_models import User, CountryProfile
from sqlalchemy import MetaData, Table
from datetime import datetime, timedelta
from flask_mail import Message
from flask import current_app
from app import mail
from calendar import month_name
from dotenv import load_dotenv
from datetime import datetime
from app.utils.formulas_utils import (
    us_sales, us_tax, us_credits, us_gross_sales, us_cogs,
    uk_platform_fee, uk_advertising,
)
from app.utils.us_process_utils import us_return_rows_with_history, us_monthly_net_fee_components
import warnings
import re
warnings.filterwarnings("ignore") 


load_dotenv()
db_url = os.getenv('DATABASE_URL')
db_url1= os.getenv('DATABASE_ADMIN_URL')


MONTHS_REVERSE_MAP = {
    1: "january", 2: "february", 3: "march", 4: "april", 5: "may", 6: "june",
    7: "july", 8: "august", 9: "september", 10: "october", 11: "november", 12: "december"
}


MONTHS_MAP = {
    'january': 1, 'february': 2, 'march': 3, 'april': 4,
    'may': 5, 'june': 6, 'july': 7, 'august': 8,
    'september': 9, 'october': 10, 'november': 11, 'december': 12
}

text_cols = [
    "sku","product_name","errorstatus","category","positive","improvements",
    "month","year","country",
    "profit_growth","unit_wise_profitability_growth","asp_growth",
    "sales_growth","unit_growth","amazon_fee_growth","profit_mix_growth",
    "sales_mix_growth","sales_mix_analysis","profit_mix_analysis"
]
int_cols = ["quantity","previous_quantity","user_id","return_quantity","total_quantity"]



_TABLE_COL_CACHE = {}

REPORT_COMPAT_COLUMNS = [
    "amazon_fee_percentage",
    "product_sales", "product_sales_tax", "postage_credits", "gift_wrap_credits",
    "shipping_credits_tax", "giftwrap_credits_tax", "promotional_rebates_tax",
    "marketplace_facilitator_tax", "cogs", "marketplace_fees", "credits", "tax",
    "tax_and_credits", "other", "ads_spend", "ads_impressions", "ads_clicks",
    "ads_spend_raw", "ads_sale_units", "ads_sale_amount", "sp_ads_sales",
    "sd_ads_sales", "sb_ads_sales", "product_spend", "display_spend",
    "brand_spend", "ad_type", "cm1_profit_per_unit", "cm1_profit_per",
    "cm2_profit_per_unit", "cm2_profit_per", "generated_at_utc", "amazon_fees",
    "advertising_fees", "current_net_reimbursement", "total_ads",
    "total_cm2_profit", "total_cm2_margins",
    "tacos_total_advertising_cost_of_sale", "reimbursement_vs_cm2_margins",
    "ads_conversion_rate", "ads_roas", "ads_acos",
    "inventory_charges_and_reimbursement", "storage_fee",
]

def add_report_compat_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    def numeric_series(column_name: str, fallback_column: str | None = None) -> pd.Series:
        """Return a numeric Series aligned to df.index, even when a column is missing."""
        if column_name in df.columns:
            values = df[column_name]
        elif fallback_column and fallback_column in df.columns:
            values = df[fallback_column]
        else:
            values = pd.Series(0.0, index=df.index, dtype="float64")

        return pd.to_numeric(values, errors="coerce").fillna(0.0)

    alias_map = {
        "cogs": "cost_of_unit_sold",
        "marketplace_fees": "amazon_fee",
        "amazon_fees": "amazon_fee",
        "credits": "net_credits",
        "tax": "net_taxes",
        "tax_and_credits": "tex_and_credits",
        "ads_spend": "advertising_total",
        "advertising_fees": "advertising_total",
        "current_net_reimbursement": "rembursement_fee",
        "total_ads": "advertising_total",
        "total_cm2_profit": "cm2_profit",
        "total_cm2_margins": "cm2_margins",
        "reimbursement_vs_cm2_margins": "rembursment_vs_cm2_margins",
        "ads_acos": "acos",
    }
    for target, source in alias_map.items():
        if target not in df.columns:
            df[target] = numeric_series(source)

    df["net_taxes"] = numeric_series("net_taxes").abs()
    df["tax"] = df["net_taxes"]

    qty = numeric_series("total_quantity", "quantity")
    net_sales = numeric_series("net_sales")
    profit = numeric_series("profit")
    cm2 = numeric_series("cm2_profit")
    ads = numeric_series("advertising_total")
    clicks = numeric_series("ads_clicks")
    ad_units = numeric_series("ads_sale_units")
    ad_sales = numeric_series("ads_sale_amount")
    fba_disposal = numeric_series("fba_disposal")
    lost_total = numeric_series("lost_total")

    df["lost_total"] = lost_total.abs()
    df["inventory_charges_and_reimbursement"] = (
        fba_disposal.abs() - lost_total.abs()
    )

    df["cm1_profit_per_unit"] = np.where(qty != 0, profit / qty, 0.0)
    df["cm1_profit_per"] = np.where(net_sales != 0, (profit / net_sales) * 100, 0.0)
    df["cm2_profit_per_unit"] = np.where(qty != 0, cm2 / qty, 0.0)
    df["cm2_profit_per"] = np.where(net_sales != 0, (cm2 / net_sales) * 100, 0.0)
    df["ads_conversion_rate"] = np.where(clicks != 0, (ad_units / clicks) * 100, 0.0)
    df["ads_roas"] = np.where(ads != 0, ad_sales / ads, 0.0)
    df["tacos_total_advertising_cost_of_sale"] = np.where(
        net_sales != 0, (ads / net_sales) * 100, 0.0
    )

    if "generated_at_utc" not in df.columns:
        df["generated_at_utc"] = datetime.utcnow().isoformat()
    if "ad_type" not in df.columns:
        df["ad_type"] = ""
    df["storage_fee"] = sum(numeric_series(col).abs() for col in (
        "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee"
    ))
    for col in REPORT_COMPAT_COLUMNS:
        if col not in df.columns:
            df[col] = "" if col in ("ad_type", "generated_at_utc") else 0.0
    return with_amazon_fee_percentage(df)

def ensure_report_compat_db_columns(conn, table_name: str):
    if not table_exists_conn(conn, table_name):
        return
    text_cols_local = {"ad_type", "generated_at_utc"}
    for col in REPORT_COMPAT_COLUMNS:
        sql_type = "TEXT" if col in text_cols_local else "DOUBLE PRECISION"
        conn.execute(text(f'ALTER TABLE "{table_name}" ADD COLUMN IF NOT EXISTS "{col}" {sql_type}'))
    _TABLE_COL_CACHE.pop(f"public.{table_name}", None)

def get_table_columns(conn, table_name: str, schema: str = "public"):
    """
    Returns list of column names present in DB table (order by ordinal_position).
    Cached for performance.
    """
    cache_key = f"{schema}.{table_name}"
    if cache_key in _TABLE_COL_CACHE:
        return _TABLE_COL_CACHE[cache_key]

    q = text("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = :schema
          AND table_name   = :table
        ORDER BY ordinal_position
    """)
    rows = conn.execute(q, {"schema": schema, "table": table_name}).fetchall()
    cols = [r[0] for r in rows]
    _TABLE_COL_CACHE[cache_key] = cols
    return cols

def df_only_db_columns(df: pd.DataFrame, db_cols: list):
    """
    Keep only those DF columns which exist in DB.
    Also remove duplicate DF columns (if any).
    """
    if not df.columns.is_unique:
        df = df.loc[:, ~df.columns.duplicated()].copy()

    keep = [c for c in db_cols if c in df.columns]
    return df[keep].copy()

def safe_to_sql(df: pd.DataFrame, table_name: str, conn, if_exists="append",
                index=False, method="multi", chunksize=100):
    """
    Inserts only DB-defined columns.
    """
    db_cols = get_table_columns(conn, table_name)
    df2 = df_only_db_columns(df, db_cols)
    df2.to_sql(table_name, conn, if_exists=if_exists, index=index, method=method, chunksize=chunksize)


def sanitize_for_db(df_):
    for c in int_cols:
        if c in df_.columns:
            df_[c] = pd.to_numeric(df_[c], errors="coerce").fillna(0).astype(int)

    for c in text_cols:
        if c in df_.columns:
            df_[c] = df_[c].astype(str).fillna("")

    for c in df_.columns:
        if c in text_cols or c in int_cols:
            continue
        df_[c] = pd.to_numeric(df_[c], errors="coerce").fillna(0.0)

    return df_

def remove_zero_rows(df):
    numeric_cols = [
        c for c in df.select_dtypes(include=[np.number]).columns
        if c not in ["id", "user_id"]
    ]
    return df[
        (df[numeric_cols].abs().sum(axis=1) != 0) |
        (df["sku"].astype(str).str.strip().str.lower() == "total")
    ]

def calculate_uk_cm2_profit(total_profit, advertising_total, signed_platform_fee):
    """
    UK CM2 uses the same signed platform/inventory block shown in the report.

    signed_platform_fee is negative for costs and positive for offsets such as
    lost-inventory reimbursements, so adding it applies each component once.
    """
    return total_profit - abs(advertising_total) + signed_platform_fee

def get_previous_month_year(month, year):
    year = int(year)
    prev_month_num = MONTHS_MAP[month] - 1
    if prev_month_num == 0:
        prev_month_num = 12
        year -= 1
    prev_month = MONTHS_REVERSE_MAP[prev_month_num]
    return prev_month, year

def table_exists_conn(conn, table_name: str, schema: str = "public") -> bool:
    return bool(conn.execute(
        text("""
            SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = :schema
                  AND table_name = :table_name
            )
        """),
        {"schema": schema, "table_name": table_name}
    ).scalar())



def merge_monthly_ads_into_sku_grouped(conn, sku_grouped, user_id, country, month, year):
    """Override SKU advertising metrics from adsmonthly table when it exists."""
    ads_table = f"adsmonthly_{user_id}_{str(country).lower()}_{str(month).lower()}_{year}"
    if not table_exists_conn(conn, ads_table):
        return sku_grouped, False

    ads_df = pd.read_sql(text(f'SELECT * FROM "{ads_table}"'), conn)
    if ads_df.empty or "products" not in ads_df.columns:
        return sku_grouped, False

    total_product_names = {"grand total", "grand_total", "total"}
    ads_df["products"] = ads_df["products"].fillna("").astype(str).str.strip()

    for col in ["brand_spend", "sb_ads_sales"]:
        if col not in ads_df.columns:
            ads_df[col] = 0.0
        ads_df[col] = pd.to_numeric(ads_df[col], errors="coerce").fillna(0.0)

    total_rows = ads_df.loc[
        ads_df["products"].str.casefold().isin(total_product_names)
    ].copy()
    detail_rows = ads_df.loc[
        ads_df["products"].ne("")
        & ~ads_df["products"].str.casefold().isin(total_product_names)
    ].copy()
    account_brand_spend = float(
        pd.to_numeric(detail_rows["brand_spend"], errors="coerce").fillna(0.0).sum()
    ) if not detail_rows.empty else 0.0
    account_sb_ads_sales = float(
        pd.to_numeric(detail_rows["sb_ads_sales"], errors="coerce").fillna(0.0).sum()
    ) if not detail_rows.empty else 0.0
    if account_brand_spend == 0 and not total_rows.empty:
        account_brand_spend = float(
            pd.to_numeric(total_rows["brand_spend"], errors="coerce").fillna(0.0).sum()
        )
    if account_sb_ads_sales == 0 and not total_rows.empty:
        account_sb_ads_sales = float(
            pd.to_numeric(total_rows["sb_ads_sales"], errors="coerce").fillna(0.0).sum()
        )

    ads_df = detail_rows
    if ads_df.empty:
        return sku_grouped, False

    source_to_target = {
        "ads_impressions": "ads_impressions",
        "ads_clicks": "ads_clicks",
        "spend": "ads_spend_raw",
        "ads_spend_raw": "ads_spend_raw",
        "ads_sale_units": "ads_sale_units",
        "ads_sale_amount": "ads_sale_amount",
        "sp_ads_sales": "sp_ads_sales",
        "sd_ads_sales": "sd_ads_sales",
        "sb_ads_sales": "sb_ads_sales",
        "product_spend": "product_spend",
        "display_spend": "display_spend",
        "brand_spend": "brand_spend",
    }

    # Prefer the explicit ads_spend_raw column if both it and spend exist.
    selected = {"products": ads_df["products"]}
    for source, target in source_to_target.items():
        if source in ads_df.columns and target not in selected:
            selected[target] = pd.to_numeric(ads_df[source], errors="coerce").fillna(0.0)
    ads_sku = pd.DataFrame(selected)

    metric_cols = [c for c in ads_sku.columns if c != "products"]
    if not metric_cols:
        return sku_grouped, False

    ads_sku = ads_sku.groupby("products", as_index=False)[metric_cols].sum()
    ads_sku = ads_sku.rename(columns={"products": "sku"})
    ads_sku["sku"] = ads_sku["sku"].astype(str).str.strip()

    out = sku_grouped.copy()
    out["sku"] = out["sku"].fillna("").astype(str).str.strip()
    out = out.merge(ads_sku, on="sku", how="left", suffixes=("", "__ads"))

    for col in metric_cols:
        ads_col = f"{col}__ads"
        if ads_col in out.columns:
            out[col] = pd.to_numeric(out[ads_col], errors="coerce").fillna(0.0)
            out.drop(columns=[ads_col], inplace=True)
        else:
            out[col] = pd.to_numeric(out.get(col, 0.0), errors="coerce").fillna(0.0)

    # The ads report spend is the authoritative advertising expense.
    spend = pd.to_numeric(out.get("ads_spend_raw", 0.0), errors="coerce").fillna(0.0).abs()
    out["ads_spend"] = spend
    out["advertising_total"] = spend
    out["advertising_fees"] = spend
    out["total_ads"] = spend

    def num(name):
        value = out[name] if name in out.columns else pd.Series(0.0, index=out.index)
        return pd.to_numeric(value, errors="coerce").fillna(0.0)

    net_sales = num("Net Sales") if "Net Sales" in out.columns else num("net_sales")
    quantity = num("total_quantity") if "total_quantity" in out.columns else num("quantity")
    clicks = num("ads_clicks")
    ad_units = num("ads_sale_units")
    ad_sales = num("ads_sale_amount")

    if str(country).lower() == "us":
        out["cm2_profit"] = (
            num("profit")
            - spend
            - num("shipping_charges").abs()
            - num("storage_fee").abs()
            - num("inventory_charges_and_reimbursement")
            - num("platform_management_fees").abs()
            + num("other_adjustment")
        )
    else:
        signed_platform_fee = (
            -num("platform_fee").abs()
            + num("lost_total").abs()
        )
        out["cm2_profit"] = (
            calculate_uk_cm2_profit(num("profit"), spend, signed_platform_fee)
        )

    out["cm2_profit_per_unit"] = np.where(quantity != 0, out["cm2_profit"] / quantity, 0.0)
    out["cm2_profit_per"] = np.where(net_sales != 0, (out["cm2_profit"] / net_sales) * 100.0, 0.0)
    out["cm2_profit_percentage"] = out["cm2_profit_per"]
    out["cm2_margins"] = out["cm2_profit_per"]
    out["ads_conversion_rate"] = np.where(clicks != 0, (ad_units / clicks) * 100.0, 0.0)
    out["ads_roas"] = np.where(spend != 0, ad_sales / spend, 0.0)
    brand_spend = pd.to_numeric(out.get("brand_spend", 0.0), errors="coerce").fillna(0.0).abs()
    deals_ads = pd.to_numeric(out.get("dealsvouchar_ads", 0.0), errors="coerce").fillna(0.0).abs()
    total_ads_for_tacos = spend + brand_spend + deals_ads
    out["ads_acos"] = np.where(ad_sales != 0, (spend / ad_sales) * 100.0, 0.0)
    out["acos"] = out["ads_acos"]
    out["total_ads"] = np.where(total_ads_for_tacos != 0, total_ads_for_tacos, spend)
    out["tacos_total_advertising_cost_of_sale"] = np.where(
        net_sales != 0, (total_ads_for_tacos / net_sales) * 100.0, 0.0
    )
    out["reimbursement_vs_cm2_margins"] = np.where(
        out["cm2_profit"] != 0,
        (num("rembursement_fee") / out["cm2_profit"]) * 100.0,
        0.0,
    )
    out["rembursment_vs_cm2_margins"] = out["reimbursement_vs_cm2_margins"]

    for col in [
        "cm2_profit", "cm2_profit_per_unit", "cm2_profit_per", "cm2_profit_percentage",
        "cm2_margins", "ads_conversion_rate", "ads_roas", "ads_acos", "acos",
        "tacos_total_advertising_cost_of_sale", "reimbursement_vs_cm2_margins",
        "rembursment_vs_cm2_margins",
    ]:
        out[col] = pd.to_numeric(out[col], errors="coerce").replace([np.inf, -np.inf], 0).fillna(0.0)

    out.attrs["account_brand_spend"] = account_brand_spend
    out.attrs["account_sb_ads_sales"] = account_sb_ads_sales
    return out, True

def ensure_payment_columns(conn, table_name: str):
    # First-time fetch: rolling table may not exist yet.
    # Do not ALTER a missing table.
    if not table_exists_conn(conn, table_name):
        return

    conn.execute(text(f'''
        ALTER TABLE "{table_name}"
        ADD COLUMN IF NOT EXISTS debt_payment DOUBLE PRECISION DEFAULT 0
    '''))

    conn.execute(text(f'''
        ALTER TABLE "{table_name}"
        ADD COLUMN IF NOT EXISTS disbursement DOUBLE PRECISION DEFAULT 0
    '''))

    _TABLE_COL_CACHE.pop(f"public.{table_name}", None)

def ensure_storage_fee_columns(conn, table_name: str):
    if not table_exists_conn(conn, table_name):
        return

    conn.execute(text(f'''
        ALTER TABLE "{table_name}"
        ADD COLUMN IF NOT EXISTS short_term_storage_fee DOUBLE PRECISION DEFAULT 0
    '''))

    conn.execute(text(f'''
        ALTER TABLE "{table_name}"
        ADD COLUMN IF NOT EXISTS long_term_storage_fee DOUBLE PRECISION DEFAULT 0
    '''))

    conn.execute(text(f'''
        ALTER TABLE "{table_name}"
        ADD COLUMN IF NOT EXISTS awd_storage_fee DOUBLE PRECISION DEFAULT 0
    '''))

    conn.execute(text(f'''
        ALTER TABLE "{table_name}"
        ADD COLUMN IF NOT EXISTS fba_disposal DOUBLE PRECISION DEFAULT 0
    '''))

    _TABLE_COL_CACHE.pop(f"public.{table_name}", None)

def process_skuwise_data(user_id, country, month, year):
    # NOTE: Shared UK financial columns are intentionally calculated with the US formula rules.
    # Normalize filter values to match rolling-table schema:
    # month/year are TEXT and user_id is INTEGER.
    user_id = int(user_id)
    country = str(country).strip().lower()
    month = str(month).strip().lower()
    year = str(year).strip()

    engine = create_engine(db_url, poolclass=NullPool)
    engine1 = create_engine(db_url1, poolclass=NullPool)
    conn = engine.connect()

    source_table = f"user_{user_id}_{country}_{month}{year}_data"
    target_table = f"nse_{user_id}_{country}_{month}{year}"
    target_table2 = f"skuwisemonthly_{user_id}_{country}"
    target_table3 = f"skuwisemonthly_{user_id}"
    target_table_us   = f"skuwisemonthly_{user_id}"        
    target_table_ind  = f"skuwisemonthlyind_{user_id}"     
    target_table_can  = f"skuwisemonthlycan_{user_id}"     
    target_table_gbp  = f"skuwisemonthlygbp_{user_id}" 
    target_table_usd_month = f"skuwisemonthly_{user_id}_{country}_usd_{month}{year}"
    target_table_usd_roll  = f"skuwisemonthly_{user_id}_{country}_usd"
    target_table_nse = f"skuwisemonthly_{user_id}_{country}_{month}{year}"
    # NEW – GBP base

    prev_month, prev_year = get_previous_month_year(month, year)
    prev_table = f"nse_{user_id}_{country}_{prev_month}{prev_year}"

    try:
        # Fetch main table data
        query = f"SELECT * FROM {source_table}"
        df = pd.read_sql(query, conn)
        if df.empty:
            return

        # Check if previous month table exists - PostgreSQL version
        table_exists_query = f"""
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables 
                WHERE table_schema = 'public'
                AND table_name = '{prev_table}'
            );
        """
        table_check_result = conn.execute(text(table_exists_query)).fetchone()
        table_exists = table_check_result[0] if table_check_result else False
        

        a = b = c = d = e = f = g = h = i = j = k = l = m = n = o = p = q = r = 0
        if table_exists:
            query = f"""
                SELECT sku,
                    net_sales AS previous_net_sales,
                    net_credits AS previous_net_credits,
                    profit AS previous_profit,
                    profit_percentage AS previous_profit_percentage,
                    quantity AS previous_quantity,
                    cost_of_unit_sold AS previous_cost_of_unit_sold,
                    amazon_fee AS previous_amazon_fee,
                    net_taxes AS previous_net_taxes,
                    fba_fees AS previous_fba_fees,
                    selling_fees AS previous_selling_fees,
                    platform_fee AS previous_platform_fee,
                    rembursement_fee AS previous_rembursement_fee,
                    advertising_total AS previous_advertising_total,
                    reimbursement_vs_sales AS previous_reimbursement_vs_sales,
                    cm2_profit AS previous_cm2_profit,
                    cm2_margins AS previous_cm2_margins,
                    acos AS previous_acos,
                    rembursment_vs_cm2_margins AS previous_rembursment_vs_cm2_margins
                FROM {prev_table}
            """
            df_prev = pd.read_sql(query, conn)

            # Load total row
            total_query = f"""
                SELECT net_sales, net_credits, profit, profit_percentage, quantity,
                    cost_of_unit_sold, amazon_fee, net_taxes, fba_fees, selling_fees,
                    platform_fee, rembursement_fee, advertising_total, reimbursement_vs_sales,
                    cm2_profit, cm2_margins, acos, rembursment_vs_cm2_margins
                FROM {prev_table}
                WHERE sku = 'TOTAL'
            """
            total_row = pd.read_sql(total_query, conn)
            if not total_row.empty:
                total_values = total_row.iloc[0].to_dict()
                total_values = {key: (value if pd.notna(value) else 0) for key, value in total_values.items()}
                # Assign values
                a = total_values.get('net_sales', 0)
                b = total_values.get('net_credits', 0)
                c = total_values.get('platform_fee', 0)
                d = total_values.get('rembursement_fee', 0)
                e = total_values.get('advertising_total', 0)
                f = total_values.get('reimbursement_vs_sales', 0)
                g = total_values.get('cm2_profit', 0)
                h = total_values.get('cm2_margins', 0)
                i = total_values.get('acos', 0)
                j = total_values.get('rembursment_vs_cm2_margins', 0)
                k = total_values.get('profit', 0)
                l = total_values.get('profit_percentage', 0)
                m = total_values.get('quantity', 0)
                n = total_values.get('cost_of_unit_sold', 0)
                o = total_values.get('amazon_fee', 0)
                p = total_values.get('net_taxes', 0)
                q = total_values.get('fba_fees', 0)
                r = total_values.get('selling_fees', 0)
        else:
            # Create an empty DataFrame with default zero values
            df_prev = pd.DataFrame(columns=[
                "sku", "previous_net_sales", "previous_net_credits", "previous_profit",
                "previous_profit_percentage", "previous_quantity", "previous_cost_of_unit_sold",
                "previous_amazon_fee", "previous_net_taxes", "previous_fba_fees", "previous_selling_fees", 
                "previous_platform_fee", "previous_rembursement_fee", "previous_advertising_total", 
                "previous_reimbursement_vs_sales", "previous_cm2_profit", "previous_cm2_margins", 
                "previous_acos", "previous_rembursment_vs_cm2_margins"
            ]).fillna(0)

        numeric_column_previous = [
            "previous_net_sales", "previous_net_credits", "previous_profit",
            "previous_profit_percentage", "previous_quantity", "previous_cost_of_unit_sold",
            "previous_amazon_fee", "previous_net_taxes", "previous_fba_fees", "previous_selling_fees", 
            "previous_platform_fee", "previous_rembursement_fee", "previous_advertising_total", 
            "previous_reimbursement_vs_sales", "previous_cm2_profit", "previous_cm2_margins", 
            "previous_acos", "previous_rembursment_vs_cm2_margins"
        ]
        numeric_column_previous = [col for col in numeric_column_previous if col in df_prev.columns]
        if numeric_column_previous:
            df_prev[numeric_column_previous] = (
                df_prev[numeric_column_previous].apply(pd.to_numeric, errors='coerce').fillna(0)
            )

        if not table_exists:
            df_prev = df_prev.apply(pd.to_numeric, errors='ignore')
            df_prev.fillna(0, inplace=True)

        # ---------- FIX: harden string ops & expected columns BEFORE helpers ----------
        likely_text_cols = [
            "sku","type","description","marketplace","fulfilment",
            "order_city","order_state","order_postal","tax_collection_model","product_name", "errorstatus"
        ]
        for col in likely_text_cols:
            if col in df.columns:
                df[col] = df[col].astype(str)

        # Clean commas -> numeric (guard column presence)
        if "total" in df.columns:
            df["total"] = pd.to_numeric(df["total"].astype(str).str.replace(",", ""), errors="coerce")
        if "other" in df.columns:
            df["other"] = pd.to_numeric(df["other"].astype(str).str.replace(",", ""), errors="coerce")

        # Make sure optional explicit-cost columns exist as Series (prevents scalar path in helpers)
        if "platform_fees" not in df.columns:
            df["platform_fees"] = 0.0
        if "advertising_cost" not in df.columns:
            df["advertising_cost"] = 0.0

        type_str = df.get("type", pd.Series("", index=df.index)).astype(str).str.strip()
        desc_str_payment = df.get("description", pd.Series("", index=df.index)).astype(str).str.strip()

        transfer_df = df[type_str.isin(["Transfer", "DebtRecovery"])]

        # existing reimbursement_fee logic - do not change
        rembursement_fee_desc_sum = abs(transfer_df["total"].sum()) if "total" in transfer_df else 0
        rembursement_fee_col_sum = df["net_reimbursement"].sum() if "net_reimbursement" in df.columns else 0
        rembursement_fee = rembursement_fee_desc_sum + rembursement_fee_col_sum

        # new separate columns
        debt_payment_total = abs(
            pd.to_numeric(
                df.loc[desc_str_payment.eq("DebtPayment"), "total"],
                errors="coerce"
            ).fillna(0).sum()
        ) if "total" in df.columns else 0

        disbursement_total = abs(
            pd.to_numeric(
                df.loc[desc_str_payment.eq("Disbursement"), "total"],
                errors="coerce"
            ).fillna(0).sum()
        ) if "total" in df.columns else 0

        # Convert numeric columns (only those present)
        numeric_columns = [
            "product_sales", "promotional_rebates", "product_sales_tax", "promotional_rebates_tax",
            "marketplace_facilitator_tax", "shipping_credits_tax", "giftwrap_credits_tax",
            "selling_fees", "fba_fees", "other", "postage_credits", "gift_wrap_credits",
            "price_in_gbp", "cost_of_unit_sold", "quantity", "total", "other_transaction_fees", "answer", "difference",
            "shipping_credits", "shipment_charges"
        ]
        numeric_columns = [col for col in numeric_columns if col in df.columns]
        if numeric_columns:
            df[numeric_columns] = df[numeric_columns].apply(pd.to_numeric, errors='coerce').fillna(0)

        # A later release is not a second refund. Filter before both financial
        # and quantity calculations, while SKUs still match the raw history.
        refund_input = df.assign(type_norm=df["type"].str.strip().str.casefold())
        refund_rows = us_return_rows_with_history(
            conn, refund_input, user_id, country, month, year
        )
        df = pd.concat([
            df.loc[~refund_input["type_norm"].eq("refund")],
            refund_rows.reindex(columns=df.columns),
        ], ignore_index=True)

        # ------------------- LOST / LEFTOUT LOGIC (NEW) -------------------

        desc_str = df.get("description", pd.Series("", index=df.index)).astype(str).str.strip()
        type_str2 = df.get("type", pd.Series("", index=df.index)).astype(str).str.strip()

        # ================== NEW: TOTAL-ONLY BREAKUP COLUMNS ==================
        desc_all = df.get("description", pd.Series("", index=df.index)).astype(str)

        def sum_total_where_desc_contains(keywords):
            """
            keywords: list[str]
            Returns sum of df['total'] where description contains any keyword (case-insensitive)
            """
            if "total" not in df.columns:
                return 0.0
            pattern = "|".join([re.escape(k) for k in keywords])
            mask = desc_all.str.contains(pattern, case=False, na=False, regex=True)
            return float(pd.to_numeric(df.loc[mask, "total"], errors="coerce").fillna(0).sum())

        def sku_total_where_desc_contains(keywords, out_col):
            if "total" not in df.columns:
                return pd.DataFrame(columns=["sku", out_col])

            pattern = "|".join([re.escape(k) for k in keywords])
            mask = desc_all.str.contains(pattern, case=False, na=False, regex=True)

            out = (
                df.loc[
                    mask
                    & df["sku"].notna()
                    & (df["sku"].astype(str).str.strip() != "")
                    & (df["sku"].astype(str).str.strip() != "0")
                ]
                .groupby("sku", as_index=False)["total"]
                .sum()
                .rename(columns={"total": out_col})
            )

            out[out_col] = pd.to_numeric(out[out_col], errors="coerce").fillna(0).abs()
            out["sku"] = out["sku"].astype(str).str.strip()
            return out


        # visible_ads = sum(total) where description contains "ProductAdsPayment"
        visible_ads_total = sum_total_where_desc_contains(["ProductAdsPayment"])

        # dealsvouchar_ads = sum(total) where description contains any of these keywords
        dealsvouchar_ads_total = sum_total_where_desc_contains([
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
        ])
        advertising_total_all = abs(float(visible_ads_total)) + abs(float(dealsvouchar_ads_total))

        # platformfeenew = sum(total) where description contains "Subscription"
        platformfeenew_total = sum_total_where_desc_contains(["Subscription"])

        # platform_fee_inventory_storage = sum(total) where description contains any of these
        platform_fee_inventory_storage_total = sum_total_where_desc_contains([
            "FBA Return Fee",
            "FBA Long-Term Storage Fee",
            "FBA storage fee",
            "FBAStorageBilling",
            "FBALongTermStorageBilling",
            "STARStorageBilling",
            "INCORRECT_FEES_NON_ITEMIZED",
            "StorageReservationBilling",
        ])
        
        short_term_storage_fee_total = abs(sum_total_where_desc_contains([
            "FBAStorageBilling"
        ]))

        long_term_storage_fee_total = abs(sum_total_where_desc_contains([
            "FBALongTermStorageBilling"
        ]))

        awd_storage_fee_total = abs(sum_total_where_desc_contains([
            "STARStorageBilling"
        ]))

        fba_disposal_total = abs(sum_total_where_desc_contains([
            "FBADisposal"
        ]))
        short_term_storage_fee_df = sku_total_where_desc_contains(
            ["FBAStorageBilling"],
            "short_term_storage_fee"
        )

        long_term_storage_fee_df = sku_total_where_desc_contains(
            ["FBALongTermStorageBilling"],
            "long_term_storage_fee"
        )

        awd_storage_fee_df = sku_total_where_desc_contains(
            ["STARStorageBilling"],
            "awd_storage_fee"
        )

        fba_disposal_df = sku_total_where_desc_contains(
            ["FBADisposal"],
            "fba_disposal"
        )
        
        # ================== END NEW: TOTAL-ONLY BREAKUP COLUMNS ==================


        ASIN_RE = re.compile(r"^[A-Z0-9]{10}$")

        def asin_to_country_sku_map(conn, user_id: int, country: str):
            tbl = f"sku_{user_id}_data_table"

            if country.lower() == "uk":
                sku_col = "sku_uk"
            elif country.lower() == "us":
                sku_col = "sku_us"
            else:
                # fallback - you can choose sku_uk or sku_us, or just return empty
                sku_col = "sku_uk"

            available_columns = set(get_table_columns(conn, tbl))
            if "asin" not in available_columns or sku_col not in available_columns:
                return {}

            q = text(f"""
                SELECT "asin", "{sku_col}" AS sku
                FROM public.{tbl}
                WHERE "asin" IS NOT NULL
                  AND "{sku_col}" IS NOT NULL
            """)
            rows = conn.execute(q).fetchall()
            return {str(a).strip(): str(s).strip() for a, s in rows}

        # ---- build map and normalize df['sku'] (ASIN -> country SKU) ----
        df["sku"] = df["sku"].astype(str).str.strip()

        asin_map = asin_to_country_sku_map(conn, user_id, country)

        # only replace when sku looks like ASIN and mapping exists
        mask_asin = df["sku"].str.match(ASIN_RE, na=False)
        df.loc[mask_asin, "sku"] = df.loc[mask_asin, "sku"].map(asin_map).fillna(df.loc[mask_asin, "sku"])

        ASIN_RE = re.compile(r"^[A-Z0-9]{10}$")
        EAN_RE  = re.compile(r"^\d{12,14}$")  # UPC/EAN

        def id_to_country_sku_maps(conn, user_id: int, country: str):
            tbl = f"sku_{user_id}_data_table"
            sku_col = "sku_uk" if country.lower() == "uk" else "sku_us"

            available_columns = set(get_table_columns(conn, tbl))
            if sku_col not in available_columns:
                return {}, {}

            asin_expression = '"asin"' if "asin" in available_columns else "NULL::text"
            barcode_expression = '"product_barcode"' if "product_barcode" in available_columns else "NULL::text"
            q = text(f"""
                SELECT {asin_expression} AS asin,
                       "{sku_col}" AS sku,
                       {barcode_expression} AS product_barcode
                FROM public.{tbl}
                WHERE "{sku_col}" IS NOT NULL
            """)
            rows = conn.execute(q).fetchall()

            asin_map = {}
            barcode_map = {}
            for asin, sku, barcode in rows:
                if asin:
                    asin_map[str(asin).strip()] = str(sku).strip()
                if barcode:
                    barcode_map[str(barcode).strip()] = str(sku).strip()

            return asin_map, barcode_map

        df["sku"] = df["sku"].astype(str).str.strip()

        asin_map, barcode_map = id_to_country_sku_maps(conn, user_id, country)

        mask_asin = df["sku"].str.match(ASIN_RE, na=False)
        df.loc[mask_asin, "sku"] = df.loc[mask_asin, "sku"].map(asin_map).fillna(df.loc[mask_asin, "sku"])

        mask_barcode = df["sku"].str.match(EAN_RE, na=False)
        df.loc[mask_barcode, "sku"] = df.loc[mask_barcode, "sku"].map(barcode_map).fillna(df.loc[mask_barcode, "sku"])

        LOST_DESCRIPTIONS = {
            "REVERSAL_REIMBURSEMENT",
            "WAREHOUSE_LOST",
            "WAREHOUSE_DAMAGE",
            "MISSING_FROM_INBOUND",
            "MISSING_FROM_INBOUND_CLAWBACK",
            "COMPENSATED_CLAWBACK",
            "FREE_REPLACEMENT_REFUND_ITEMS",
        }



        lost_mask = desc_str.isin(LOST_DESCRIPTIONS)
        # Include account-level recoveries without a SKU in the period total.
        lost_transaction_total = float(pd.to_numeric(
            df.loc[lost_mask, "total"], errors="coerce"
        ).fillna(0.0).sum())

        lost_qty_df = (
            df.loc[lost_mask]
            .groupby("sku", as_index=False)["quantity"]
            .sum()
            .rename(columns={"quantity": "lost_quantity"})
        )
        lost_qty_df["lost_quantity"] = pd.to_numeric(lost_qty_df["lost_quantity"], errors="coerce").fillna(0).abs()

        lost_total_df = (
            df.loc[lost_mask]
            .groupby("sku", as_index=False)["total"]    
            .sum()
            .rename(columns={"total": "lost_total"})
        )
        lost_total_df["lost_total"] = pd.to_numeric(lost_total_df["lost_total"], errors="coerce").fillna(0)


        # ---------- BASE DF (exclude Refund + LOST rows from core metrics) ----------
        type_str_main = df.get("type", pd.Series("", index=df.index)).astype(str).str.strip()
        desc_str_main = df.get("description", pd.Series("", index=df.index)).astype(str).str.strip()


        is_refund = type_str_main.str.contains("refund", case=False, na=False)
        is_lost = desc_str_main.isin(LOST_DESCRIPTIONS)
        is_debt_recovery = type_str_main.str.strip().eq("DebtRecovery")

        df["sku"] = df["sku"].astype(str).str.strip()

        # Keep full data for TOTAL-only calculations like EPRFeeChargeback
        # because EPRFeeChargeback can come with sku = 0
        df_misc_source = df.copy()

        df = df[
            (df["sku"] != "0") &
            (df["sku"] != "") &
            (df["sku"].notna())
        ]

        # ✅ THEN create df_base
        df_base = df.loc[~is_refund & ~is_lost & ~is_debt_recovery].copy()


        
        # ------------------- END NEW LOGIC -------------------


        # ================= LEFTOUT OTHER TRANSACTION (TOTAL ONLY) =================

        desc_str = df.get("description", pd.Series("", index=df.index)).astype(str).str.strip()
        type_str2 = df.get("type", pd.Series("", index=df.index)).astype(str).str.strip()

        EXCLUDE_DESCRIPTIONS = {
            "Cost of Advertising",
            "Coupon Redemption Fee",
            "Deals",
            "Lightning Deal",
            "ProductAdsPayment",
            "CouponPerformanceEvent",
            "CouponParticipationEvent",
            "SellerDealComplete",
            "FBA Return Fee",
            "FBA Long-Term Storage Fee",
            "FBA storage fee",
            "Subscription",
            "FBADisposal",
            "FBAStorageBilling",
            "FBALongTermStorageBilling",
            "STARStorageBilling",
            "Order Payment",
            "REVERSAL_REIMBURSEMENT",
            "WAREHOUSE_LOST",
            "WAREHOUSE_DAMAGE",
            "MISSING_FROM_INBOUND",
            "Refund",
            "Disbursement",
            "DebtPayment",
            "INCORRECT_FEES_NON_ITEMIZED",
            "StorageReservationBilling",
            "MISSING_FROM_INBOUND_CLAWBACK",
            "COMPENSATED_CLAWBACK",
            "SellerPoweredCoupon",
            "VineCharge", "DealParticipationEvent",
            "DealPerformanceEvent",
            "FREE_REPLACEMENT_REFUND_ITEMS",
            
        }

        # ---------- misc transaction: SKU-wise + blank-SKU/0-SKU total ----------

        def _norm_misc_key(x):
            return re.sub(r"\s+", " ", str(x or "").strip()).casefold()

        misc_df = df_misc_source.copy()

        misc_df["sku"] = misc_df["sku"].fillna("").astype(str).str.strip()

        misc_df["desc_norm"] = misc_df.get(
            "description",
            pd.Series("", index=misc_df.index)
        ).fillna("").astype(str).str.strip()

        misc_df["type_norm"] = (
            misc_df.get("type", pd.Series("", index=misc_df.index))
            .fillna("")
            .astype(str)
            .str.strip()
            .str.lower()
        )

        misc_df["desc_key"] = misc_df["desc_norm"].map(_norm_misc_key)
        misc_df["type_key"] = misc_df["type_norm"].map(_norm_misc_key)

        misc_df["total"] = pd.to_numeric(
            misc_df.get("total", 0),
            errors="coerce"
        ).fillna(0.0)

        EXCLUDE_TYPES = {
            "Transfer",
            "Refund",
        }

        exclude_desc_keys = {_norm_misc_key(x) for x in EXCLUDE_DESCRIPTIONS}
        exclude_type_keys = {_norm_misc_key(x) for x in EXCLUDE_TYPES}

        leftout_mask = (
            ~misc_df["desc_key"].isin(exclude_desc_keys)
            & ~misc_df["desc_key"].str.contains("starstoragebilling", case=False, regex=False, na=False)
            & ~misc_df["type_key"].isin(exclude_type_keys)
        )

        # Logic 1: TOTAL misc_transaction
        # Includes rows with SKU and rows without SKU.
        # TOTAL misc must use the unfiltered source so account-level rows such as
        # EPRFeeChargeback (often sku=0) are not lost after SKU filtering.
        # Drop exact duplicates first because Amazon can return the same service-fee
        # event more than once in the payload.
        misc_total_rows = misc_df.loc[leftout_mask].copy()
        misc_dedupe_cols = [
            c for c in [
                "date_time", "settlement_id", "type", "order_id", "sku",
                "description", "quantity", "total"
            ] if c in misc_total_rows.columns
        ]
        if misc_dedupe_cols:
            misc_total_rows = misc_total_rows.drop_duplicates(subset=misc_dedupe_cols, keep="first")

        misc_transaction_total = (
            pd.to_numeric(misc_total_rows.get("total", 0.0), errors="coerce")
            .fillna(0.0)
            .sum()
        )

        # Logic 2: SKU-wise misc_transaction
        # Only rows with SKU can merge into SKU table.
        tmp_misc = misc_df.loc[
            leftout_mask
            & misc_df["sku"].notna()
            & (misc_df["sku"] != "")
            & (misc_df["sku"] != "0")
            & (misc_df["sku"].str.lower() != "none"),
            ["sku", "total"]
        ].copy()

        misc_transaction_df = (
            tmp_misc.groupby("sku", as_index=False)["total"]
            .sum()
            .rename(columns={"total": "misc_transaction"})
        )

        misc_transaction_df["misc_transaction"] = pd.to_numeric(
            misc_transaction_df["misc_transaction"],
            errors="coerce"
        ).fillna(0.0)

        # ---------------------------------------------------------------------
        # Centralized platform fee & advertising using helpers
        # ---------------------------------------------------------------------
        platform_total, platform_by_sku, _ = uk_platform_fee(df)
        advertising_total_all, advertising_by_sku, _ = uk_advertising(df)

        # SKU cleaning
        df = df[df["sku"].astype(str).str.strip() != "0"]
        df = df[df["sku"].notna() & (df["sku"].astype(str).str.strip() != "")]

        # ============================================================
        # NEW (TOP): Refund-only Sales + Non-refund Net Tax + Non-refund Digital Tax (SKU-wise)
        # ============================================================

        # make sure type/sku string
        df["sku"] = df["sku"].astype(str).str.strip()
        df["type"] = df.get("type", "").astype(str).str.strip()

        refund_mask = df["type"].str.contains("refund", case=False, na=False)
        df_refund = df.loc[refund_mask].copy()
        df_non_refund = df.loc[~refund_mask].copy()

        # ---------- 1) newrefundsales (refund keyword rows only) ----------
        refund_sales_cols = ["product_sales"]
        for c in refund_sales_cols:
            if c not in df_refund.columns:
                df_refund[c] = 0.0

        newrefundsales_df = (
            df_refund.groupby("sku", as_index=False)[refund_sales_cols].sum()
        )

        newrefundsales_df["newrefundsales"] = (
            pd.to_numeric(newrefundsales_df["product_sales"], errors="coerce")
            .fillna(0.0)
            .abs()
        )

        newrefundsales_df["newrefundsales"] = newrefundsales_df["newrefundsales"].apply(
            lambda x: 0.0 if abs(x) < 1e-6 else x
        )

        # newrefundsales_df = newrefundsales_df[["sku", "newrefundsales"]]
        # final name should be refund_sales (same as tables)
        newrefundsales_df = newrefundsales_df[["sku", "newrefundsales"]].rename(
            columns={"newrefundsales": "refund_sales"}
        )

        # ============================================================
        # FIXED: Refund-only Sales + Net Tax (SKU-wise) with breakup prints
        # ============================================================

        # make sure sku/type are strings
        df["sku"] = df["sku"].astype(str).str.strip()
        df["type"] = df.get("type", "").astype(str).str.strip()

        refund_mask = df["type"].str.contains("refund", case=False, na=False)
        df_refund = df.loc[refund_mask].copy()
        df_non_refund = df.loc[~refund_mask].copy()


        refund_fees = (
            df_refund.groupby("sku", as_index=False)["selling_fees"]
            .sum()
            .rename(columns={"selling_fees": "refund_selling_fees"})
        )
        refund_fees.rename(columns={"selling_fees": "refund_selling_fees"}, inplace=True)
        refund_fees["sku"] = refund_fees["sku"].astype(str).str.strip()
        df["sku"] = df["sku"].astype(str).str.strip()

        df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").fillna(0)

        # return_quantity = sum(quantity) where type == "Refund" (SKU wise)
        return_qty_df = (
            df_refund.groupby("sku", as_index=False)["quantity"]
            .sum()
            .rename(columns={"quantity": "return_quantity"})
        )

        # refunds should be treated as positive units (safe)
        return_qty_df["return_quantity"] = (
            pd.to_numeric(return_qty_df["return_quantity"], errors="coerce")
            .fillna(0)
            .abs()
        )

        # ---------------- TOTAL QTY (per SKU) ----------------
        quantity_df = (
            df.loc[df["type"].str.strip().str.casefold().isin(["order", "shipment"])]
            .groupby("sku", as_index=False)["quantity"]
            .sum()
            .rename(columns={"quantity": "quantity"})
        )

        # Returns and inventory adjustments are not sold units. The report
        # subtracts return_quantity once when calculating total_quantity.



        type_str_main = df.get("type", pd.Series("", index=df.index)).astype(str).str.strip()
        desc_str_main = df.get("description", pd.Series("", index=df.index)).astype(str).str.strip()



        sku_grouped = df_base.groupby('sku').agg({
            "price_in_gbp": "mean",
            "product_sales": "sum",
            "promotional_rebates": "sum",
            "promotional_rebates_tax": "sum",
            "product_sales_tax": "sum",
            "selling_fees": "sum",
            "fba_fees": "sum",
            "other": "sum",
            "answer": "sum",
            "difference": "sum",
            "marketplace_facilitator_tax": "sum",
            "shipping_credits_tax": "sum",
            "giftwrap_credits_tax": "sum",
            "postage_credits": "sum",
            "gift_wrap_credits": "sum",
            "cost_of_unit_sold": "sum",
            "total": "sum",
            "other_transaction_fees": "sum",
            "product_name": "first",
            "errorstatus": "first",
            **({"shipping_credits": "sum"} if "shipping_credits" in df_base.columns else {}),
            **({"shipment_charges": "sum"} if "shipment_charges" in df_base.columns else {}),
            **({"ads_impressions": "sum"} if "ads_impressions" in df_base.columns else {}),
            **({"ads_clicks": "sum"} if "ads_clicks" in df_base.columns else {}),
            **({"ads_spend_raw": "sum"} if "ads_spend_raw" in df_base.columns else {}),
            **({"ads_sale_units": "sum"} if "ads_sale_units" in df_base.columns else {}),
            **({"ads_sale_amount": "sum"} if "ads_sale_amount" in df_base.columns else {}),
            **({"sp_ads_sales": "sum"} if "sp_ads_sales" in df_base.columns else {}),
            **({"sd_ads_sales": "sum"} if "sd_ads_sales" in df_base.columns else {}),
            **({"sb_ads_sales": "sum"} if "sb_ads_sales" in df_base.columns else {}),
            **({"product_spend": "sum"} if "product_spend" in df_base.columns else {}),
            **({"display_spend": "sum"} if "display_spend" in df_base.columns else {}),
            **({"brand_spend": "sum"} if "brand_spend" in df_base.columns else {}),
            **({"ad_type": "first"} if "ad_type" in df_base.columns else {}),
        }).reset_index()

        # --- ensure LOST-only SKUs also appear in sku_grouped (so merges can attach lost_total) ---
        all_skus = pd.Index(
            pd.concat([
                df_base["sku"].astype(str).str.strip(),
                lost_total_df["sku"].astype(str).str.strip()
            ], ignore_index=True).dropna().unique()
        )

        sku_grouped["sku"] = sku_grouped["sku"].astype(str).str.strip()

        missing_skus = [s for s in all_skus if s not in set(sku_grouped["sku"])]

        if missing_skus:
            # Create rows with zero metrics for SKUs that exist only in LOST rows
            filler = pd.DataFrame({"sku": missing_skus})

            # optional: bring product_name/errorstatus from df if available
            if "product_name" in df.columns:
                name_map = (
                    df.loc[df["sku"].astype(str).str.strip().isin(missing_skus), ["sku", "product_name"]]
                    .drop_duplicates(subset=["sku"])
                )
                name_map["sku"] = name_map["sku"].astype(str).str.strip()
                filler = filler.merge(name_map, on="sku", how="left")
            else:
                filler["product_name"] = ""

            if "errorstatus" in df.columns:
                err_map = (
                    df.loc[df["sku"].astype(str).str.strip().isin(missing_skus), ["sku", "errorstatus"]]
                    .drop_duplicates(subset=["sku"])
                )
                err_map["sku"] = err_map["sku"].astype(str).str.strip()
                filler = filler.merge(err_map, on="sku", how="left")
            else:
                filler["errorstatus"] = ""

            # add the numeric columns that later code expects (set to 0)
            for col in [
                "price_in_gbp","product_sales","promotional_rebates","promotional_rebates_tax",
                "product_sales_tax","selling_fees","fba_fees","other","answer","difference",
                "marketplace_facilitator_tax","shipping_credits_tax","giftwrap_credits_tax",
                "postage_credits","gift_wrap_credits","cost_of_unit_sold","total",
                "other_transaction_fees"
            ]:
                if col not in filler.columns:
                    filler[col] = 0.0

            sku_grouped = pd.concat([sku_grouped, filler], ignore_index=True, sort=False)

        # now merge lost_total_df as you already do


        # make sure sku/type are strings
        df["sku"]  = df["sku"].astype(str).str.strip()
        df["type"] = df.get("type", "").astype(str).str.strip()

        refund_mask = df["type"].str.contains("refund", case=False, na=False)

        df_refund = df.loc[refund_mask].copy()
        df_non_refund = df.loc[~refund_mask].copy()

        # ---------------- merge TOP computed columns into sku_grouped ----------------
        sku_grouped["sku"] = sku_grouped["sku"].astype(str).str.strip()

        # 1) newrefundsales
        sku_grouped = sku_grouped.merge(newrefundsales_df, on="sku", how="left")
        sku_grouped["refund_sales"] = pd.to_numeric(sku_grouped.get("refund_sales", 0), errors="coerce").fillna(0.0)
        sku_grouped = sku_grouped.merge(lost_total_df, on="sku", how="left")
        sku_grouped["lost_total"] = pd.to_numeric(sku_grouped["lost_total"], errors="coerce").fillna(0)
        sku_grouped = sku_grouped.merge(df_prev, on="sku", how="left").fillna(0)
        sku_grouped["sku"] = sku_grouped["sku"].astype(str).str.strip()
        sku_grouped = sku_grouped.merge(refund_fees, on="sku", how="left")
        sku_grouped = sku_grouped.merge(misc_transaction_df, on="sku", how="left")

        sku_grouped["misc_transaction"] = pd.to_numeric(
            sku_grouped.get("misc_transaction", 0),
            errors="coerce"
        ).fillna(0.0).abs()

        sku_grouped = sku_grouped.merge(short_term_storage_fee_df, on="sku", how="left")
        sku_grouped = sku_grouped.merge(long_term_storage_fee_df, on="sku", how="left")
        sku_grouped = sku_grouped.merge(awd_storage_fee_df, on="sku", how="left")
        sku_grouped = sku_grouped.merge(fba_disposal_df, on="sku", how="left")

        for col in ["short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee", "fba_disposal"]:
            sku_grouped[col] = pd.to_numeric(
                sku_grouped.get(col, 0),
                errors="coerce"
            ).fillna(0.0).abs()

        # Merge the filtered quantity data
        sku_grouped = sku_grouped.merge(quantity_df, on="sku", how="left")

        # Merge return_quantity
        sku_grouped = sku_grouped.merge(return_qty_df, on="sku", how="left")
        sku_grouped["return_quantity"] = pd.to_numeric(sku_grouped["return_quantity"], errors="coerce").fillna(0).astype(int)

      
        sku_grouped["total_quantity"] = (
            pd.to_numeric(sku_grouped["quantity"], errors="coerce").fillna(0).astype(int)
            - sku_grouped["return_quantity"]
        ).astype(int)

        # ✅ FINAL COGS = price_in_gbp * total_quantity
        sku_grouped["price_in_gbp"] = pd.to_numeric(sku_grouped.get("price_in_gbp", 0), errors="coerce").fillna(0.0)
        sku_grouped["total_quantity"] = pd.to_numeric(sku_grouped.get("total_quantity", 0), errors="coerce").fillna(0).astype(int)

        sku_grouped["cost_of_unit_sold"] = sku_grouped["price_in_gbp"] * sku_grouped["total_quantity"]



        # The refund selection above has already removed repeated releases.
        # Net signed refund fee credits against order costs, not their magnitudes.
        fees_by_sku = us_monthly_net_fee_components(df, df_refund)
        net_fees = fees_by_sku.set_index("sku")
        for fee_column in ["selling_fees", "fba_fees"]:
            sku_grouped[fee_column] = sku_grouped["sku"].map(net_fees[fee_column]).fillna(0.0)
        sku_grouped["refund_selling_fees"] = pd.to_numeric(
            sku_grouped.get("refund_selling_fees", 0.0), errors="coerce"
        ).fillna(0.0)
        fees_by_sku["__metric__"] = fees_by_sku["selling_fees"].abs() + fees_by_sku["fba_fees"].abs()
        fee_total = float(fees_by_sku["__metric__"].sum())

        # ---------------------------------------------------------------------
        # SHARED UK formulas for Net Sales / Net Taxes / net_credits / Fees / Profit
        # ---------------------------------------------------------------------
        
        # sales_total, sales_by_sku, _ = us_sales(df)
        # fee_total,   fees_by_sku,  _ = uk_amazon_fee(df_base)

        sales_total, sales_by_sku, _ = us_sales(
            df,
            country=country,
        )

        # TAX ONLY (needed everywhere later)
        df_tax = df_base.copy()
        df_tax["type"] = df_tax.get("type", "").astype(str)
        df_tax = df_tax.loc[~df_tax["type"].str.contains("refund", case=False, na=False)].copy()

        tax_total, tax_by_sku, tax_parts = us_tax(df, country=country)

        if not tax_by_sku.empty:
            sku_grouped = sku_grouped.merge(
                tax_by_sku[["sku", "__metric__"]].rename(columns={"__metric__": "net_taxes"}),
                on="sku", how="left"
            )
        else:
            sku_grouped["net_taxes"] = 0.0

        sku_grouped["net_taxes"] = pd.to_numeric(
            sku_grouped.get("net_taxes", 0.0),
            errors="coerce"
        ).fillna(0.0).abs()

        sku_grouped["sales_tax_refund"] = 0.0

        sku_grouped["sales_tax_refund"] = pd.to_numeric(
            sku_grouped["sales_tax_refund"], errors="coerce"
        ).fillna(0) * 0.5

        
        sku_grouped["sales_credit_refund"] = 0.0

        # refund_rebate = promotional_rebates for Refund rows sku wise
        refund_rebate_df = (
            df_refund.groupby("sku", as_index=False)["promotional_rebates"]
            .sum()
            .rename(columns={"promotional_rebates": "refund_rebate"})
        ) if not df_refund.empty else pd.DataFrame(columns=["sku", "refund_rebate"])

        sku_grouped = sku_grouped.merge(refund_rebate_df, on="sku", how="left")
        sku_grouped["refund_rebate"] = pd.to_numeric(sku_grouped["refund_rebate"], errors="coerce").fillna(0.0)
        # Merge shared results into the working table with your expected column names
        if not sales_by_sku.empty:
            sales_merge = sales_by_sku[[
                "sku", "__metric__", "gross_sales", "refund_sales", "promotional_rebates"
            ]].copy()
            sales_merge = sales_merge.rename(columns={"__metric__": "Net Sales"})
            for _drop in ["Net Sales", "gross_sales", "refund_sales", "promotional_rebates"]:
                if _drop in sku_grouped.columns:
                    sku_grouped = sku_grouped.drop(columns=[_drop])
            sku_grouped = sku_grouped.merge(sales_merge, on="sku", how="left")
        else:
            sku_grouped["Net Sales"] = 0.0
            sku_grouped["gross_sales"] = 0.0
            sku_grouped["refund_sales"] = 0.0
            sku_grouped["promotional_rebates"] = 0.0

        for _c in [
            "product_sales", "product_sales_tax",
            "postage_credits", "gift_wrap_credits",
            "shipping_credits_tax", "giftwrap_credits_tax",
            "promotional_rebates", "promotional_rebates_tax"
        ]:
            if _c not in sku_grouped.columns:
                sku_grouped[_c] = 0.0

        # gross_sales/refund_sales/promotional_rebates now come from us_sales().


        for _col in [ "sales_tax_refund", "sales_credit_refund", "refund_rebate", "gross_sales"]:
            sku_grouped[_col] = pd.to_numeric(sku_grouped[_col], errors="coerce").fillna(0.0)

        credits_total, credits_by_sku, credit_parts = us_credits(df, country=country)

        if not credits_by_sku.empty:
            sku_grouped = sku_grouped.merge(
                credits_by_sku[["sku", "__metric__"]]
                .rename(columns={"__metric__": "net_credits"}),
                on="sku",
                how="left"
            )
        else:
            sku_grouped["net_credits"] = 0.0

        sku_grouped["net_credits"] = pd.to_numeric(
            sku_grouped.get("net_credits", 0),
            errors="coerce"
        ).fillna(0.0)

        # ============================================================
        # 🔥 FINAL PROFIT (REPLACES uk_profit COMPLETELY)
        # ============================================================

        sales_total   = float(sales_total)
        fee_total     = float(fee_total)
        tax_total     = abs(float(tax_total))
        credits_total = float(credits_total)

        # COGS already computed earlier:
        # sku_grouped["cost_of_unit_sold"] = price_in_gbp * total_quantity
        cogs_total = float(
            pd.to_numeric(sku_grouped["cost_of_unit_sold"], errors="coerce")
            .fillna(0.0)
            .sum()
        )

        uk_profit_final = (
            sales_total
            - fee_total
            - tax_total
            + credits_total
            - cogs_total
        )

        if not fees_by_sku.empty:
            sku_grouped = sku_grouped.merge(
                fees_by_sku[["sku", "__metric__"]].rename(columns={"__metric__": "amazon_fee"}),
                on="sku", how="left"
            )
        else:
            sku_grouped["amazon_fee"] = 0.0


        # NEW: merge centralized platform/ad per-SKU into sku_grouped
        if not platform_by_sku.empty:
            sku_grouped = sku_grouped.merge(
                platform_by_sku[["sku", "__metric__"]].rename(columns={"__metric__": "platform_fee"}),
                on="sku", how="left"
            )
        else:
            sku_grouped["platform_fee"] = 0.0

        # ✅ platform_fee = platform_fee + lost_total (SKU-wise)
        sku_grouped["platform_fee"] = pd.to_numeric(sku_grouped.get("platform_fee", 0), errors="coerce").fillna(0.0)
        sku_grouped["lost_total"]   = pd.to_numeric(sku_grouped.get("lost_total", 0), errors="coerce").fillna(0.0)

        if not advertising_by_sku.empty:
            sku_grouped = sku_grouped.merge(
                advertising_by_sku[["sku", "__metric__"]].rename(
                    columns={"__metric__": "advertising_total"}
                ),
                on="sku",
                how="left"
            )

        sku_grouped["advertising_total"] = pd.to_numeric(
            sku_grouped.get("advertising_total", 0),
            errors="coerce"
        ).fillna(0.0)

        for _col in ["Net Sales", "net_credits", "amazon_fee",  "platform_fee", "advertising_total"]:
            if _col in sku_grouped.columns:
                sku_grouped[_col] = pd.to_numeric(sku_grouped[_col], errors="coerce").fillna(0.0)

        # total_product_sales = sku_grouped["product_sales"].sum()
        total_product_sales = (
            sku_grouped["product_sales"].sum()
            + sku_grouped["product_sales_tax"].sum()
            + sku_grouped["postage_credits"].sum()
            + sku_grouped["shipping_credits_tax"].sum()
            + sku_grouped["gift_wrap_credits"].sum()
            + sku_grouped["promotional_rebates"].sum()
            + sku_grouped["promotional_rebates_tax"].sum()
        )

        sku_grouped["asp"] = (
            sku_grouped["Net Sales"] / sku_grouped["total_quantity"]
        ).replace([float("inf"), -float("inf")], 0).fillna(0)
        sku_grouped["previous_text_credit_change"] = ((sku_grouped["previous_net_taxes"] - sku_grouped["previous_net_credits"]) / sku_grouped["previous_quantity"]).replace([float('inf'), -float('inf')], 0).fillna(0)
        sku_grouped["month"] = month
        sku_grouped["year"] = year
        sku_grouped["country"] = country
        # misc_transaction can be SKU-wise if SKU exists; blank-SKU values stay only in TOTAL
        if "misc_transaction" not in sku_grouped.columns:
            sku_grouped["misc_transaction"] = 0.0

        sku_grouped["misc_transaction"] = pd.to_numeric(
            sku_grouped["misc_transaction"],
            errors="coerce"
        ).fillna(0.0).abs()
        # these will already be merged; keep initialization for schema safety (won't hurt)
        sku_grouped["platform_fee"] = sku_grouped.get("platform_fee", 0).fillna(0)
        sku_grouped["rembursement_fee"] = 0
        sku_grouped["debt_payment"] = 0.0
        sku_grouped["disbursement"] = 0.0
        # advertising_total merged above; ensure present
        if "advertising_total" in sku_grouped.columns:
            sku_grouped["advertising_total"] = pd.to_numeric(
                sku_grouped["advertising_total"], errors="coerce"
            ).fillna(0.0)
        sku_grouped["reimbursement_vs_sales"] = 0
        sku_grouped["cm2_profit"] = 0
        sku_grouped["cm2_margins"] = 0
        sku_grouped["acos"] = 0
        sku_grouped["rembursment_vs_cm2_margins"] = 0
        sku_grouped["visible_ads"] = 0.0
        sku_grouped["dealsvouchar_ads"] = 0.0
        sku_grouped["platformfeenew"] = 0.0
        for col in ["short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee", "fba_disposal"]:
            if col not in sku_grouped.columns:
                sku_grouped[col] = 0.0
            sku_grouped[col] = pd.to_numeric(sku_grouped[col], errors="coerce").fillna(0.0).abs()
        sku_grouped["platform_fee_inventory_storage"] = (
            sku_grouped["short_term_storage_fee"] + sku_grouped["long_term_storage_fee"] + sku_grouped["awd_storage_fee"]
        )

        # Ensure the two columns exist even if missing in source
        for _col in ("shipping_credits", "shipment_charges"):
            if _col not in sku_grouped.columns:
                sku_grouped[_col] = 0.0

        # Sales % and growth
        sku_grouped["sales_percentage"] = ((sku_grouped["Net Sales"] - sku_grouped["previous_net_sales"]) / sku_grouped["previous_net_sales"]) * 100
        sku_grouped["sales_percentage"] = sku_grouped["sales_percentage"].replace([float('inf'), -float('inf')], 0).fillna(0)
        sku_grouped["sales_growth"] = np.select(
            [
                sku_grouped["sales_percentage"] >= 5,
                sku_grouped["sales_percentage"] > 0.5,
                sku_grouped["sales_percentage"] < -0.5
            ],
            ["High Growth", "Low Growth", "Negative Growth"],
            default="No Growth"
        )

        sku_grouped["user_id"] = user_id
        total_amazon_fee = sku_grouped["amazon_fee"].sum()

        # Totals
        total_sales = abs(sku_grouped["Net Sales"].sum())

        # ---- postage_credit_tax column fallback
        postage_credit_tax_col = "postage_credits_tax" if "postage_credits_tax" in sku_grouped.columns else "shipping_credits_tax"
        if postage_credit_tax_col not in sku_grouped.columns:
            sku_grouped[postage_credit_tax_col] = 0.0

        # ---- ensure non-refund base cols exist
        for _c in ["product_sales_tax", "promotional_rebates_tax", "marketplace_facilitator_tax"]:
            if _c not in sku_grouped.columns:
                sku_grouped[_c] = 0.0
            sku_grouped[_c] = pd.to_numeric(sku_grouped[_c], errors="coerce").fillna(0.0)

        # ---- ensure refund cols exist
        for _c in ["sales_tax_refund", "refund_rebate"]:
            if _c not in sku_grouped.columns:
                sku_grouped[_c] = 0.0
            sku_grouped[_c] = pd.to_numeric(sku_grouped[_c], errors="coerce").fillna(0.0)


        for col in [
            "product_sales_tax",
            "postage_credits",
            "gift_wrap_credits",
            "giftwrap_credits_tax",
            "promotional_rebates_tax"
        ]:
            if col not in sku_grouped.columns:
                sku_grouped[col] = 0.0

        # US-aligned Taxes & Credits calculation
        sku_grouped["tex_and_credits"] = (
            pd.to_numeric(sku_grouped.get("net_taxes", 0.0), errors="coerce").fillna(0.0).abs()
            + pd.to_numeric(sku_grouped.get("net_credits", 0.0), errors="coerce").fillna(0.0)
            + pd.to_numeric(sku_grouped.get("misc_transaction", 0.0), errors="coerce").fillna(0.0).abs()
        )


        # ---------------- PROFIT (FINAL, SKU-WISE) ----------------

        for col in ["Net Sales", "amazon_fee", "net_taxes", "net_credits", "cost_of_unit_sold"]:
            if col not in sku_grouped.columns:
                sku_grouped[col] = 0.0
            sku_grouped[col] = pd.to_numeric(sku_grouped[col], errors="coerce").fillna(0.0)

        # US-aligned profit formula
        sku_grouped["profit"] = (
            sku_grouped["Net Sales"]
            - sku_grouped["cost_of_unit_sold"].abs()
            - sku_grouped["amazon_fee"].abs()
            - sku_grouped["net_taxes"].abs()
            + sku_grouped["net_credits"]
            + pd.to_numeric(sku_grouped.get("misc_transaction", 0.0), errors="coerce").fillna(0.0).abs()
        )
        # for col in ["Net Sales", "amazon_fee", "net_taxes", "net_credits", "cost_of_unit_sold"]:
        #     if col not in sku_grouped.columns:
        #         sku_grouped[col] = 0.0
        #     sku_grouped[col] = pd.to_numeric(sku_grouped[col], errors="coerce").fillna(0.0)

        # sku_grouped["profit"] = (
        #     sku_grouped["Net Sales"]
        #     - sku_grouped["amazon_fee"]
        #     - sku_grouped["net_taxes"]
        #     + sku_grouped["net_credits"]
        #     - sku_grouped["cost_of_unit_sold"]
        # )
        sku_grouped, ads_table_applied = merge_monthly_ads_into_sku_grouped(
            conn, sku_grouped, user_id, country, month, year
        )
        ads_account_brand_spend = float(sku_grouped.attrs.get("account_brand_spend", 0.0) or 0.0)
        ads_account_sb_ads_sales = float(sku_grouped.attrs.get("account_sb_ads_sales", 0.0) or 0.0)
        total_profit = abs(sku_grouped["profit"].sum())
        total_Previous_profit = abs(sku_grouped["previous_profit"].sum())
        total_Previous_sales = abs(sku_grouped["previous_net_sales"].sum())

        sku_grouped["sales_mix"] = (sku_grouped["Net Sales"] / total_sales) * 100
        sku_grouped["sales_mix"] = sku_grouped["sales_mix"].replace([float('inf'), -float('inf')], 0).fillna(0)

        sku_grouped["profit_mix"] = (sku_grouped["profit"] / total_profit) * 100
        sku_grouped["profit_mix"] = sku_grouped["profit_mix"].replace([float('inf'), -float('inf')], 0).fillna(0)

        total_profit_final = sku_grouped["profit"].sum()

        sku_grouped["profit%"] = (sku_grouped["profit"] / sku_grouped["Net Sales"]) * 100
        sku_grouped["profit%"] = sku_grouped["profit%"].replace([float('inf'), -float('inf')], 0).fillna(0)

        sku_grouped["unit_wise_profitability"] = (sku_grouped["profit"] / sku_grouped["quantity"]).replace([float("inf"), -float("inf")], 0).fillna(0)

        sku_grouped["month"] = month
        sku_grouped["year"] = year
        sku_grouped["country"] = country

        # Ensure integer quantities for DB
        sku_grouped["quantity"] = pd.to_numeric(sku_grouped["quantity"], errors="coerce").fillna(0).astype(int)
        sku_grouped["previous_quantity"] = pd.to_numeric(sku_grouped["previous_quantity"], errors="coerce").fillna(0).astype(int)
        total_cous = abs(sku_grouped["cost_of_unit_sold"].sum())

        # === EXPENSE BREAKDOWN ===
        total_net_credits = abs(sku_grouped["net_credits"].sum())
        total_net_taxes = sku_grouped["net_taxes"].abs().sum()
        total_fba_fees = abs(sku_grouped["fba_fees"].sum())
        total_selling_fees = abs(sku_grouped["selling_fees"].sum())
        total_cost = abs(sku_grouped["cost_of_unit_sold"].sum())
        # use centralized totals
        total_advertising = abs(float(visible_ads_total)) + abs(float(dealsvouchar_ads_total))
        total_platform = abs(platform_total)

        total_expense = round(
            total_amazon_fee
            + abs(platformfeenew_total)
            + abs(platform_fee_inventory_storage_total),
            2
        )

        # Additional Metrics (FIXED platform fee)
        advertising_total = abs(float(visible_ads_total)) + abs(float(dealsvouchar_ads_total))
        if ads_table_applied:
            advertising_total = abs(pd.to_numeric(sku_grouped["advertising_total"], errors="coerce").fillna(0.0).sum())
            total_advertising = advertising_total

        lost_total_amount = lost_transaction_total

        # ✅ platform fee should be only your breakup totals (NOT uk_platform_fee helper total)
        # Signed value matching frontend signs:
        # storage fees (-), lost reimbursement (+), misc (+), other platform fees (-)
        platform_fee_fixed_total = round(
            -abs(float(short_term_storage_fee_total))
            - abs(float(long_term_storage_fee_total))
            - abs(float(awd_storage_fee_total))
            - abs(float(fba_disposal_total))
            + abs(float(lost_total_amount))
            + abs(float(misc_transaction_total))
            - abs(float(platformfeenew_total)),
            2
        )

        reimbursement_vs_sales = abs((rembursement_fee / total_sales) * 100) if total_sales != 0 else 0

        cm2_profit = calculate_uk_cm2_profit(
            total_profit,
            advertising_total,
            platform_fee_fixed_total,
        )
        total_cm2_profit = cm2_profit
        cm2_margins = (total_cm2_profit / total_sales) * 100 if total_sales != 0 else 0
        acos = (advertising_total / total_sales) * 100 if total_sales != 0 else 0
        rembursment_vs_cm2_margins = (
            abs(rembursement_fee / total_cm2_profit) * 100
            if total_cm2_profit else 0
        )

        # ------------------ FIXED TOTAL ROW BUILD (DEDUP + UNIQUE COLUMNS) ------------------
        extra_cols_for_total = [
            "Net Sales", "net_taxes", "net_credits", "profit", "amazon_fee",
            "sales_mix", "previous_sales_mix", "sales_mix_percentage",
            "profit_mix", "previous_profit_mix",
            "unit_sales_analysis", "unit_asp_analysis", "amazon_fee_increase",
            "cross_check_analysis", "text_credit_increase", "final_total_analysis",
            "positive_action", "negative_action", "cross_check_analysis_backup",
            "total_analysis", "shipping_credits", "shipment_charges", "return_quantity",
            "total_quantity",
            "refund_sales",
            "gross_sales",
            "sales_tax_refund",
            "sales_credit_refund",
            "refund_rebate",
            "lost_total",
            "misc_transaction",
            "promotional_rebates_percentage",
            "promotional_rebates_percentage",
            "visible_ads",
            "dealsvouchar_ads",
            "platformfeenew",
            "platform_fee_inventory_storage",
            "short_term_storage_fee",
            "long_term_storage_fee",
            "awd_storage_fee",
            "fba_disposal",
            "tex_and_credits",
            "cm2_profit_percentage",
        ]

        cols_for_sum = list(dict.fromkeys(numeric_columns + extra_cols_for_total))
        cols_for_sum = [c for c in cols_for_sum if c in sku_grouped.columns]

        sum_row = sku_grouped[cols_for_sum].sum(numeric_only=True)
        sum_row["lost_total"] = lost_transaction_total
        if "quantity" not in sum_row.index and "quantity" in sku_grouped.columns:
            sum_row["quantity"] = sku_grouped["quantity"].sum()
        if "previous_quantity" not in sum_row.index and "previous_quantity" in sku_grouped.columns:
            sum_row["previous_quantity"] = sku_grouped["previous_quantity"].sum()

        sum_row["sku"] = "TOTAL"
        sum_row["month"] = month
        sum_row["country"] = country
        sum_row["year"] = year
        sum_row["product_name"] = "TOTAL"

        # Keep the signed account-level misc value temporarily for TOTAL profit.
        # Example: EPRFeeChargeback in May 2026 = -60.67.
        # Profit intentionally uses abs(misc_transaction), so -60.67 contributes +60.67.
        sum_row["misc_transaction"] = float(misc_transaction_total)

        # Recompute TOTAL profit using the same US formula rather than summing SKU percentages/derived values.
        sum_row["profit"] = (
            float(sum_row.get("Net Sales", 0) or 0)
            - abs(float(sum_row.get("cost_of_unit_sold", 0) or 0))
            - abs(float(sum_row.get("amazon_fee", 0) or 0))
            - abs(float(sum_row.get("net_taxes", 0) or 0))
            + float(sum_row.get("net_credits", 0) or 0)
            + abs(float(sum_row.get("misc_transaction", 0) or 0))
        )
        sum_row["profit%"] = (sum_row.get("profit", 0) / sum_row.get("Net Sales", 0)) * 100 if sum_row.get("Net Sales", 0) != 0 else 0

        if "net_taxes" in sku_grouped.columns:
            sum_row["net_taxes"] = pd.to_numeric(
                sku_grouped["net_taxes"],
                errors="coerce",
            ).fillna(0).abs().sum()

        # ---------- FIX TOTAL promotional_rebates_percentage ----------
        total_ns = float(sum_row.get("Net Sales", 0) or 0)
        total_pr = float(sum_row.get("promotional_rebates", 0) or 0)

        sum_row["promotional_rebates_percentage"] = (total_pr / total_ns) * 100 if total_ns != 0 else 0.0
        lost_total_total = float(sum_row.get("lost_total", 0) or 0)  
        sum_row["platform_fee"] = round(
            -abs(float(short_term_storage_fee_total))
            - abs(float(long_term_storage_fee_total))
            - abs(float(awd_storage_fee_total))
            - abs(float(fba_disposal_total))
            + abs(float(lost_total_total))
            + abs(float(misc_transaction_total))
            - abs(float(platformfeenew_total)),
            2
        )
        sum_row["rembursement_fee"] = abs(rembursement_fee) 
        sum_row["debt_payment"] = abs(float(debt_payment_total))
        sum_row["disbursement"] = abs(float(disbursement_total))
        sum_row["advertising_total"]= abs(advertising_total)
        sum_row["reimbursement_vs_sales"]= abs(reimbursement_vs_sales)
        # Keep report-level CM2 in the explicit total columns as well. The
        # product rows intentionally have CM2 = 0; only the TOTAL row carries
        # account-level charges and therefore the complete monthly CM2.
        sum_row["cm2_profit"] = cm2_profit
        sum_row["total_cm2_profit"] = total_cm2_profit
        sum_row["total_cm2_margins"] = abs(cm2_margins)
        # TOTAL-only safety (after the report-level CM2 values are set).
        ns_total = float(sum_row.get("Net Sales", 0) or 0)
        sum_row["cm2_profit_percentage"] = (
            (float(total_cm2_profit) / ns_total) * 100 if ns_total != 0 else 0.0
        )
        sum_row["cm2_margins"] = abs(cm2_margins)
        sum_row["acos"] = abs(acos)
        tacos_ads_spend = abs(float(advertising_total or 0.0))
        tacos_cost_of_advertisement = abs(float(visible_ads_total or 0.0)) + abs(float(dealsvouchar_ads_total or 0.0))
        tacos_total_ads = tacos_ads_spend + tacos_cost_of_advertisement
        if "ads_spend" in sum_row.index:
            sum_row["ads_spend"] = tacos_ads_spend
        sum_row["total_ads"] = tacos_total_ads
        sum_row["tacos_total_advertising_cost_of_sale"] = (
            (tacos_total_ads / float(total_sales or 0.0)) * 100
            if float(total_sales or 0.0) != 0
            else 0.0
        )
        sum_row["rembursment_vs_cm2_margins"] = (
            abs(float(rembursement_fee) / float(total_cm2_profit)) * 100
            if total_cm2_profit else 0.0
        )
        sum_row["previous_net_sales"]= a
        sum_row["previous_net_credits"]= b
        sum_row["previous_platform_fee"]= c
        sum_row["previous_rembursement_fee"]= d
        sum_row["previous_advertising_total"]= e
        sum_row["previous_reimbursement_vs_sales"]= f
        sum_row["previous_cm2_profit"]= g
        sum_row["previous_cm2_margins"]= h
        sum_row["previous_acos"]= i
        sum_row["previous_rembursment_vs_cm2_margins"]= j
        sum_row["previous_profit"]= k
        sum_row["previous_profit_percentage"]= l
        sum_row["previous_quantity"]= m
        sum_row["previous_cost_of_unit_sold"]= n
        sum_row["previous_amazon_fee"]= o
        sum_row["previous_net_taxes"]= p
        sum_row["previous_fba_fees"]= q
        sum_row["previous_selling_fees"]= r
        sum_row["return_quantity"] = int(float(sum_row.get("return_quantity", 0) or 0))
        sum_row["total_quantity"]  = int(float(sum_row.get("total_quantity", 0) or 0))
        # Final TOTAL-row DB storage:
        # store the original signed account-level amount only in `other`,
        # and keep `misc_transaction` empty/zero in the stored TOTAL row.
        # Example May 2026: other = -60.67, misc_transaction = 0.0.
        sum_row["other"] = float(misc_transaction_total)
        sum_row["misc_transaction"] = 0.0
        sum_row["tex_and_credits"] = (
            float(sum_row.get("product_sales_tax", 0) or 0)
            + float(sum_row.get("postage_credits", 0) or 0)
            + float(sum_row.get("gift_wrap_credits", 0) or 0)
            + float(sum_row.get("giftwrap_credits_tax", 0) or 0)
            + float(sum_row.get("promotional_rebates_tax", 0) or 0)
        )
        # Totals part 2 (derived)
        qty = float(sum_row.get("total_quantity", 0) or 0)
        prev_qty = float(sum_row.get("previous_quantity", 0) or 0)
        net_sales_total = float(sum_row.get("Net Sales", 0) or 0)
        prev_net_sales_total = float(sum_row.get("previous_net_sales", 0) or 0)

        sum_row["unit_wise_profitability"] = ((float(sum_row.get("profit", 0))) / qty) if qty != 0 else 0
        sum_row["unit_increase"] = (
            (qty - prev_qty) / prev_qty
        ) * 100 if prev_qty != 0 else 0


        sum_row["asp"] = (net_sales_total / qty) if qty != 0 else 0
        sum_row["previous_asp"] = (prev_net_sales_total / prev_qty) if prev_qty != 0 else 0

        prev_asp = float(sum_row.get("previous_asp", 0) or 0)
        sum_row["asp_percentag"] = (
            (float(sum_row["asp"]) - prev_asp) / prev_asp
        ) * 100 if prev_asp != 0 else 0

        prev_amz_fee = float(sum_row.get("previous_amazon_fee", 0) or 0)
        sum_row["change_in_fee"] = ((float(sum_row.get("amazon_fee", 0))) / net_sales_total) * 100 if net_sales_total != 0 else 0
        sum_row["previous_change_in_fee"] = (prev_amz_fee / prev_net_sales_total) * 100 if prev_net_sales_total != 0 else 0

        sum_row["precentage_change_in_fee"] = (sum_row["change_in_fee"]) - (sum_row["previous_change_in_fee"])

        total_taxes_sum = float(sum_row.get("net_taxes", 0) or 0)
        sum_row["unit_wise_amazon_fee"] = ((float(sum_row.get("amazon_fee", 0)) - total_taxes_sum) / qty) if qty != 0 else 0

        sum_row["previous_unit_wise_amazon_fee"] = (
            (prev_amz_fee - float(sum_row.get("previous_net_taxes", 0) or 0)) /
            prev_qty
        ) if prev_qty != 0 else 0

        prev_uwaf = float(sum_row.get("previous_unit_wise_amazon_fee", 0) or 0)
        sum_row["unit_wise_amazon_fee_percentage"] = (
            (float(sum_row.get("unit_wise_amazon_fee", 0)) - prev_uwaf) / prev_uwaf
        ) * 100 if prev_uwaf != 0 else 0

        prev_profit_total = float(sum_row.get("previous_profit", 0) or 0)
        prev_profit_mix_total = float(sum_row.get("previous_profit_mix", 0) or 0)
        sum_row["profit_mix_percentage"] = (
            (float(sum_row.get("profit_mix", 0) or 0) - prev_profit_mix_total) /
            prev_profit_mix_total
        ) * 100  if prev_profit_mix_total != 0 else 0

        sum_row["sales_percentage"] = (
            (net_sales_total - prev_net_sales_total) /
            prev_net_sales_total
        ) * 100  if prev_net_sales_total != 0 else 0

        sum_row["text_credit_change"] = (
            (float(sum_row.get("net_credits", 0) or 0) + float(sum_row.get("profit", 0) or 0)) /
            net_sales_total
        ) if net_sales_total != 0 else 0

        sum_row["previous_text_credit_change"] = (
            (float(sum_row.get("previous_net_credits", 0) or 0) + prev_profit_total) /
            prev_net_sales_total
        ) if prev_net_sales_total != 0 else 0

       

        # Ensure sku_grouped has unique columns BEFORE appending total row
        if not sku_grouped.columns.is_unique:
            sku_grouped = sku_grouped.loc[:, ~sku_grouped.columns.duplicated()].copy()

        # Ensure sum_row quantities are integers (and exist)
        sum_row["quantity"] = int(float(sum_row.get("quantity", 0) or 0))
        sum_row["previous_quantity"] = int(float(sum_row.get("previous_quantity", 0) or 0))



        # ---------------- NEW: set TOTAL-only columns ----------------
        sum_row["visible_ads"] = abs(float(visible_ads_total))
        if "brand_spend" in sum_row.index and abs(float(sum_row.get("brand_spend", 0) or 0)) == 0:
            sum_row["brand_spend"] = abs(ads_account_brand_spend)
        if "sb_ads_sales" in sum_row.index and abs(float(sum_row.get("sb_ads_sales", 0) or 0)) == 0:
            sum_row["sb_ads_sales"] = abs(ads_account_sb_ads_sales)
        sum_row["dealsvouchar_ads"] = abs(float(dealsvouchar_ads_total))
        sum_row["platformfeenew"] = abs(float(platformfeenew_total))
        sum_row["platform_fee_inventory_storage"] = abs(float(platform_fee_inventory_storage_total))
        sum_row["short_term_storage_fee"] = abs(float(short_term_storage_fee_total))
        sum_row["long_term_storage_fee"] = abs(float(long_term_storage_fee_total))
        sum_row["awd_storage_fee"] = abs(float(awd_storage_fee_total))
        sum_row["fba_disposal"] = abs(float(fba_disposal_total))
        sum_row["platform_fee"] = round(
            float(sum_row.get("platform_fee", 0)),
            2
        )
        # -------------------------------------------------------------

        sum_row["user_id"] = user_id

        # Append total row safely
        sku_grouped = pd.concat(
            [sku_grouped, sum_row.to_frame().T],
            ignore_index=True,
            sort=False
        )

        # Ensure correct column names for database
        sku_grouped.rename(columns={
            "Net Sales": "net_sales",
            "profit%": "profit_percentage",
            "net_credits": "net_credits"
        }, inplace=True)


        # ✅ NEW: other_transaction formula
        for c in [ "net_taxes", "net_credits", "misc_transaction"]:
            if c not in sku_grouped.columns:
                sku_grouped[c] = 0.0

        sku_grouped["other_transaction_fees"] = (
            pd.to_numeric(sku_grouped["net_credits"], errors="coerce").fillna(0.0)
            - pd.to_numeric(sku_grouped["misc_transaction"], errors="coerce").fillna(0.0)
            - pd.to_numeric(sku_grouped["net_taxes"], errors="coerce").fillna(0.0)
        )



        sku_grouped["cm2_profit_percentage"] = np.where(
            pd.to_numeric(sku_grouped["net_sales"], errors="coerce").fillna(0) != 0,
            (pd.to_numeric(sku_grouped["cm2_profit"], errors="coerce").fillna(0) /
            pd.to_numeric(sku_grouped["net_sales"], errors="coerce").fillna(0)) * 100,
            0.0
        )
        sku_grouped["cm2_profit_percentage"] = (
            pd.to_numeric(sku_grouped["cm2_profit_percentage"], errors="coerce")
            .replace([float("inf"), -float("inf")], 0)
            .fillna(0.0)
        )

        # ---------- NEW: Promotional Rebates Percentage ----------
        sku_grouped["promotional_rebates_percentage"] = np.where(
            pd.to_numeric(sku_grouped["net_sales"], errors="coerce").fillna(0) != 0,
            (pd.to_numeric(sku_grouped["promotional_rebates"], errors="coerce").fillna(0) /
            pd.to_numeric(sku_grouped["net_sales"], errors="coerce").fillna(0)) * 100,
            0.0
        )
        sku_grouped["promotional_rebates_percentage"] = (
            pd.to_numeric(sku_grouped["promotional_rebates_percentage"], errors="coerce")
            .replace([float("inf"), -float("inf")], 0)
            .fillna(0.0)
        )


        sku_grouped = add_report_compat_columns(sku_grouped)

        total_row = sku_grouped[sku_grouped['sku'].astype(str).str.lower() == 'total']
        other_rows = sku_grouped[sku_grouped['sku'].astype(str).str.lower() != 'total']
        other_rows_sorted = other_rows.sort_values(by="profit", ascending=False)

        # Ensure ints for DB
        integer_columns = ['quantity', 'previous_quantity', 'user_id']
        for col in integer_columns:
            if col in other_rows_sorted.columns:
                other_rows_sorted[col] = pd.to_numeric(other_rows_sorted[col], errors='coerce').fillna(0).astype(int)
            if col in total_row.columns:
                total_row[col] = pd.to_numeric(total_row[col], errors='coerce').fillna(0).astype(int)

        sku_grouped = pd.concat([other_rows_sorted, total_row], ignore_index=True)

        # Recreate monthly & rolling tables with aligned schemas
        conn.execute(text(f"DROP TABLE IF EXISTS {target_table}"))
        conn.execute(text(f"DROP TABLE IF EXISTS {target_table_nse}"))

        for tbl in (target_table, target_table_usd_month):
            ensure_storage_fee_columns(conn, tbl)
            conn.execute(text(f"""
                CREATE TABLE IF NOT EXISTS {tbl} (
                    id SERIAL PRIMARY KEY,
                    product_name TEXT,
                    sku TEXT,
                    quantity INTEGER,
                    return_quantity INTEGER,
                    total_quantity INTEGER,
                    product_sales REAL,
                    product_sales_tax REAL,
                    postage_credits REAL,
                    gift_wrap_credits REAL,
                    giftwrap_credits_tax REAL,
                    promotional_rebates REAL,
                    promotional_rebates_tax REAL,
                    gross_sales REAL,
                    refund_sales REAL,
                    net_sales REAL,
                    cost_of_unit_sold REAL,
                    sales_tax_refund REAL,
                    sales_credit_refund REAL,
                    refund_rebate REAL,
                    marketplace_facilitator_tax REAL,
                    other_transaction_fees REAL,
                    selling_fees REAL,
                    refund_selling_fees REAL,
                    fba_fees REAL,
                    amazon_fee REAL,
                    digital_transaction_tax REAL,
                    net_taxes REAL,
                    net_credits REAL,
                    profit REAL,
                    profit_percentage REAL,
                    lost_total REAL,
                    visible_ads REAL,
                    dealsvouchar_ads REAL,
                    advertising_total REAL,
                    platformfeenew REAL,
                    platform_fee_inventory_storage REAL,
                    short_term_storage_fee REAL,
                    long_term_storage_fee REAL,
                    awd_storage_fee REAL,
                    fba_disposal REAL,
                    platform_fee REAL,
                    cm2_profit REAL,
                    cm2_profit_percentage REAL,
                    acos REAL,
                    debt_payment REAL,
                    disbursement REAL,
                    rembursement_fee REAL,
                    reimbursement_vs_sales REAL,
                    cm2_margins REAL,
                    rembursment_vs_cm2_margins REAL,
                    misc_transaction REAL,
                    promotional_rebates_percentage REAL,
                    tex_and_credits REAL,
                    price_in_gbp REAL,
                    shipping_credits_tax REAL,
                    other REAL,
                    unit_wise_profitability REAL,
                    asp REAL,
                    sales_mix REAL,
                    profit_mix REAL,
                    sales_mix_analysis TEXT,
                    shipping_credits REAL,
                    shipment_charges REAL,
                    errorstatus TEXT,
                    answer REAL,
                    difference REAL,
                    month TEXT,
                    year TEXT,
                    country TEXT,
                    user_id INTEGER
                )
            """))
        for tbl in (target_table_nse,):
            ensure_storage_fee_columns(conn, tbl)
            conn.execute(text(f"""
                CREATE TABLE IF NOT EXISTS {target_table_nse} (
                    id SERIAL PRIMARY KEY,
                    sku TEXT,
                    product_name TEXT,
                    quantity INTEGER,
                    return_quantity INTEGER,
                    total_quantity INTEGER,
                    asp REAL,
                    gross_sales REAL,
                    refund_sales REAL,
                    tex_and_credits REAL,
                    net_sales REAL,
                    promotional_rebates REAL,
                    promotional_rebates_percentage REAL,
                    cost_of_unit_sold REAL,
                    selling_fees REAL,
                    fba_fees REAL,
                    amazon_fee REAL,
                    net_taxes REAL,
                    net_credits REAL,
                    misc_transaction REAL,
                    other_transaction_fees REAL,
                    profit REAL,
                    unit_wise_profitability REAL,
                    profit_percentage REAL,
                    visible_ads REAL,
                    dealsvouchar_ads REAL,
                    advertising_total REAL,
                    lost_total REAL,
                    platformfeenew REAL,
                    platform_fee REAL,
                    platform_fee_inventory_storage REAL,
                    short_term_storage_fee REAL,
                    long_term_storage_fee REAL,
                    awd_storage_fee REAL,
                    fba_disposal REAL,
                    cm2_profit REAL,
                    cm2_profit_percentage REAL,
                    acos REAL,
                    debt_payment REAL,
                    disbursement REAL,
                    rembursement_fee REAL,
                    rembursment_vs_cm2_margins REAL,
                    reimbursement_vs_sales REAL,
                    sales_mix REAL,
                    profit_mix REAL,
                    user_id INTEGER
                )
            """))

        for tbl in (target_table2, target_table_usd_roll):
            conn.execute(text(f"""
                CREATE TABLE IF NOT EXISTS "{tbl}" (
                    id SERIAL PRIMARY KEY,
                    product_name TEXT,
                    sku TEXT,
                    quantity INTEGER,
                    return_quantity INTEGER,
                    total_quantity INTEGER,
                    product_sales REAL,
                    product_sales_tax REAL,
                    postage_credits REAL,
                    gift_wrap_credits REAL,
                    giftwrap_credits_tax REAL,
                    promotional_rebates REAL,
                    promotional_rebates_tax REAL,
                    gross_sales REAL,
                    refund_sales REAL,
                    tex_and_credits REAL,
                    net_sales REAL,
                    cost_of_unit_sold REAL,
                    sales_tax_refund REAL,
                    sales_credit_refund REAL,
                    refund_rebate REAL,
                    marketplace_facilitator_tax REAL,
                    other_transaction_fees REAL,
                    selling_fees REAL,
                    refund_selling_fees REAL,
                    fba_fees REAL,
                    total REAL,
                    amazon_fee REAL,
                    net_taxes REAL,
                    digital_transaction_tax REAL,
                    net_credits REAL,
                    profit REAL,
                    profit_percentage REAL,
                    lost_total REAL,
                    visible_ads REAL,
                    dealsvouchar_ads REAL,
                    advertising_total REAL,
                    platformfeenew REAL,
                    platform_fee_inventory_storage REAL,
                    short_term_storage_fee REAL,
                    long_term_storage_fee REAL,
                    awd_storage_fee REAL,
                    fba_disposal REAL,
                    platform_fee REAL,
                    cm2_profit REAL,
                    cm2_profit_percentage REAL,
                    acos REAL,
                    debt_payment REAL DEFAULT 0,
                    disbursement REAL DEFAULT 0,
                    rembursement_fee REAL,
                    reimbursement_vs_sales REAL,
                    cm2_margins REAL,
                    rembursment_vs_cm2_margins REAL,
                    misc_transaction REAL,
                    promotional_rebates_percentage REAL,
                    price_in_gbp REAL,
                    shipping_credits_tax REAL,
                    other REAL,
                    unit_wise_profitability REAL,
                    asp REAL,
                    sales_mix REAL,
                    profit_mix REAL,
                    sales_mix_analysis TEXT,
                    shipping_credits REAL,
                    shipment_charges REAL,
                    errorstatus TEXT,
                    answer REAL,
                    difference REAL,
                    month TEXT,
                    year TEXT,
                    country TEXT,
                    user_id INTEGER
                )
            """))

            ensure_payment_columns(conn, tbl)
            ensure_storage_fee_columns(conn, tbl)

        currency1 = 'gbp'  # fallback/default
        def get_conversion_rate(dest_country: str):
            with engine1.connect() as conn1:
                currency_query = text("""
                        SELECT conversion_rate
                        FROM currency_conversion 
                        WHERE lower(user_currency) = :currency1
                        AND lower(country)      = :dest_country
                        AND lower(month)        = :month 
                        AND year                = :year
                        LIMIT 1
                """)
                result = conn1.execute(currency_query, {
                    "currency1": currency1.lower(),
                    "dest_country": dest_country.lower(),
                    "month": month.lower(),
                    "year": year
                }).fetchone()
            return result[0] if result else None

        rate_us   = get_conversion_rate("us")
        rate_ind  = get_conversion_rate("india")
        rate_can  = get_conversion_rate("canada")
        rate_gbp  = 1.0   # GBP → GBP, koi conversion nahi

        # Define monetary columns for USD conversion
        monetary_columns = [
            'price_in_gbp', 'product_sales', 'promotional_rebates', 'promotional_rebates_tax',
            'product_sales_tax', 'selling_fees', 'refund_selling_fees', 'fba_fees', 'other',
            'marketplace_facilitator_tax', 'shipping_credits_tax', 'giftwrap_credits_tax',
            'shipping_credits', 'gift_wrap_credits', 'net_sales', 'net_taxes', 'net_credits',
            'profit', 'profit_percentage', 'amazon_fee', 'cost_of_unit_sold',
            'other_transaction_fees', 'platform_fee', 'shipment_charges', 'debt_payment','disbursement','rembursement_fee',
            'advertising_total', 'reimbursement_vs_sales', 'cm2_profit', 'cm2_margins', 'acos',
            'rembursment_vs_cm2_margins', 'total', 'profit_change','unit_wise_profitability', 
            'unit_wise_profitability_percentage', 'asp', 'sales_percentage',
            'asp_percentag', 'text_credit_change', 'unit_increase', 'change_in_fee',
            'precentage_change_in_fee', 'unit_wise_amazon_fee','unit_wise_amazon_fee_percentage',
            'profit_mix_percentage', 'unit_sales_analysis','unit_asp_analysis', 'amazon_fee_increase', 
            'total_analysis', 'cross_check_analysis', 'cross_check_analysis_backup', 'text_credit_increase', 
            'final_total_analysis', 'postage_credits', 'refund_sales', 'gross_sales', 'sales_tax_refund', 
            'sales_credit_refund', 'refund_rebate', 'lost_total', 'misc_transaction', 'promotional_rebates_percentage',
            'visible_ads' ,'dealsvouchar_ads', 'platform_fee_inventory_storage','short_term_storage_fee', 'long_term_storage_fee','awd_storage_fee','storage_fee','fba_disposal','tex_and_credits', 'cm2_profit_percentage',

        ]

        df_usd  = sku_grouped.copy()
        df_ind  = sku_grouped.copy()
        df_can  = sku_grouped.copy()
        df_gbp  = sku_grouped.copy()  # GBP table (rate = 1)

        def apply_rate(df_conv, rate):
            if not rate:
                return
            for col in monetary_columns:
                if col in df_conv.columns:
                    df_conv[col] = pd.to_numeric(df_conv[col], errors="coerce").fillna(0) * rate

        # Apply conversions
        apply_rate(df_usd, rate_us)
        apply_rate(df_ind, rate_ind)
        apply_rate(df_can, rate_can)
        apply_rate(df_gbp, rate_gbp)   # yahan *1 hoga, ya tum chaaho to skip bhi kar sakte ho

        # Country column overwrite kar dete hain taki filter easy ho jaye
        df_usd["country"] = "us"
        df_ind["country"] = "india"
        df_can["country"] = "canada"
        df_gbp["country"] = "gbp"   # ya "uk_gbp" jo bhi tum chaho



        for df_conv in [df_usd, df_ind, df_can, df_gbp]:
            for col in df_conv.columns:
                if df_conv[col].dtype == 'object':
                    df_conv[col] = df_conv[col].fillna('')
                elif pd.api.types.is_numeric_dtype(df_conv[col]):
                    df_conv[col] = df_conv[col].fillna(0)



        # USD table (schema aligned)
        for tbl in [target_table_us, target_table_ind, target_table_can, target_table_gbp]:
            ensure_payment_columns(conn, tbl)
            conn.execute(text(f"""
                CREATE TABLE IF NOT EXISTS {tbl} (
                    id SERIAL PRIMARY KEY,
                    product_name TEXT,
                    sku TEXT,
                    quantity INTEGER,
                    return_quantity INTEGER,
                    total_quantity INTEGER,
                    product_sales REAL,
                    product_sales_tax REAL,
                    postage_credits REAL,
                    gift_wrap_credits REAL,
                    giftwrap_credits_tax REAL,
                    promotional_rebates REAL,
                    promotional_rebates_tax REAL,
                    gross_sales REAL,
                    refund_sales REAL,
                    net_sales REAL,
                    cost_of_unit_sold REAL,
                    sales_tax_refund REAL,
                    sales_credit_refund REAL,
                    refund_rebate REAL,
                    marketplace_facilitator_tax REAL,
                    other_transaction_fees REAL,
                    selling_fees REAL,
                    refund_selling_fees REAL,
                    fba_fees REAL,
                    total REAL,
                    net_taxes REAL,
                    digital_transaction_tax REAL,
                    net_credits REAL,
                    profit REAL,
                    profit_percentage REAL,
                    lost_total REAL,
                    visible_ads REAL,
                    dealsvouchar_ads REAL,
                    advertising_total REAL,
                    platformfeenew REAL,
                    platform_fee_inventory_storage REAL,
                    short_term_storage_fee REAL,
                    long_term_storage_fee REAL,
                    awd_storage_fee REAL,
                    fba_disposal REAL,
                    platform_fee REAL,
                    cm2_profit REAL,
                    cm2_profit_percentage REAL,
                    acos REAL,
                    debt_payment REAL,
                    disbursement REAL,
                    rembursement_fee REAL,
                    reimbursement_vs_sales REAL,
                    cm2_margins REAL,
                    rembursment_vs_cm2_margins REAL,
                    misc_transaction REAL,
                    promotional_rebates_percentage REAL,
                    tex_and_credits REAL,
                    price_in_gbp REAL,
                    shipping_credits_tax REAL,
                    other REAL,
                    amazon_fee REAL,
                    profit_mix REAL,
                    unit_wise_profitability REAL,
                    asp REAL,
                    sales_mix REAL,
                    sales_mix_analysis TEXT,
                    shipping_credits REAL,
                    shipment_charges REAL,
                    errorstatus TEXT,
                    answer REAL,
                    difference REAL,
                    month TEXT,
                    year TEXT,
                    country TEXT,
                    user_id INTEGER
                )
            """))
            ensure_storage_fee_columns(conn, tbl)
            ensure_report_compat_db_columns(conn, tbl)

        for tbl in (target_table, target_table_nse, target_table2, target_table_usd_month, target_table_usd_roll):
            ensure_report_compat_db_columns(conn, tbl)

        # Replace month table; append to rolling tables
        conn.execute(
            text(f"DELETE FROM {target_table2} WHERE month = :month AND year = :year AND user_id = :user_id"),
            {"month": month, "year": year, "user_id": user_id}
        )
        try:
            conn.commit()
        except Exception as _:
            pass  # compatibility across SA versions

        # mapping: dest_country_value, dataframe, target_table
        df_usd = remove_zero_rows(df_usd)
        df_ind = remove_zero_rows(df_ind)
        df_can = remove_zero_rows(df_can)
        df_gbp = remove_zero_rows(df_gbp)

        conversion_sets = [
            ("us",    df_usd, target_table_us),
            ("india", df_ind, target_table_ind),
            ("canada",df_can, target_table_can),
            ("gbp",   df_gbp, target_table_gbp),
        ]
        

        for dest_country, df_conv, tbl in conversion_sets:
            df_conv["country"] = dest_country

            conn.execute(text(f"""
                DELETE FROM {tbl}
                WHERE month = :month AND year = :year AND country = :country AND user_id = :user_id
            """), {"month": month, "year": year, "country": dest_country, "user_id": user_id})
            try:
                conn.commit()
            except Exception:
                pass

            # ✅ only DB-defined columns insert honge
            df_conv = sanitize_for_db(df_conv)  # <-- IMPORTANT
            safe_to_sql(df_conv, tbl, conn, if_exists="append", index=False, method="multi", chunksize=100)
            # ==========================================================

        # Final safety: ensure shipping cols exist in both frames before write
        for col in ["shipping_credits", "shipment_charges"]:
            if col not in sku_grouped.columns:
                sku_grouped[col] = 0.0
            if col not in df_usd.columns:
                df_usd[col] = 0.0

        # ================== IMPORTANT CHANGE START ==================
        # Table 1 (monthly) -> original signs
        df_month = sku_grouped.copy()

        # Table 2 (rolling) -> selling_fees & fba_fees always positive
        df_roll = sku_grouped.copy()

        for col in ["selling_fees", "fba_fees"]:
            if col in df_roll.columns:
                df_roll[col] = df_roll[col].abs()

        
        # ================== IMPORTANT CHANGE END ==================

        # Insert data into the respective tables
        sanitize_for_db(df_month)
        sanitize_for_db(df_roll)
        
       

        for df_conv in [df_usd, df_ind, df_can, df_gbp]:
            sanitize_for_db(df_conv)

        sanitize_for_db(sku_grouped)
        
        df_month = remove_zero_rows(df_month)
        safe_to_sql(df_month, target_table, conn, if_exists="append", index=False, method="multi", chunksize=100)

        # ✅ Only insert columns that exist in target_table_nse (skuwisemonthly_{user_id}_{country}_{month}{year})
        NSE_COLS = [
            "sku","product_name","quantity","return_quantity","total_quantity",
            "asp","gross_sales","refund_sales","tex_and_credits","net_sales","promotional_rebates",
            "promotional_rebates_percentage","cost_of_unit_sold","selling_fees","fba_fees","amazon_fee",
            "net_taxes","net_credits","misc_transaction","other_transaction_fees","profit","unit_wise_profitability",
            "profit_percentage","visible_ads","dealsvouchar_ads","advertising_total","platformfeenew",
            "platform_fee", "platform_fee_inventory_storage", "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee", "fba_disposal", "cm2_profit","cm2_profit_percentage",
            "acos","debt_payment","disbursement","rembursement_fee","rembursment_vs_cm2_margins","reimbursement_vs_sales","lost_total",
            "sales_mix","profit_mix","user_id", *REPORT_COMPAT_COLUMNS
        ]

        # Ensure all required columns exist in df_month (fill defaults if missing)
        for c in NSE_COLS:
            if c not in df_month.columns:
                # text columns default ''
                if c in ("sku", "month", "year", "country", "cm1_profit", "product_name"):
                    df_month[c] = ""
                else:
                    df_month[c] = 0

        # Create df with only defined columns (order exactly as schema)
        df_month_nse = df_month[NSE_COLS].copy()

        # Optional: ensure numeric columns are numeric (avoid object inserts)
        NUMERIC_NSE = [c for c in NSE_COLS if c not in ("sku", "month", "year", "country", "cm1_profit", "product_name")]
        df_month_nse[NUMERIC_NSE] = df_month_nse[NUMERIC_NSE].apply(pd.to_numeric, errors="coerce").fillna(0)

        safe_to_sql(df_month_nse, target_table_nse, conn, if_exists="append", index=False, method="multi", chunksize=100)


        sanitize_for_db(df_month)
        sanitize_for_db(df_roll)
        
        

        for df_conv in [df_usd, df_ind, df_can, df_gbp]:
            sanitize_for_db(df_conv)

        sanitize_for_db(sku_grouped)
        df_roll = remove_zero_rows(df_roll)

        safe_to_sql(df_roll, target_table2, conn, if_exists="append", index=False, method="multi", chunksize=100)

        df_month_usd = df_usd.copy()

        # Rolling USD data (selling_fees & fba_fees positive just like df_roll)
        df_roll_usd = df_usd.copy()
        for col in ["selling_fees", "fba_fees"]:
            if col in df_roll_usd.columns:
                df_roll_usd[col] = df_roll_usd[col].abs()

        # 1) Monthly USD table -> overwrite (per month)
        sanitize_for_db(df_month)
        sanitize_for_db(df_roll)
        sanitize_for_db(df_month_usd)
        sanitize_for_db(df_roll_usd)

        for df_conv in [df_usd, df_ind, df_can, df_gbp]:
            sanitize_for_db(df_conv)

        sanitize_for_db(sku_grouped)
        df_month_usd = remove_zero_rows(df_month_usd)

        safe_to_sql(df_month_usd, target_table_usd_month, conn, if_exists="replace", index=False, method="multi", chunksize=100)

        # 2) Rolling USD table -> delete old rows for this month+year+country+user, then append
        conn.execute(
            text(f"""
                DELETE FROM {target_table_usd_roll}
                WHERE month   = :month
                  AND year    = :year
                  AND user_id = :user_id
            """),
            {"month": month, "year": year, "user_id": user_id}
        )
        try:
            conn.commit()
        except Exception:
            pass

        sanitize_for_db(df_month)
        sanitize_for_db(df_roll)
        sanitize_for_db(df_month_usd)
        sanitize_for_db(df_roll_usd)

        for df_conv in [df_usd, df_ind, df_can, df_gbp]:
            sanitize_for_db(df_conv)

        sanitize_for_db(sku_grouped)
        df_roll_usd = remove_zero_rows(df_roll_usd)


        safe_to_sql(df_roll_usd, target_table_usd_roll, conn, if_exists="append", index=False, method="multi", chunksize=100)
        # ========= NEW USD tables end =========


        from app.models.user_models import UploadHistory
        from sqlalchemy.orm import sessionmaker

        Session = sessionmaker(bind=engine)
        session = Session()

        def convert_value(val):
            import numpy as np
            if isinstance(val, (np.int64, np.int32)):
                return int(val)
            elif isinstance(val, (np.float64, np.float32)):
                return float(val)
            return val

        try:
            # Sirf UK ke liye uk_usd upload history chahiye
            if country.lower() == "uk":
                # df_usd me TOTAL row dhundo (ye already USD converted hai)
                total_row_usd = df_usd[df_usd["sku"].astype(str).str.lower() == "total"].iloc[0]

                total_sales_usd            = convert_value(total_row_usd.get("net_sales", 0))
                total_profit_usd           = convert_value(total_row_usd.get("profit", 0))
                fba_fees_usd               = convert_value(total_row_usd.get("fba_fees", 0))
                platform_fee_val_usd       = convert_value(total_row_usd.get("platform_fee", 0))
                rembursement_fee_val_usd   = convert_value(total_row_usd.get("rembursement_fee", 0))
                cm2_profit_val_usd         = convert_value(total_row_usd.get("cm2_profit", 0))
                cm2_margins_val_usd        = convert_value(total_row_usd.get("cm2_margins", 0))
                acos_val_usd               = convert_value(total_row_usd.get("acos", 0))
                remb_vs_cm2_margins_usd    = convert_value(total_row_usd.get("rembursment_vs_cm2_margins", 0))
                advertising_total_val_usd  = convert_value(total_row_usd.get("advertising_total", 0))
                reimbursement_vs_sales_usd = convert_value(total_row_usd.get("reimbursement_vs_sales", 0))
                unit_sold_usd              = convert_value(total_row_usd.get("quantity", 0))
                total_cous_usd             = convert_value(total_row_usd.get("cost_of_unit_sold", 0))
                total_amazon_fee_val_usd   = convert_value(total_row_usd.get("amazon_fee", 0))
                total_product_sales_usd    = convert_value(total_row_usd.get("product_sales", 0))
                total_credits_usd          = convert_value(total_row_usd.get("net_credits", 0))
                total_tax_usd              = convert_value(total_row_usd.get("net_taxes", 0))

                total_expense_usd  = total_amazon_fee_val_usd + abs(platform_fee_val_usd)
                otherwplatform_usd = abs(platform_fee_val_usd)
                taxncredit_usd     = total_tax_usd  + abs(total_credits_usd)

                logical_country = "uk_usd"   # UploadHistory me ye naam se jayega

                # Purani entry delete karo (same user, same month/year, same logical country)
                existing_entry = session.query(UploadHistory).filter_by(
                    user_id=user_id,
                    country=logical_country,
                    year=str(year),
                    month=str(month)
                ).first()

                if existing_entry:
                    session.delete(existing_entry)
                    session.commit()

                upload_history_entry = UploadHistory(
                    user_id=int(user_id),
                    year=str(year),
                    month=str(month),
                    country=logical_country,     
                    file_name=None,
                    sales_chart_img=None,
                    expense_chart_img=None,
                    qtd_pie_chart=None,
                    ytd_pie_chart=None,
                    profit_chart_img=None,
                    total_sales=total_sales_usd,
                    total_profit=total_profit_usd,
                    otherwplatform=otherwplatform_usd,
                    taxncredit=taxncredit_usd,
                    total_expense=total_expense_usd,
                    total_fba_fees=fba_fees_usd,
                    platform_fee=platform_fee_val_usd,
                    rembursement_fee=rembursement_fee_val_usd,
                    cm2_profit=cm2_profit_val_usd,
                    cm2_margins=cm2_margins_val_usd,
                    acos=acos_val_usd,
                    rembursment_vs_cm2_margins=remb_vs_cm2_margins_usd,
                    advertising_total=advertising_total_val_usd,
                    reimbursement_vs_sales=reimbursement_vs_sales_usd,
                    unit_sold=unit_sold_usd,
                    total_cous=total_cous_usd,
                    total_amazon_fee=total_amazon_fee_val_usd,
                    pnl_email_sent=False,
                    total_product_sales=total_product_sales_usd
                )

                session.add(upload_history_entry)
                session.commit()

            else:
                pass

        except Exception as e:
            session.rollback()
        finally:
            session.close()

        # Fill NaNs for any object/numeric leftovers (post-write safety if reused)
        for col in sku_grouped.columns:
            if sku_grouped[col].dtype == 'object':
                sku_grouped[col] = sku_grouped[col].fillna('')
            elif pd.api.types.is_numeric_dtype(sku_grouped[col]):
                sku_grouped[col] = sku_grouped[col].fillna(0)

        try:
            conn.commit()
        except Exception as _:
            pass

        # ---------------- FIX: total_quantity variable was never defined ----------------
        total_quantity = 0
        if "total_quantity" in sku_grouped.columns:
            try:
                total_row_qty = sku_grouped.loc[
                    sku_grouped["sku"].astype(str).str.strip().str.lower() == "total",
                    "total_quantity"
                ]
                if not total_row_qty.empty:
                    total_quantity = int(pd.to_numeric(total_row_qty.iloc[0], errors="coerce") or 0)
            except Exception:
                total_quantity = int(pd.to_numeric(sku_grouped["total_quantity"], errors="coerce").fillna(0).sum())


        return (total_cous, total_amazon_fee, cm2_profit, abs(rembursement_fee), abs(platform_fee_fixed_total),
                total_expense, total_profit_final, total_fba_fees, total_advertising, sum_row["tex_and_credits"],
                reimbursement_vs_sales, cm2_margins, acos, rembursment_vs_cm2_margins, total_sales, total_quantity, total_product_sales)

    except Exception as e:
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass
        try:
            engine.dispose()
            engine1.dispose()
        except Exception:
            pass


def process_quarterly_skuwise_data(user_id, country, month, year, q, db_url):
    user_id = int(user_id)
    month = str(month).strip().lower()
    year = str(year).strip()

    engine = create_engine(db_url, poolclass=NullPool)
    conn = engine.connect()
    country = "uk"

    try:
        quarter_months = {
            "quarter1": ["january", "february", "march"],
            "quarter2": ["april", "may", "june"],
            "quarter3": ["july", "august", "september"],
            "quarter4": ["october", "november", "december"]
        }

        month = month.lower()
        quarter_key = None
        months_for_quarter = None

        for q_name, months in quarter_months.items():
            if month in months:
                quarter_key = q_name
                months_for_quarter = months
                break
        else:
            return

        config_list = [
            (f"skuwisemonthly_{user_id}_{country}", "uk"),
            (f"skuwisemonthly_{user_id}_{country}_usd", "uk_usd"),
        ]

        for source_table, logical_country in config_list:
            ensure_payment_columns(conn, source_table)
            ensure_storage_fee_columns(conn, source_table)
            conn.commit()

            quarter_table = f"{quarter_key}_{user_id}_{logical_country}_{year}_table"

            month_params = {f"m{i}": m for i, m in enumerate(months_for_quarter)}
            placeholders = ', '.join(f":m{i}" for i in range(len(months_for_quarter)))
            available_months_query = text(f"""
                SELECT DISTINCT LOWER(month) AS month
                FROM {source_table}
                WHERE LOWER(month) IN ({placeholders}) AND year = :year
            """)
            result = conn.execute(available_months_query, {**month_params, "year": year})
            available_months_df = pd.DataFrame(result.fetchall(), columns=["month"])
            selected_months = available_months_df["month"].tolist()

            if not selected_months:
                continue

            placeholders = ', '.join(['%s'] * len(selected_months))
            query = f"""
                SELECT "sku",
                       "product_name",
                       "quantity",
                       "return_quantity",
                       "total_quantity",
                       "asp",
                       "gross_sales",
                       "refund_sales",
                       "tex_and_credits",
                       "net_sales",
                       "promotional_rebates",
                       "promotional_rebates_percentage",
                       "cost_of_unit_sold",
                       "selling_fees",
                       "fba_fees",
                       "amazon_fee",
                       "net_taxes",
                       "net_credits",
                       "misc_transaction",
                       "other",
                       "other_transaction_fees",
                       "profit",
                       "unit_wise_profitability",
                       "profit_percentage",
                       "visible_ads",
                       "dealsvouchar_ads",
                       "advertising_total",
                       "platformfeenew",
                       "platform_fee",
                       "platform_fee_inventory_storage",
                       "short_term_storage_fee",
                       "long_term_storage_fee",
                       "awd_storage_fee",
                       "fba_disposal",
                       "cm2_profit",
                       "cm2_profit_percentage",
                       "acos",
                       "debt_payment",
                       "disbursement",
                       "rembursement_fee",
                       "rembursment_vs_cm2_margins",
                       "reimbursement_vs_sales",
                       "lost_total",
                       "sales_mix",
                       "profit_mix",
                       "user_id"
                FROM {source_table}
                WHERE LOWER(month) IN ({placeholders}) AND year = %s
            """
            df = pd.read_sql(query, conn, params=tuple(selected_months + [year]))

            if df.empty:
                continue

            sku_grouped = df.groupby('product_name').agg({
                "sku": "first",
                "quantity": "sum",
                "return_quantity": "sum",
                "total_quantity": "sum",
                "asp": "mean",
                "gross_sales": "sum",
                "refund_sales": "sum",
                "tex_and_credits": "sum",
                "net_sales": "sum",
                "promotional_rebates": "sum",
                "promotional_rebates_percentage": "mean",
                "cost_of_unit_sold": "sum",
                "selling_fees": "sum",
                "fba_fees": "sum",
                "amazon_fee": "sum",
                "net_taxes": "sum",
                "net_credits": "sum",
                "misc_transaction": "sum",
                "other": "sum",
                "other_transaction_fees": "sum",
                "profit": "sum",
                "unit_wise_profitability": "mean",
                "profit_percentage": "mean",
                "visible_ads": "sum",
                "dealsvouchar_ads": "sum",
                "advertising_total": "sum",
                "platformfeenew": "sum",
                "platform_fee": "sum",
                "platform_fee_inventory_storage": "sum",
                "short_term_storage_fee": "sum",
                "long_term_storage_fee": "sum", 
                "awd_storage_fee": "sum",
                "fba_disposal": "sum",
                "cm2_profit": "sum",
                "cm2_profit_percentage": "mean",
                "acos": "mean",
                "debt_payment": "sum",
                "disbursement": "sum",
                "rembursement_fee": "sum",
                "rembursment_vs_cm2_margins": "mean",
                "reimbursement_vs_sales": "mean",
                "lost_total": "sum",
                "sales_mix": "mean",
                "profit_mix": "mean",
                "user_id": "first"
            }).reset_index()
            # FIX: quarterly TOTAL net reimbursement should be net,
            # not sum of monthly absolute reimbursement values.
            total_mask = (
                sku_grouped["product_name"]
                .astype(str)
                .str.strip()
                .str.lower()
                .eq("total")
            )

            # FIX: Quarter TOTAL "other" must come from the monthly TOTAL rows.
            # `other` is a TOTAL-only signed value in the monthly tables, so do not
            # depend only on the generic product_name groupby for this value.
            source_total_mask = (
                df["product_name"].astype(str).str.strip().str.lower().eq("total")
                | df["sku"].astype(str).str.strip().str.lower().eq("total")
            )
            quarter_other_total = pd.to_numeric(
                df.loc[source_total_mask, "other"],
                errors="coerce"
            ).fillna(0.0).sum()

            sku_grouped.loc[total_mask, "other"] = float(quarter_other_total)

            sku_grouped.loc[total_mask, "rembursement_fee"] = (
                pd.to_numeric(sku_grouped.loc[total_mask, "disbursement"], errors="coerce").fillna(0)
                - pd.to_numeric(sku_grouped.loc[total_mask, "debt_payment"], errors="coerce").fillna(0)
            ).abs()

            sku_grouped["short_term_storage_fee"] = pd.to_numeric(
                sku_grouped["short_term_storage_fee"],
                errors="coerce",
            ).fillna(0).abs()
            sku_grouped["long_term_storage_fee"] = pd.to_numeric(
                sku_grouped["long_term_storage_fee"],
                errors="coerce",
            ).fillna(0).abs()

            sku_grouped["awd_storage_fee"] = pd.to_numeric(
                sku_grouped["awd_storage_fee"],
                errors="coerce",
            ).fillna(0).abs()
            sku_grouped["platform_fee_inventory_storage"] = (
                sku_grouped["short_term_storage_fee"]
                + sku_grouped["long_term_storage_fee"]
                + sku_grouped["awd_storage_fee"]
            )

            sku_grouped["product_name"] = sku_grouped["product_name"].astype(str).str.strip()

            sku_grouped["cm2_margins"] = sku_grouped.apply(
                lambda row: (row["cm2_profit"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["acos"] = sku_grouped.apply(
                lambda row: (row["advertising_total"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["rembursment_vs_cm2_margins"] = sku_grouped.apply(
                lambda row: (row["rembursement_fee"] / row["cm2_profit"]) * 100 if row["cm2_profit"] != 0 else 0,
                axis=1
            )
            sku_grouped["reimbursement_vs_sales"] = sku_grouped.apply(
                lambda row: (row["rembursement_fee"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["profit_percentage"] = sku_grouped.apply(
                lambda row: (row["profit"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["asp"] = sku_grouped.apply(
                lambda row: (row["net_sales"] / row["total_quantity"]) if row["total_quantity"] != 0 else 0,
                axis=1
            )
            sku_grouped["unit_wise_profitability"] = sku_grouped.apply(
                lambda row: (row["profit"] / row["quantity"]) if row["quantity"] != 0 else 0,
                axis=1
            )

            temp = sku_grouped[sku_grouped["product_name"].str.lower() != "total"]
            total_sales = abs(temp["net_sales"].sum())
            total_profit = abs(temp["profit"].sum())

            sku_grouped["profit_mix"] = sku_grouped.apply(
                lambda row: (row["profit"] / total_profit) * 100 if total_profit != 0 else 0,
                axis=1
            )
            sku_grouped["sales_mix"] = sku_grouped.apply(
                lambda row: (row["net_sales"] / total_sales) * 100 if total_sales != 0 else 0,
                axis=1
            )

            sku_grouped = add_report_compat_columns(sku_grouped)
            total_row = sku_grouped[sku_grouped["product_name"].str.lower() == "total"]
            other_rows = sku_grouped[sku_grouped["product_name"].str.lower() != "total"]
            other_rows = other_rows.sort_values(by="profit", ascending=False)
            sku_grouped = pd.concat([other_rows, total_row], ignore_index=True)

            with engine.begin() as conn_inner:
                conn_inner.execute(text(f"DROP TABLE IF EXISTS {quarter_table}"))

                conn_inner.execute(text(f"""
                    CREATE TABLE IF NOT EXISTS {quarter_table} (
                        id SERIAL PRIMARY KEY,
                        sku TEXT,
                        product_name TEXT,
                        quantity INTEGER,
                        return_quantity INTEGER,
                        total_quantity INTEGER,
                        asp DOUBLE PRECISION,
                        gross_sales DOUBLE PRECISION,
                        refund_sales DOUBLE PRECISION,
                        tex_and_credits DOUBLE PRECISION,
                        net_sales DOUBLE PRECISION,
                        promotional_rebates DOUBLE PRECISION,
                        promotional_rebates_percentage DOUBLE PRECISION,
                        cost_of_unit_sold DOUBLE PRECISION,
                        selling_fees DOUBLE PRECISION,
                        fba_fees DOUBLE PRECISION,
                        amazon_fee DOUBLE PRECISION,
                        net_taxes DOUBLE PRECISION,
                        net_credits DOUBLE PRECISION,
                        misc_transaction DOUBLE PRECISION,
                        other_transaction_fees DOUBLE PRECISION,
                        profit DOUBLE PRECISION,
                        unit_wise_profitability DOUBLE PRECISION,
                        profit_percentage DOUBLE PRECISION,
                        visible_ads DOUBLE PRECISION,
                        dealsvouchar_ads DOUBLE PRECISION,
                        advertising_total DOUBLE PRECISION,
                        platformfeenew DOUBLE PRECISION,
                        platform_fee DOUBLE PRECISION,
                        platform_fee_inventory_storage DOUBLE PRECISION,
                        short_term_storage_fee DOUBLE PRECISION,
                        long_term_storage_fee DOUBLE PRECISION,
                        awd_storage_fee DOUBLE PRECISION,
                        fba_disposal DOUBLE PRECISION,
                        cm2_profit DOUBLE PRECISION,
                        cm2_profit_percentage DOUBLE PRECISION,
                        cm2_margins DOUBLE PRECISION,
                        acos DOUBLE PRECISION,
                        debt_payment DOUBLE PRECISION,
                        disbursement DOUBLE PRECISION,
                        rembursement_fee DOUBLE PRECISION,
                        rembursment_vs_cm2_margins DOUBLE PRECISION,
                        reimbursement_vs_sales DOUBLE PRECISION,
                        profit_mix DOUBLE PRECISION,
                        sales_mix DOUBLE PRECISION,
                        lost_total DOUBLE PRECISION,
                        user_id INTEGER
                    )
                """))

                ensure_report_compat_db_columns(conn_inner, quarter_table)
                sku_grouped.columns = sku_grouped.columns.str.lower()
                abs_cols = [
                    "visible_ads",
                    "dealsvouchar_ads",
                    "platformfeenew",
                    "platform_fee_inventory_storage",
                    "short_term_storage_fee",
                    "long_term_storage_fee",
                    "awd_storage_fee",
                    "fba_disposal",
                ]

                for col in abs_cols:
                    if col in sku_grouped.columns:
                        sku_grouped[col] = pd.to_numeric(
                            sku_grouped[col],
                            errors="coerce"
                        ).fillna(0).abs()
                sku_grouped.to_sql(
                    quarter_table,
                    conn_inner,
                    if_exists="append",
                    index=False,
                    schema="public",
                    method="multi",
                    chunksize=1000
                )

    except Exception as e:
        pass
    finally:
        try:
            conn.close()
        finally:
            engine.dispose()


def process_yearly_skuwise_data(user_id, country, year):
    from sqlalchemy import create_engine, text
    import pandas as pd
    import numpy as np

    user_id = int(user_id)
    country = str(country).strip().lower()
    year = str(year).strip()

    engine = create_engine(db_url, poolclass=NullPool)
    conn = engine.connect()

    config_list = [
        (f"skuwisemonthly_{user_id}_{country}", "uk"),
        (f"skuwisemonthly_{user_id}_{country}_usd", "uk_usd"),
    ]

    try:
        for source_table, logical_country in config_list:
            ensure_payment_columns(conn, source_table)
            ensure_storage_fee_columns(conn, source_table)
            conn.commit()

            quarter_table = f"skuwiseyearly_{user_id}_{logical_country}_{year}_table"

            yearly_query = f"""
                SELECT "sku",
                       "product_name",
                       "quantity",
                       "return_quantity",
                       "total_quantity",
                       "asp",
                       "gross_sales",
                       "refund_sales",
                       "tex_and_credits",
                       "net_sales",
                       "promotional_rebates",
                       "promotional_rebates_percentage",
                       "cost_of_unit_sold",
                       "selling_fees",
                       "fba_fees",
                       "amazon_fee",
                       "net_taxes",
                       "net_credits",
                       "misc_transaction",
                       "other",
                       "other_transaction_fees",
                       "profit",
                       "unit_wise_profitability",
                       "profit_percentage",
                       "visible_ads",
                       "dealsvouchar_ads",
                       "advertising_total",
                       "platformfeenew",
                       "platform_fee",
                       "platform_fee_inventory_storage",
                       "short_term_storage_fee",
                       "long_term_storage_fee",
                       "awd_storage_fee",
                       "fba_disposal",
                       "cm2_profit",
                       "cm2_profit_percentage",
                       "acos",
                       "debt_payment",
                       "disbursement",
                       "rembursement_fee",
                       "rembursment_vs_cm2_margins",
                       "reimbursement_vs_sales",
                       "lost_total",
                       "sales_mix",
                       "profit_mix",
                       "user_id"
                FROM {source_table}
                WHERE "year" = '{year}'
            """

            try:
                df = pd.read_sql(yearly_query, conn)
            except Exception as e:
                continue

            if df.empty:
                continue

            sku_grouped = df.groupby('product_name').agg({
                "sku": "first",
                "quantity": "sum",
                "return_quantity": "sum",
                "total_quantity": "sum",
                "asp": "mean",
                "gross_sales": "sum",
                "refund_sales": "sum",
                "tex_and_credits": "sum",
                "net_sales": "sum",
                "promotional_rebates": "sum",
                "promotional_rebates_percentage": "mean",
                "cost_of_unit_sold": "sum",
                "selling_fees": "sum",
                "fba_fees": "sum",
                "amazon_fee": "sum",
                "net_taxes": "sum",
                "net_credits": "sum",
                "misc_transaction": "sum",
                "other": "sum",
                "other_transaction_fees": "sum",
                "profit": "sum",
                "unit_wise_profitability": "mean",
                "profit_percentage": "mean",
                "visible_ads": "sum",
                "dealsvouchar_ads": "sum",
                "advertising_total": "sum",
                "platformfeenew": "sum",
                "platform_fee": "sum",
                "platform_fee_inventory_storage": "sum",
                "short_term_storage_fee": "sum",
                "long_term_storage_fee": "sum",
                "awd_storage_fee": "sum",
                "fba_disposal": "sum",
                "cm2_profit": "sum",
                "cm2_profit_percentage": "mean",
                "acos": "mean",
                "debt_payment": "sum",
                "disbursement": "sum",
                "rembursement_fee": "sum",
                "rembursment_vs_cm2_margins": "mean",
                "reimbursement_vs_sales": "mean",
                "lost_total": "sum",
                "sales_mix": "mean",
                "profit_mix": "mean",
                "user_id": "first",
            }).reset_index()
            # FIX: yearly TOTAL net reimbursement should be net,
            # not sum of monthly absolute reimbursement values.
            total_mask = (
                sku_grouped["product_name"]
                .astype(str)
                .str.strip()
                .str.lower()
                .eq("total")
            )

            sku_grouped.loc[total_mask, "rembursement_fee"] = (
                pd.to_numeric(sku_grouped.loc[total_mask, "disbursement"], errors="coerce").fillna(0)
                - pd.to_numeric(sku_grouped.loc[total_mask, "debt_payment"], errors="coerce").fillna(0)
            ).abs()

            sku_grouped["short_term_storage_fee"] = pd.to_numeric(
                sku_grouped["short_term_storage_fee"],
                errors="coerce",
            ).fillna(0).abs()
            sku_grouped["long_term_storage_fee"] = pd.to_numeric(
                sku_grouped["long_term_storage_fee"],
                errors="coerce",
            ).fillna(0).abs()

            sku_grouped["awd_storage_fee"] = pd.to_numeric(
                sku_grouped["awd_storage_fee"],
                errors="coerce",
            ).fillna(0).abs()
            sku_grouped["platform_fee_inventory_storage"] = (
                sku_grouped["short_term_storage_fee"]
                + sku_grouped["long_term_storage_fee"]
                + sku_grouped["awd_storage_fee"]
            )

            sku_grouped["product_name"] = sku_grouped["product_name"].astype(str).str.strip()

            sku_grouped["cm2_margins"] = sku_grouped.apply(
                lambda row: (row["cm2_profit"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["acos"] = sku_grouped.apply(
                lambda row: (row["advertising_total"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["rembursment_vs_cm2_margins"] = sku_grouped.apply(
                lambda row: (row["rembursement_fee"] / row["cm2_profit"]) * 100 if row["cm2_profit"] != 0 else 0,
                axis=1
            )
            sku_grouped["reimbursement_vs_sales"] = sku_grouped.apply(
                lambda row: (row["rembursement_fee"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["profit_percentage"] = sku_grouped.apply(
                lambda row: (row["profit"] / row["net_sales"]) * 100 if row["net_sales"] != 0 else 0,
                axis=1
            )
            sku_grouped["asp"] = sku_grouped.apply(
                lambda row: (row["net_sales"] / row["total_quantity"]) if row["total_quantity"] != 0 else 0,
                axis=1
            )
            sku_grouped["unit_wise_profitability"] = sku_grouped.apply(
                lambda row: (row["profit"] / row["quantity"]) if row["quantity"] != 0 else 0,
                axis=1
            )

            temp = sku_grouped[sku_grouped["product_name"].str.lower() != "total"]
            total_sales = abs(temp["net_sales"].sum())
            total_profit = abs(temp["profit"].sum())

            sku_grouped["profit_mix"] = sku_grouped.apply(
                lambda row: (row["profit"] / total_profit) * 100 if total_profit != 0 else 0,
                axis=1
            )
            sku_grouped["sales_mix"] = sku_grouped.apply(
                lambda row: (row["net_sales"] / total_sales) * 100 if total_sales != 0 else 0,
                axis=1
            )

            sku_grouped = add_report_compat_columns(sku_grouped)
            total_row = sku_grouped[sku_grouped["product_name"].str.lower() == "total"]
            other_rows = sku_grouped[sku_grouped["product_name"].str.lower() != "total"]
            other_rows = other_rows.sort_values(by="profit", ascending=False)
            sku_grouped = pd.concat([other_rows, total_row], ignore_index=True)

            conn.execute(text(f"DROP TABLE IF EXISTS {quarter_table}"))

            create_table_query = f"""
                CREATE TABLE IF NOT EXISTS {quarter_table} (
                    id SERIAL PRIMARY KEY,
                    sku TEXT,
                    product_name TEXT,
                    quantity INTEGER,
                    return_quantity INTEGER,
                    total_quantity INTEGER,
                    asp DOUBLE PRECISION,
                    gross_sales DOUBLE PRECISION,
                    refund_sales DOUBLE PRECISION,
                    tex_and_credits DOUBLE PRECISION,
                    net_sales DOUBLE PRECISION,
                    promotional_rebates DOUBLE PRECISION,
                    promotional_rebates_percentage DOUBLE PRECISION,
                    cost_of_unit_sold DOUBLE PRECISION,
                    selling_fees DOUBLE PRECISION,
                    fba_fees DOUBLE PRECISION,
                    amazon_fee DOUBLE PRECISION,
                    net_taxes DOUBLE PRECISION,
                    net_credits DOUBLE PRECISION,
                    misc_transaction DOUBLE PRECISION,
                    other_transaction_fees DOUBLE PRECISION,
                    profit DOUBLE PRECISION,
                    unit_wise_profitability DOUBLE PRECISION,
                    profit_percentage DOUBLE PRECISION,
                    visible_ads DOUBLE PRECISION,
                    dealsvouchar_ads DOUBLE PRECISION,
                    advertising_total DOUBLE PRECISION,
                    platformfeenew DOUBLE PRECISION,
                    platform_fee DOUBLE PRECISION,
                    platform_fee_inventory_storage DOUBLE PRECISION,
                    short_term_storage_fee DOUBLE PRECISION,
                    long_term_storage_fee DOUBLE PRECISION,
                    awd_storage_fee DOUBLE PRECISION,
                    fba_disposal DOUBLE PRECISION,
                    cm2_profit DOUBLE PRECISION,
                    cm2_profit_percentage DOUBLE PRECISION,
                    cm2_margins DOUBLE PRECISION,
                    acos DOUBLE PRECISION,
                    debt_payment DOUBLE PRECISION,
                    disbursement DOUBLE PRECISION,
                    rembursement_fee DOUBLE PRECISION,
                    rembursment_vs_cm2_margins DOUBLE PRECISION,
                    reimbursement_vs_sales DOUBLE PRECISION,
                    profit_mix DOUBLE PRECISION,
                    sales_mix DOUBLE PRECISION,
                    lost_total DOUBLE PRECISION,
                    user_id INTEGER
                )
            """
            conn.execute(text(create_table_query))

            ensure_report_compat_db_columns(conn, quarter_table)
            sku_grouped.columns = [col.lower() for col in sku_grouped.columns]
            abs_cols = [
                "visible_ads",
                "dealsvouchar_ads",
                "platformfeenew",
                "platform_fee_inventory_storage",
                "short_term_storage_fee",
                "long_term_storage_fee",
                "awd_storage_fee",
                "fba_disposal",
            ]

            for col in abs_cols:
                if col in sku_grouped.columns:
                    sku_grouped[col] = pd.to_numeric(
                        sku_grouped[col],
                        errors="coerce"
                    ).fillna(0).abs()

            sku_grouped.to_sql(
                quarter_table,
                conn,
                if_exists="append",
                index=False,
                schema="public",
                method="multi",
                chunksize=1000
            )

            conn.commit()

    except Exception as e:
        conn.rollback()
        raise
    finally:
        try:
            conn.close()
        finally:
            engine.dispose()


