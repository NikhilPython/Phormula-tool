from flask import Blueprint, request, jsonify
import jwt
import os
import math
import numpy as np
from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError
from dotenv import load_dotenv
from config import Config
from calendar import month_abbr, monthrange
from datetime import date, datetime, timedelta
import json
from sqlalchemy import text
from calendar import month_name
import pandas as pd
from dateutil.relativedelta import relativedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from app.utils.live_bi_utils import ( build_movement_context, generate_sku_inventory_flags, build_rolling_monthly_series, compute_total_asp, compute_total_unit_profitability, fetch_sku_product_mapping, fetch_skuwisemonthly_ads_cm2_current_month, fetch_user_objective, generate_inventory_alerts_for_all_skus, get_mtd_and_prev_ranges, get_last_30_days_ranges,fetch_previous_period_data,fetch_current_mtd_data,fetch_last_30_days_current_data,calculate_growth,aggregate_totals,build_segment_total_row,build_sku_context,build_ai_summary,generate_live_insight,fetch_historical_skus_last_6_months, render_live_recommended_action, render_portfolio_inventory_block,round_numeric_values, run_inventory_ai_summary, run_live_prompt_1_5_summary, run_live_prompt_1_analysis, totals_from_daily_series,construct_prev_table_name,compute_sku_metrics_from_df,
compute_inventory_coverage_ratio,fetch_estimated_storage_cost_next_month,fetch_first_seen_sku_date,fetch_inventory_aged_by_user,build_portfolio_inventory_alerts, build_global_journey_comparison_for_product, generate_live_insight_with_app_context, fetch_new_skus_from_products_open_date, fetch_current_ai_values_from_skuwisemonthly,fetch_adsdaily_sku_mtd_ads,
attach_adsdaily_mtd_ads_to_growth_rows, fetch_inventory_policy_context, fetch_current_inventory_snapshot, get_ai_refresh_slot,fetch_live_target_context,fetch_previous_cm2_profit_from_skuwisemonthly,fetch_sponsored_brands_spend)
from app.utils.email_utils import (send_live_bi_email,get_user_email_and_name_by_id,get_user_brand_name_by_id,has_recent_bi_email,mark_bi_email_sent,)
from app.utils.mail_delivery import should_send_bi_email
from app.utils.monthwise_ai_summary_utils import run_prompt_2_strategy
from app.ai_agent.chatbot_provider import groq_selected, create_free_chat_client
from app.utils.token_utils import get_effective_user_id_from_token
from app.utils.pnl_column_placements import (
    VALID_AMAZON_FEES_PLACEMENTS,
    VALID_PROMOTIONS_PLACEMENTS,
    apply_pnl_column_placements_to_payload,
)
from app.utils.dashboard_card_metrics import add_per_unit_fields, set_amazon_fee_percentage
from app.utils.live_bi_currency import (
    convert_uk_financial_values_to_usd,
    convert_uk_last30_response_to_usd,
)
from app.utils.uk_time_series_utils import build_rolling_sku_series,build_remaining_skus_time_series
from app.utils.uk_prompts_utils import get_excel_recommendation_from_live_context
import hashlib
import json
from flask import current_app
from datetime import datetime, date, timezone
from zoneinfo import ZoneInfo
from app import db
from app.models.user_models import LiveAISummary


def _format_live_period_label(start: date, end: date) -> str:
    start_label = f"{month_abbr[start.month].capitalize()}'{str(start.year)[-2:]} {start.day}"
    if start.month == end.month and start.year == end.year:
        return f"{start_label}–{end.day}"

    end_label = f"{month_abbr[end.month].capitalize()}'{str(end.year)[-2:]} {end.day}"
    return f"{start_label}–{end_label}"


# -----------------------------------------------------------------------------
# ENV / DB SETUP
# -----------------------------------------------------------------------------

load_dotenv()
SECRET_KEY = Config.SECRET_KEY

db_url = os.getenv("DATABASE_URL")
db_url2 = os.getenv("DATABASE_AMAZON_URL")
db_url1 = os.getenv('DATABASE_ADMIN_URL') or db_url  # fallback

def build_db_engine(database_url, *, pool_size=3, max_overflow=1):
    if not database_url:
        raise RuntimeError("Database URL is missing")

    return create_engine(
        database_url,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=30,
        pool_recycle=300,
        pool_pre_ping=True,
        pool_use_lifo=True,
    )


# Create only one pool for each unique database URL.
engine_hist = build_db_engine(db_url)
engine_live = (
    engine_hist
    if db_url2 == db_url
    else build_db_engine(db_url2)
)
ADMIN_ENGINE = (
    engine_hist
    if db_url1 == db_url
    else engine_live
    if db_url1 == db_url2
    else build_db_engine(db_url1)
)

# simple process-level debounce (survives hot reload)
_SENT_EMAIL_CACHE = set()


live_data_bi_bp = Blueprint("live_data_bi_bp", __name__)



# -----------------------------------------------------------------------------
# MAIN ROUTE: LIVE MTD vs PREVIOUS-MONTH-SAME-PERIOD BI
# # -----------------------------------------------------------------------------
def align_prev_curr_by_sku(prev_data, curr_data):
    prev_df = pd.DataFrame(prev_data)
    curr_df = pd.DataFrame(curr_data)

    # ---------------------------
    # HARD GUARD: SKU not ready yet
    # ---------------------------
    if "sku" not in prev_df.columns or "sku" not in curr_df.columns:
        # Data is still warming up (async pipelines)
        return [], []

    # Guard: both empty after ensuring sku exists
    if prev_df.empty and curr_df.empty:
        return [], []

    def normalize_sku(x):
        if x is None:
            return None
        try:
            x = str(x)
        except Exception:
            return None
        x = x.strip()
        if x.lower() in ("", "nan", "none", "null", "<na>", "nat"):
            return None
        return x

    # ---- normalize SKU safely ----
    for df in (prev_df, curr_df):
        df["sku"] = df["sku"].apply(normalize_sku)

    prev_df = prev_df[prev_df["sku"].notna()]
    curr_df = curr_df[curr_df["sku"].notna()]

    # ---- UNION of SKUs ----
    all_skus = set(prev_df["sku"]) | set(curr_df["sku"])

    # Guard: no valid SKUs yet
    if not all_skus:
        return [], []

    base = pd.DataFrame({"sku": list(all_skus)})

    prev_df = base.merge(prev_df, on="sku", how="left")
    curr_df = base.merge(curr_df, on="sku", how="left")

    # A previous-only SKU has a blank current name after the union. Keep its
    # known name in both periods instead of serializing pandas NaN to the API.
    for df in (prev_df, curr_df):
        if "product_name" not in df.columns:
            df["product_name"] = None
        df["product_name"] = df["product_name"].map(normalize_sku)
    previous_names = prev_df["product_name"].copy()
    prev_df["product_name"] = previous_names.combine_first(curr_df["product_name"]).fillna(prev_df["sku"])
    curr_df["product_name"] = curr_df["product_name"].combine_first(previous_names).fillna(curr_df["sku"])

    NUM_COLS = [
        "quantity",
        "net_sales",
        "product_sales",
        "profit",
        "asp",
        "unit_wise_profitability",
        "sales_mix",
    ]

    for c in NUM_COLS:
        if c in prev_df.columns:
            prev_df[c] = prev_df[c].fillna(0.0)
        if c in curr_df.columns:
            curr_df[c] = curr_df[c].fillna(0.0)

    return (
        prev_df.to_dict(orient="records"),
        curr_df.to_dict(orient="records"),
    )

def remove_total_rows(items):
    clean = []

    for r in items or []:
        sku = str(r.get("sku") or "").strip().upper()
        product_name = str(r.get("product_name") or "").strip().lower()

        if sku in ("TOTAL", "GRAND_TOTAL"):
            continue

        if product_name in ("total", "grand total"):
            continue

        clean.append(r)

    return clean


def _has_period_units(row):
    # Refund-only SKUs can have zero shipments but still affect the rolling P&L.
    for field in ("quantity", "shipment_quantity", "return_quantity", "refund_quantity",
                  "total_quantity", "net_quantity", "refund_sales"):
        try:
            if float(row.get(field) or 0) != 0:
                return True
        except (TypeError, ValueError):
            continue
    return False


def _filter_zero_unit_sku_rows(rows):
    return [
        row
        for row in rows or []
        if str(row.get("sku") or "").strip().upper() in {"TOTAL", "GRAND_TOTAL"}
        or str(row.get("product_name") or "").strip().lower()
        in {"total", "grand total"}
        or _has_period_units(row)
    ]


def _combine_global_last30_totals(us_totals, uk_totals, uk_to_usd_rate):
    ratio_fields = {
        "reimbursement_vs_cm2_margins",
        "reimbursement_vs_sales",
        "total_cm2_margins",
        "asp", "profit_percentage", "promotional_rebates_percentage",
        "refund_units_version", "monthly_cm2_authoritative",
    }
    unit_fields = {"quantity", "shipment_quantity", "return_quantity", "refund_quantity", "total_quantity", "net_quantity"}

    def number(value):
        try:
            return float(value or 0)
        except (TypeError, ValueError):
            return 0.0

    combined = {}
    for key in set(us_totals or {}) | set(uk_totals or {}):
        if key in ratio_fields:
            continue
        combined[key] = (
            number((us_totals or {}).get(key))
            + number((uk_totals or {}).get(key)) * (1.0 if key in unit_fields else float(uk_to_usd_rate))
        )

    net_reimbursement = number(
        combined.get(
            "net_reimbursement",
            combined.get("previous_net_reimbursement", combined.get("disbursement")),
        )
    )
    combined["net_reimbursement"] = net_reimbursement
    combined["current_net_reimbursement"] = net_reimbursement

    net_sales = number(combined.get("net_sales"))
    combined["total_quantity"] = number(combined.get("quantity")) - number(combined.get("return_quantity"))
    combined["asp"] = net_sales / combined["total_quantity"] if combined["total_quantity"] else 0.0
    combined["promotional_rebates_percentage"] = number(combined.get("promotional_rebates")) / net_sales * 100 if net_sales else 0.0
    combined["refund_units_version"] = 3
    total_cm2_profit = number(combined.get("total_cm2_profit"))
    combined["total_cm2_margins"] = (
        total_cm2_profit / net_sales * 100 if net_sales else 0.0
    )
    combined["reimbursement_vs_cm2_margins"] = (
        net_reimbursement / total_cm2_profit * 100 if total_cm2_profit else 0.0
    )
    combined["reimbursement_vs_sales"] = (
        net_reimbursement / net_sales * 100 if net_sales else 0.0
    )
    return combined


def _calculate_total_cm2_profit(cm2_profit, row):
    def number(value):
        try:
            return float(value or 0.0)
        except (TypeError, ValueError):
            return 0.0

    return (
        number(cm2_profit)
        - number(row.get("brand_spend"))
        - number(row.get("dealsvouchar_ads"))
        - abs(number(row.get("shipping_charges")))
        - abs(number(row.get("storage_fee")))
        + abs(number(row.get("lost_total")))
        - abs(number(row.get("fba_disposal")))
        - abs(number(row.get("platform_management_fees")))
        + abs(number(row.get("other_adjustment")))
    )


def _enrich_skuwise_period_rows(
    items, country, currency_code, ads_by_sku=None, user_id=None, period_end=None
):
    rows = [dict(row) for row in remove_total_rows(items) if isinstance(row, dict)]

    for row in rows:
        def number(value):
            try:
                return float(value or 0.0)
            except (TypeError, ValueError):
                return 0.0

        sku = str(row.get("sku") or "").strip()
        ads = (ads_by_sku or {}).get(sku, {})
        shipment_quantity = number(row.get("shipment_quantity", row.get("quantity")))
        refund_quantity = number(row.get("refund_quantity", row.get("return_quantity")))
        net_quantity = shipment_quantity - refund_quantity
        net_sales = number(row.get("net_sales"))
        profit = number(row.get("profit"))
        product_spend = number(ads.get("product_spend")) or number(row.get("product_spend"))
        display_spend = number(ads.get("display_spend")) or number(row.get("display_spend"))
        brand_spend = number(ads.get("brand_spend")) or number(row.get("brand_spend"))
        ads_spend = product_spend + display_spend
        if not ads_spend and not brand_spend:
            ads_spend = number(ads.get("ads_spend"))
        sp_ads_sales = number(ads.get("sp_ads_sales", row.get("sp_ads_sales")))
        sd_ads_sales = number(ads.get("sd_ads_sales", row.get("sd_ads_sales")))
        sb_ads_sales = number(ads.get("sb_ads_sales", row.get("sb_ads_sales")))
        ads_sale_amount = sp_ads_sales + sd_ads_sales + sb_ads_sales
        if not ads_sale_amount:
            ads_sale_amount = (
                number(ads.get("ads_sales"))
                or number(ads.get("sale_amount"))
                or number(row.get("ads_sale_amount"))
            )
        total_ads = ads_spend + brand_spend + number(row.get("dealsvouchar_ads"))
        cm2_profit = profit - ads_spend
        total_cm2_profit = _calculate_total_cm2_profit(cm2_profit, {
            **row,
            "brand_spend": brand_spend,
        })
        total_quantity = net_quantity
        reimbursement = number(row.get("current_net_reimbursement"))
        marketplace_fees = number(row.get("marketplace_fees")) or (
            abs(number(row.get("selling_fees"))) + abs(number(row.get("fba_fees")))
        )
        amazon_fees = number(row.get("amazon_fees")) or marketplace_fees
        net_taxes = number(row.get("net_taxes", row.get("tax")))
        net_credits = number(row.get("net_credits", row.get("credits")))
        misc_transaction = number(row.get("misc_transaction"))

        row.update({
            "quantity": shipment_quantity,
            "shipment_quantity": shipment_quantity,
            "refund_quantity": refund_quantity,
            "return_quantity": refund_quantity,
            "net_quantity": net_quantity,
            "total_quantity": net_quantity,
            "asp": net_sales / total_quantity if total_quantity else 0.0,
            "unit_wise_profitability": profit / total_quantity if total_quantity else 0.0,
            "marketplace_fees": marketplace_fees,
            "amazon_fees": amazon_fees,
            "net_taxes": net_taxes,
            "net_credits": net_credits,
            "tax": net_taxes,
            "credits": net_credits,
            "misc_transaction": misc_transaction,
            "other_transactions": (
                net_credits + misc_transaction - abs(net_taxes)
                if str(country).lower() == "us"
                else number(row.get("other_transactions", row.get("other_transaction_fees")))
            ),
            "advertising_fees": ads_spend,
            "product_spend": product_spend,
            "display_spend": display_spend,
            "brand_spend": brand_spend,
            "ads_spend": ads_spend,
            "ads_spend_raw": (
                number(ads.get("spend"))
                or number(row.get("ads_spend_raw"))
                or ads_spend
            ),
            "ads_clicks": number(ads.get("clicks", row.get("ads_clicks"))),
            "ads_impressions": number(ads.get("impressions", row.get("ads_impressions"))),
            "ads_sale_units": number(ads.get("sale_units", row.get("ads_sale_units"))),
            "ads_sale_amount": ads_sale_amount,
            "sp_ads_sales": sp_ads_sales,
            "sd_ads_sales": sd_ads_sales,
            "sb_ads_sales": sb_ads_sales,
            "ads_acos": ads_spend / ads_sale_amount * 100 if ads_sale_amount else 0.0,
            "ads_roas": ads_sale_amount / ads_spend if ads_spend else 0.0,
            "ads_conversion_rate": (
                number(ads.get("sale_units", row.get("ads_sale_units")))
                / number(ads.get("clicks", row.get("ads_clicks")))
                * 100
                if number(ads.get("clicks", row.get("ads_clicks")))
                else 0.0
            ),
            "acos": ads_spend / net_sales * 100 if net_sales else 0.0,
            "cm1_profit_per": profit / net_sales * 100 if net_sales else 0.0,
            "cm1_profit_per_unit": profit / net_quantity if net_quantity else 0.0,
            "cm2_profit": cm2_profit,
            "cm2_profit_per": cm2_profit / net_sales * 100 if net_sales else 0.0,
            "cm2_profit_per_unit": cm2_profit / net_quantity if net_quantity else 0.0,
            "profit_percentage": profit / net_sales * 100 if net_sales else 0.0,
            "promotional_rebates_percentage": (
                number(row.get("promotional_rebates")) / net_sales * 100
                if net_sales else 0.0
            ),
            "total_ads": total_ads,
            "total_cm2_profit": total_cm2_profit,
            "total_cm2_margins": total_cm2_profit / net_sales * 100 if net_sales else 0.0,
            "tacos_total_advertising_cost_of_sale": total_ads / net_sales * 100 if net_sales else 0.0,
            "reimbursement_vs_cm2_margins": (
                reimbursement / total_cm2_profit * 100 if total_cm2_profit else 0.0
            ),
            "reimbursement_vs_sales": reimbursement / net_sales * 100 if net_sales else 0.0,
        })

        row.setdefault("current_net_reimbursement", 0.0)
        row.setdefault("tax_and_credits", number(row.get("tax")) + number(row.get("credits")))
        for field in (
            "advertising_fees", "amazon_fees", "cogs", "customs_fee",
            "dealsvouchar_ads", "debt_payment", "disbursement", "fba_disposal",
            "fba_fees", "gross_sales", "net_sales", "profit", "gift_wrap_credits",
            "giftwrap_credits_tax", "long_term_storage_fee", "awd_storage_fee",
            "lost_total", "marketplace_facilitator_tax", "misc_transaction", "other",
            "other_transaction_fees", "other_transactions", "net_taxes", "net_credits",
            "other_adjustment", "placement_fee", "platform_fee", "platformfeenew",
            "platform_fee_inventory_storage", "platform_management_fees",
            "postage_credits", "product_sales", "product_sales_tax",
            "promotional_rebates_tax", "promotional_rebates", "refund_sales",
            "selling_fees", "shipment_fees", "shipment_sales", "shipping_charges",
            "shipping_credits_tax", "short_term_storage_fee", "storage_fee",
        ):
            row.setdefault(field, 0.0)
        row["ad_type"] = ads.get("ad_type", row.get("ad_type", ""))
        if period_end:
            row["month"] = period_end.strftime("%B").lower()
            row["year"] = period_end.year
        if not row.get("generated_at_utc"):
            row["generated_at_utc"] = datetime.now(timezone.utc).isoformat()
        if user_id is not None:
            row["user_id"] = int(user_id)
        row["country"] = country
        row["currency"] = currency_code

    period_net_sales = sum(
        float(row.get("net_sales", 0) or 0) for row in rows
    )
    for row in rows:
        net_sales = float(row.get("net_sales", 0) or 0)
        row["sales_mix"] = net_sales / period_net_sales * 100 if period_net_sales else 0.0

    return rows


def _apply_last30_account_totals(rows, totals):
    """Keep account-level fees on the total row, including fees without a SKU."""
    total = next((row for row in rows if str(row.get("sku") or "").strip().upper()
                  in {"TOTAL", "GRAND_TOTAL"}), None)
    if total is None:
        return
    # Account totals use the same refund-adjusted transaction window as the cards.
    total.update({key: value for key, value in totals.items()
                  if key not in {"quantity", "total_quantity", "net_quantity",
                                 "return_quantity", "refund_quantity", "asp"}
                  and not key.endswith("_per_unit")})
    if all(key in totals for key in ("quantity", "return_quantity", "total_quantity")):
        total.update(quantity=totals["quantity"], shipment_quantity=totals["quantity"],
                     return_quantity=totals["return_quantity"], refund_quantity=totals["return_quantity"],
                     total_quantity=totals["total_quantity"], net_quantity=totals["total_quantity"])
    for target, source in (
        ("ads_spend", "advertising_fees"),
        ("total_ads", "advertising_total"),
        ("current_net_reimbursement", "net_reimbursement"),
        ("tax", "net_taxes"),
        ("credits", "net_credits"),
    ):
        if source in totals:
            total[target] = totals[source]
    net_sales = float(total.get("net_sales", 0) or 0)
    quantity = float(total.get("total_quantity", total.get("quantity", 0)) or 0)
    total["asp"] = net_sales / quantity if quantity else 0.0
    total["net_sales_per_unit"] = total["asp"]
    total["gross_sales_per_unit"] = float(total.get("gross_sales", 0) or 0) / quantity if quantity else 0.0
    set_amazon_fee_percentage(total)
    total["total_cm2_margins"] = (
        float(total.get("total_cm2_profit", 0) or 0) / net_sales * 100
        if net_sales else 0.0
    )
    total["tacos_total_advertising_cost_of_sale"] = (
        float(total.get("total_ads", 0) or 0) / net_sales * 100
        if net_sales else 0.0
    )


def _align_last30_card_totals(payload):
    """Keep rolling charts, cards and the P&L total on the same finance totals."""
    aligned = payload.get("aligned_totals")
    if not isinstance(aligned, dict):
        return
    metrics = {}
    for label, source in (("current", "last30_totals"), ("previous", "previous_last30_totals")):
        totals = payload.get(source) or {}
        if "total_quantity" not in totals:
            return
        units = float(totals["total_quantity"] or 0)
        sales = float(totals.get("net_sales", 0) or 0)
        gross = float(totals.get("gross_sales", 0) or 0)
        ads = float(totals.get("advertising_total", totals.get("advertising_fees", 0)) or 0)
        cm2 = float(totals.get("total_cm2_profit", 0) or 0)
        promo = float(totals.get("promotional_rebates", 0) or 0)
        values = {
            "quantity": units, "gross_sales": gross, "net_sales": sales,
            "asp": sales / units if units else 0,
            "gross_sales_per_unit": gross / units if units else 0,
            "net_sales_per_unit": sales / units if units else 0,
            "advertising": ads, "cost_of_ads_per_unit": ads / units if units else 0,
            "tacos": ads / sales * 100 if sales else 0,
            "profit_cm2": cm2, "cm2_profit_per_unit": cm2 / units if units else 0,
            "profit_percentage": cm2 / sales * 100 if sales else 0,
            "promotional_rebates": promo,
            "promotional_rebates_percentage": promo / sales * 100 if sales else 0,
        }
        aligned.update({f"total_{label}_{key}": round(value, 2) for key, value in values.items()})
        metrics[label] = values
    for label, key in (("units", "quantity"), ("asp", "asp"), ("gross_sales", "gross_sales"),
                       ("net_sales", "net_sales"), ("advertising", "advertising"), ("tacos", "tacos"),
                       ("cm2_profit", "profit_cm2"), ("cm2_margin", "profit_percentage"),
                       ("promotions", "promotional_rebates")):
        current, previous = metrics["current"][key], metrics["previous"][key]
        if label == "promotions":
            current, previous = abs(current), abs(previous)
        aligned[f"{label}_change_percentage"] = round((current - previous) / abs(previous) * 100, 2) if previous else 0.0


def _build_skuwise_period_payload(
    items, country, currency_code, ads_by_sku=None, user_id=None, period_end=None
):
    rows = _enrich_skuwise_period_rows(
        items,
        country,
        currency_code,
        ads_by_sku=ads_by_sku,
        user_id=user_id,
        period_end=period_end,
    )
    if not rows:
        return []

    rows_with_total = _append_total_row(rows, country)
    total = rows_with_total[-1]
    shipment_quantity = float(total.get("shipment_quantity", total.get("quantity", 0)) or 0)
    refund_quantity = float(total.get("refund_quantity", total.get("return_quantity", 0)) or 0)
    net_quantity = shipment_quantity - refund_quantity
    net_sales = float(total.get("net_sales", 0) or 0)
    profit = float(total.get("profit", 0) or 0)
    cm2_profit = float(total.get("cm2_profit", 0) or 0)
    total_cm2_profit = float(total.get("total_cm2_profit", 0) or 0)
    ads_spend = float(total.get("ads_spend", 0) or 0)
    ads_sale_amount = float(total.get("ads_sale_amount", 0) or 0)
    ads_clicks = float(total.get("ads_clicks", 0) or 0)
    ads_sale_units = float(total.get("ads_sale_units", 0) or 0)
    total_ads = float(total.get("total_ads", 0) or 0)
    reimbursement = float(total.get("current_net_reimbursement", 0) or 0)
    total.update({
        "quantity": shipment_quantity,
        "shipment_quantity": shipment_quantity,
        "refund_quantity": refund_quantity,
        "return_quantity": refund_quantity,
        "net_quantity": net_quantity,
        "total_quantity": net_quantity,
        "asp": net_sales / net_quantity if net_quantity else 0.0,
        "unit_wise_profitability": profit / net_quantity if net_quantity else 0.0,
        "cm1_profit_per": profit / net_sales * 100 if net_sales else 0.0,
        "cm1_profit_per_unit": profit / net_quantity if net_quantity else 0.0,
        "cm2_profit_per": cm2_profit / net_sales * 100 if net_sales else 0.0,
        "cm2_profit_per_unit": cm2_profit / net_quantity if net_quantity else 0.0,
        "profit_percentage": profit / net_sales * 100 if net_sales else 0.0,
        "ads_acos": ads_spend / ads_sale_amount * 100 if ads_sale_amount else 0.0,
        "ads_roas": ads_sale_amount / ads_spend if ads_spend else 0.0,
        "ads_conversion_rate": ads_sale_units / ads_clicks * 100 if ads_clicks else 0.0,
        "acos": ads_spend / net_sales * 100 if net_sales else 0.0,
        "promotional_rebates_percentage": (
            float(total.get("promotional_rebates", 0) or 0) / net_sales * 100
            if net_sales else 0.0
        ),
        "total_cm2_margins": total_cm2_profit / net_sales * 100 if net_sales else 0.0,
        "tacos_total_advertising_cost_of_sale": total_ads / net_sales * 100 if net_sales else 0.0,
        "reimbursement_vs_cm2_margins": (
            reimbursement / total_cm2_profit * 100 if total_cm2_profit else 0.0
        ),
        "reimbursement_vs_sales": reimbursement / net_sales * 100 if net_sales else 0.0,
        "sales_mix": 100.0,
    })
    for row in rows_with_total:
        row["currency"] = currency_code
        set_amazon_fee_percentage(row)
    return rows_with_total


def _attach_unit_economics_comparison(
    response_payload,
    *,
    country,
    period_mode,
    selected_sku,
    selected_product=None,
    current_rows=None,
    previous_rows=None,
    current_ads_by_sku=None,
    previous_ads_by_sku=None,
    user_id=None,
    current_period_end=None,
    previous_period_end=None,
    promotions_placement="in_net_sales",
):
    """Attach a drawer-ready comparison built from the same live period SKU rows."""
    selected_sku = str(selected_sku or "").strip()
    selected_product = str(selected_product or "").strip()
    if not selected_sku and not selected_product:
        return

    from app.utils.sku_period_comparison import build_row_pair_comparison

    if country == "global":
        if period_mode == "last_30_days":
            current_rows = response_payload.get("skuwise_items_global") or []
            previous_rows = response_payload.get("previous_skuwise_items_global") or []
        else:
            pair = response_payload.get("skuwise_items") or {}
            current_rows = pair.get("current_global") or []
            previous_rows = pair.get("previous_global") or []
    elif period_mode == "last_30_days":
        current_rows = response_payload.get("skuwise_items") or []
        previous_rows = response_payload.get("previous_skuwise_items") or []
    elif country != "global":
        currency_code = str(response_payload.get("currency") or "USD").upper()
        try:
            current_rows = _enrich_skuwise_period_rows(
                current_rows or [], country, currency_code,
                ads_by_sku=current_ads_by_sku, user_id=user_id, period_end=current_period_end,
            )
            previous_rows = _enrich_skuwise_period_rows(
                previous_rows or [], country, currency_code,
                ads_by_sku=previous_ads_by_sku, user_id=user_id, period_end=previous_period_end,
            )
        except Exception:
            # Keep the live dashboard response healthy if optional drawer enrichment
            # encounters a SKU row shape it does not recognize.
            current_app.logger.exception("Unit Economics live SKU enrichment failed")
            current_rows = current_rows or []
            previous_rows = previous_rows or []

    if country == "global" or selected_sku.lower().startswith("product:"):
        if selected_sku.lower().startswith("product:"):
            selected_sku = selected_sku.split(":", 1)[1].strip()
        identity_field = "product_name"
    else:
        if selected_sku.lower().startswith("sku:"):
            selected_sku = selected_sku.split(":", 1)[1].strip()
        identity_field = "sku"

    def find_row(rows):
        target = selected_sku.casefold()
        def row_identity(row):
            if identity_field == "product_name":
                return row.get("product_name")
            return row.get("sku") or row.get("seller_sku") or row.get("merchant_sku") or row.get("SKU")
        return next((row for row in rows or []
                     if str(row_identity(row) or "").strip().casefold() == target), None) if target else None

    row_a, row_b = find_row(current_rows), find_row(previous_rows)
    if (not row_a or not row_b) and selected_product:
        product_target = selected_product.casefold()
        row_a = row_a or next((row for row in current_rows or []
                               if str(row.get("product_name") or "").strip().casefold() == product_target), None)
        row_b = row_b or next((row for row in previous_rows or []
                               if str(row.get("product_name") or "").strip().casefold() == product_target), None)
    if not row_a or not row_b:
        response_payload["unit_economics_comparison"] = None
        return

    current_month = date.today().strftime("%Y-%m")
    if period_mode == "last_30_days":
        label_a, label_b = "Last 30 Days", "Previous 30 Days"
    else:
        labels = response_payload.get("periods") or {}
        label_a = (labels.get("current_mtd") or {}).get("label") or "Current MTD"
        label_b = (labels.get("previous") or {}).get("label") or "Previous MTD"
    try:
        response_payload["unit_economics_comparison"] = build_row_pair_comparison(
            row_a,
            row_b,
            country,
            response_payload.get("currency") or "USD",
            current_month,
            label_a,
            label_b,
            promotions_placement,
        )
    except Exception:
        current_app.logger.exception("Unit Economics comparison formatting failed")
        response_payload["unit_economics_comparison"] = None


def _build_unit_economics_comparisons(
    current_rows,
    previous_rows,
    *,
    country,
    currency,
    label_a,
    label_b,
    current_ads_by_sku=None,
    previous_ads_by_sku=None,
    user_id=None,
    current_period_end=None,
    previous_period_end=None,
    promotions_placement="in_net_sales",
):
    """Build drawer-ready comparisons for each SKU so clients can use saved data."""
    from app.utils.sku_period_comparison import build_row_pair_comparison

    global_market = str(country).lower() == "global"
    currency_code = (
        currency.get("code") if isinstance(currency, dict) else currency
    ) or "USD"
    currency_code = str(currency_code).upper()
    if not global_market:
        current_rows = _enrich_skuwise_period_rows(
            current_rows or [], country, currency_code,
            ads_by_sku=current_ads_by_sku, user_id=user_id, period_end=current_period_end,
        )
        previous_rows = _enrich_skuwise_period_rows(
            previous_rows or [], country, currency_code,
            ads_by_sku=previous_ads_by_sku, user_id=user_id, period_end=previous_period_end,
        )

    def identity(row):
        value = row.get("product_name") if global_market else (
            row.get("sku") or row.get("seller_sku") or row.get("merchant_sku") or row.get("SKU")
        )
        value = str(value or "").strip()
        if not value or value.lower() in {"total", "grand total", "others", "-", "nan", "none"}:
            return ""
        return f"product:{value.casefold()}" if global_market else f"sku:{value.casefold()}"

    previous_by_identity = {
        identity(row): row for row in (previous_rows or []) if identity(row)
    }
    maximum = date.today().strftime("%Y-%m")
    comparisons = {}
    for row in current_rows or []:
        key = identity(row)
        previous_row = previous_by_identity.get(key)
        if not key or not previous_row:
            continue
        comparison = build_row_pair_comparison(
            row, previous_row, country, currency_code, maximum,
            label_a, label_b, promotions_placement,
        )
        if comparison:
            comparisons[key] = comparison
    return comparisons


def fetch_global_previous_mtd_ads_from_adsdaily(
    user_id: int,
    prev_start: date,
    prev_end: date,
    curr_end: date,
) -> tuple[dict, dict]:
    """
    For GLOBAL previous MTD ads:
    - Read UK previous MTD ads from adsdaily
    - Read US previous MTD ads from adsdaily
    - Convert UK ads to USD
    - Map SKU -> product_name
    - Aggregate by product_name because Global uses product_name as key
    """

    # ✅ previous MTD adsdaily maps by SKU
    uk_ads_map, uk_ads_totals = fetch_adsdaily_sku_mtd_ads(
        user_id=user_id,
        country="uk",
        start_date=prev_start,
        end_date=prev_end,
    )

    us_ads_map, us_ads_totals = fetch_adsdaily_sku_mtd_ads(
        user_id=user_id,
        country="us",
        start_date=prev_start,
        end_date=prev_end,
    )

    # ✅ convert UK GBP ads to USD
    uk_to_usd_rate = fetch_conversion_rate(
        country="us",
        year=curr_end.year,
        month_name=month_name[curr_end.month].lower(),
        user_currency="gbp",
        selected_currency="usd",
    ) or 1.0

    sku_map_df = fetch_sku_product_mapping(user_id)

    sku_to_product = {}

    if sku_map_df is not None and not sku_map_df.empty:
        sku_map_df = sku_map_df.copy()
        sku_map_df["sku"] = sku_map_df["sku"].astype(str).str.strip()

        if "product_name" in sku_map_df.columns:
            for _, r in sku_map_df.iterrows():
                sku = str(r.get("sku") or "").strip()
                product_name = str(r.get("product_name") or "").strip()

                if sku and product_name:
                    sku_to_product[sku] = product_name

    product_ads_map = {}

    def add_ads(country_key: str, ads_map: dict, conversion_rate: float):
        for sku, metrics in (ads_map or {}).items():
            sku = str(sku or "").strip()
            if not sku:
                continue

            product_name = sku_to_product.get(sku, sku)
            product_key = product_name.strip().lower()

            if not product_key:
                continue

            ads_spend = float((metrics or {}).get("ads_spend") or 0.0) * conversion_rate

            if product_key not in product_ads_map:
                product_ads_map[product_key] = {
                    "product_name": product_name,
                    "ads_spend": 0.0,
                    "source": {
                        "uk_adsdaily": uk_ads_totals.get("source_table"),
                        "us_adsdaily": us_ads_totals.get("source_table"),
                        "uk_to_usd_rate": uk_to_usd_rate,
                    },
                }

            product_ads_map[product_key]["ads_spend"] += ads_spend

    # UK converted to USD
    add_ads("uk", uk_ads_map, uk_to_usd_rate)

    # US already USD
    add_ads("us", us_ads_map, 1.0)

    for product_key in product_ads_map:
        product_ads_map[product_key]["ads_spend"] = round(
            product_ads_map[product_key]["ads_spend"],
            2,
        )

    totals = {
        "ads_spend": round(
            sum(float(v.get("ads_spend") or 0.0) for v in product_ads_map.values()),
            2,
        ),
        "uk_ads_spend_raw": uk_ads_totals.get("ads_spend", 0.0),
        "uk_ads_spend_usd": round(float(uk_ads_totals.get("ads_spend") or 0.0) * uk_to_usd_rate, 2),
        "us_ads_spend": us_ads_totals.get("ads_spend", 0.0),
        "uk_to_usd_rate": uk_to_usd_rate,
        "uk_source_table": uk_ads_totals.get("source_table"),
        "us_source_table": us_ads_totals.get("source_table"),
        "start_date": prev_start.isoformat(),
        "end_date": prev_end.isoformat(),
    }

    return product_ads_map, totals




def fetch_current_global_monthly_ads_cm2(
    user_id: int,
    year: int,
    month: int,
) -> tuple[dict, dict]:
    """
    Reads CURRENT global monthly table:
      skuwisemonthly_{user_id}_global_{month_name}{year}_table

    Productwise:
      ads_spend              -> from product rows
      cm2_profit             -> from product rows
      cm2_profit_per_unit    -> from product rows

    Overall/total:
      cm2_profit             -> from TOTAL row column total_cm2_profit
    """

    month_str = month_name[int(month)].lower()
    table_name = f"skuwisemonthly_{int(user_id)}_global_{month_str}{int(year)}_table"

    empty_totals = {
        "ads_spend": 0.0,
        "cm2_profit": 0.0,
        "total_cm2_profit": 0.0,
        "cm2_profit_per_unit": 0.0,
        "source_table": table_name,
        "cm2_profit_source_column": None,
    }

    try:
        with engine_hist.connect() as conn:
            exists = conn.execute(
                text("SELECT to_regclass(:table_name)"),
                {"table_name": f"public.{table_name}"},
            ).scalar()

            if not exists:
                return {}, empty_totals

            df = pd.read_sql(
                text(f'SELECT * FROM public."{table_name}"'),
                conn,
            )

    except Exception as e:
        return {}, empty_totals

    if df is None or df.empty or "product_name" not in df.columns:
        return {}, empty_totals

    df = df.copy()

    if "sku" not in df.columns:
        df["sku"] = ""

    # ✅ Make sure required columns exist before splitting Total/Product rows
    for col in [
        "ads_spend",
        "cm2_profit",
        "cm2_profit_per_unit",
        "total_cm2_profit",
        "total_quantity",
        "quantity",
    ]:
        if col not in df.columns:
            df[col] = 0.0

        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)

    product_name_series = (
        df["product_name"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.lower()
    )

    sku_series = (
        df["sku"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.lower()
    )

    total_mask = (
        product_name_series.isin(["total", "totals", "grand total", "grand_total"])
        | sku_series.isin(["total", "totals", "grand total", "grand_total"])
    )

    # ✅ IMPORTANT:
    # Keep Total row separately BEFORE removing it from productwise rows.
    total_row_df = df[total_mask].copy()

    # ✅ Productwise rows only
    product_df = df[~total_mask].copy()

    product_df["product_key"] = (
        product_df["product_name"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.lower()
    )

    product_df = product_df[product_df["product_key"] != ""].copy()

    product_map = {}

    if not product_df.empty:
        grouped = (
            product_df.groupby("product_key", as_index=False)
            .agg({
                "ads_spend": "sum",
                "cm2_profit": "sum",
                "cm2_profit_per_unit": "sum",
                "total_quantity": "sum",
                "quantity": "sum",
            })
        )

        for _, r in grouped.iterrows():
            product_key = str(r.get("product_key") or "").strip().lower()
            if not product_key:
                continue

            units = float(r.get("total_quantity") or r.get("quantity") or 0.0)

            # ✅ Productwise CM2 from product row column cm2_profit
            cm2_profit = float(r.get("cm2_profit") or 0.0)

            # ✅ Productwise CM2/unit from product row column cm2_profit_per_unit
            cm2_profit_per_unit = float(r.get("cm2_profit_per_unit") or 0.0)

            if not cm2_profit_per_unit and units:
                cm2_profit_per_unit = cm2_profit / units

            product_map[product_key] = {
                "ads_spend": round(float(r.get("ads_spend") or 0.0), 2),
                "cm2_profit": round(cm2_profit, 2),
                "cm2_profit_per_unit": round(cm2_profit_per_unit, 2),
                "source_table": table_name,
            }

    # ✅ Productwise ads can be summed from product rows
    total_ads = sum(
        float(v.get("ads_spend") or 0.0)
        for v in product_map.values()
    )

    # ✅ Overall CM2 must come from TOTAL row column total_cm2_profit
    total_cm2 = 0.0
    cm2_source_column = "productwise_cm2_profit_sum_fallback"

    if not total_row_df.empty:
        total_cm2 = float(
            pd.to_numeric(
                total_row_df["total_cm2_profit"],
                errors="coerce",
            ).fillna(0.0).sum()
        )

        cm2_source_column = "total_cm2_profit"

    # ✅ Fallback only if Total row/column is missing or zero
    if not total_cm2:
        total_cm2 = sum(
            float(v.get("cm2_profit") or 0.0)
            for v in product_map.values()
        )

    # ✅ Total units preferably from Total row
    if not total_row_df.empty:
        total_units = float(
            pd.to_numeric(
                total_row_df["total_quantity"],
                errors="coerce",
            ).fillna(0.0).sum()
        )

        if not total_units:
            total_units = float(
                pd.to_numeric(
                    total_row_df["quantity"],
                    errors="coerce",
                ).fillna(0.0).sum()
            )
    else:
        total_units = float(
            product_df["total_quantity"].sum()
            or product_df["quantity"].sum()
            or 0.0
        )

    totals = {
        "ads_spend": round(total_ads, 2),

        # ✅ This key is what your AI/business summary expects
        "cm2_profit": round(total_cm2, 2),

        # ✅ Keep explicit raw total key also for debugging/frontend
        "total_cm2_profit": round(total_cm2, 2),

        "cm2_profit_per_unit": round(total_cm2 / total_units, 2) if total_units else 0.0,
        "source_table": table_name,
        "cm2_profit_source_column": cm2_source_column,
    }

    return product_map, totals


def attach_current_global_ads_cm2_to_rows(
    rows: list[dict],
    current_map: dict,
) -> list[dict]:
    output = []

    for row in rows or []:
        row = dict(row)

        product_key = str(row.get("product_name") or "").strip().lower()
        metrics = current_map.get(product_key, {}) if product_key else {}

        row["ads_spend"] = float(metrics.get("ads_spend", row.get("ads_spend") or 0.0))
        row["cm2_profit"] = float(metrics.get("cm2_profit", row.get("cm2_profit") or 0.0))
        row["cm2_profit_per_unit"] = float(
            metrics.get("cm2_profit_per_unit", row.get("cm2_profit_per_unit") or 0.0)
        )

        output.append(row)

    return output


def attach_previous_global_ads_to_rows(
    rows: list[dict],
    previous_ads_map: dict,
) -> list[dict]:
    """
    Attach ONLY previous ads_spend from adsdaily-derived global previous MTD.
    Do not overwrite previous CM2 here.
    """

    output = []

    for row in rows or []:
        row = dict(row)

        product_key = str(row.get("product_name") or "").strip().lower()
        metrics = previous_ads_map.get(product_key, {}) if product_key else {}

        row["ads_spend"] = float(metrics.get("ads_spend", row.get("ads_spend") or 0.0))

        output.append(row)

    return output

def attach_previous_global_calculated_cm2_to_rows(
    rows: list[dict],
) -> list[dict]:
    """
    Calculate previous productwise CM2 for Global.

    Formula:
      previous_cm2_profit = previous_cm1_profit - previous_ads_spend
      previous_cm2_profit_per_unit = previous_cm2_profit / previous_units

    Input rows must already have:
      profit      -> previous CM1 profit
      ads_spend  -> previous ads spend from adsdaily
      quantity or total_quantity -> previous units
    """

    output = []

    for row in rows or []:
        row = dict(row)

        try:
            previous_cm1_profit = float(row.get("profit") or 0.0)
        except Exception:
            previous_cm1_profit = 0.0

        try:
            previous_ads_spend = float(row.get("ads_spend") or 0.0)
        except Exception:
            previous_ads_spend = 0.0

        try:
            previous_units = float(
                row.get("total_quantity")
                or row.get("quantity")
                or 0.0
            )
        except Exception:
            previous_units = 0.0

        previous_cm2_profit = previous_cm1_profit - previous_ads_spend

        previous_cm2_profit_per_unit = (
            previous_cm2_profit / previous_units
            if previous_units
            else 0.0
        )

        # calculate_growth() reads these generic names from previous rows
        # and converts them into cm2_profit_prev / cm2_profit_per_unit_prev.
        row["cm2_profit"] = round(previous_cm2_profit, 2)
        row["cm2_profit_per_unit"] = round(previous_cm2_profit_per_unit, 2)

        row["cm2_profit_source"] = "previous_profit_minus_adsdaily_ads"
        row["cm2_profit_formula"] = "profit - ads_spend"

        output.append(row)

    return output




def build_zero_current_rows_from_previous(prev_data):
    """
    If current month has no sales yet, keep previous SKUs visible
    and set all current-month values to 0.
    """
    rows = []

    for r in prev_data or []:
        sku = r.get("sku")
        if not sku:
            continue

        sku_text = str(sku).strip()

        if sku_text.lower() in ("", "none", "nan", "null", "total", "grand_total", "grand total"):
            continue

        rows.append({
            "sku": sku_text,
            "product_name": r.get("product_name") or sku_text,

            "quantity": 0.0,
            "total_quantity": 0.0,
            "net_sales": 0.0,
            "product_sales": 0.0,
            "gross_sales": 0.0,
            "profit": 0.0,
            "asp": 0.0,
            "unit_wise_profitability": 0.0,
            "sales_mix": 0.0,

            "cogs": 0.0,
            "selling_fees": 0.0,
            "fba_fees": 0.0,
            "tax_and_credits": 0.0,
            "platform_fee": 0.0,
            "advertising": 0.0,
            "ads_spend": 0.0,
            "cm2_profit": 0.0,
            "rembursement_fee": 0.0,
            "reimbursement_fee": 0.0,
        })

    return rows

def align_prev_curr_by_product_name(prev_data, curr_data):
    prev_df = pd.DataFrame(prev_data or [])
    curr_df = pd.DataFrame(curr_data or [])

    if "product_name" not in prev_df.columns:
        prev_df["product_name"] = None

    if "product_name" not in curr_df.columns:
        curr_df["product_name"] = None

    def clean_name(x):
        if x is None:
            return None

        x = str(x).strip().lower()

        if x in ("", "0", "nan", "none", "null", "total", "grand total"):
            return None

        return x

    prev_df["product_name"] = prev_df["product_name"].apply(clean_name)
    curr_df["product_name"] = curr_df["product_name"].apply(clean_name)

    prev_df = prev_df[prev_df["product_name"].notna()]
    curr_df = curr_df[curr_df["product_name"].notna()]

    # ✅ Before merge: normalize quantity source
    for df in (prev_df, curr_df):
        if "total_quantity" in df.columns:
            df["quantity"] = pd.to_numeric(df["total_quantity"], errors="coerce").fillna(0.0)
        elif "quantity" in df.columns:
            df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").fillna(0.0)
        else:
            df["quantity"] = 0.0

    all_products = set(prev_df["product_name"]) | set(curr_df["product_name"])

    if not all_products:
        return [], []

    base = pd.DataFrame({"product_name": list(all_products)})

    prev_df = base.merge(prev_df, on="product_name", how="left")
    curr_df = base.merge(curr_df, on="product_name", how="left")

    numeric_cols = [
    "total_quantity",
    "quantity",
    "net_sales",
    "product_sales",
    "gross_sales",
    "profit",
    "asp",
    "unit_wise_profitability",
    "sales_mix",
    "advertising",
    "platform_fee",
    "ads_spend",
    "cm2_profit",
    "cm2_profit_per_unit",  # ✅ add this
    "selling_fees",
    "fba_fees",
    "tax_and_credits",
    ]

    for c in numeric_cols:
        if c in prev_df.columns:
            prev_df[c] = pd.to_numeric(prev_df[c], errors="coerce").fillna(0.0)

        if c in curr_df.columns:
            curr_df[c] = pd.to_numeric(curr_df[c], errors="coerce").fillna(0.0)

    # ✅ After merge: final source of truth for Units
    # calculate_growth() reads "quantity", so force quantity from total_quantity here.
    for df in (prev_df, curr_df):
        if "total_quantity" in df.columns:
            df["quantity"] = pd.to_numeric(df["total_quantity"], errors="coerce").fillna(0.0)
        elif "quantity" in df.columns:
            df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").fillna(0.0)
        else:
            df["quantity"] = 0.0

        qty_nonzero = df["quantity"].replace(0, np.nan)

        # ✅ Recalculate ASP and unit profitability from corrected units
        if "net_sales" in df.columns:
            df["asp"] = (df["net_sales"] / qty_nonzero).replace([np.inf, -np.inf], np.nan).fillna(0.0)

        if "profit" in df.columns:
            df["unit_wise_profitability"] = (
                df["profit"] / qty_nonzero
            ).replace([np.inf, -np.inf], np.nan).fillna(0.0)

    return (
        prev_df.replace({np.nan: None}).to_dict(orient="records"),
        curr_df.replace({np.nan: None}).to_dict(orient="records"),
    )

def build_global_country_recommendations(
    *,
    user_id,
    country,
    prev_items,
    curr_items,
    user_objective,
    currency_symbol="$",
    anchor_year=None,
    anchor_month=None,
    analysis=None,
    chatbot_client=None,
):
    """
    Builds country-specific recommendations for global Live BI.

    Important:
    - Recommendations stay separate for UK and US.
    - recommendation comes from Excel rule override, same as single-country flow.
    - ads_recommendation, inventory_recommendation, journey_summary come from Prompt-2.
    - rendered_action is included for UI compatibility.
    """

    prev_aligned, curr_aligned = align_prev_curr_by_sku(
        prev_items,
        curr_items,
    )

    if not curr_aligned:
        return {}

    growth_data = calculate_growth(
        prev_aligned,
        curr_aligned,
        key="sku",
    )

    existing_sorted = sorted(
        [
            r for r in growth_data
            if r.get("Sales Mix (Current)") is not None
        ],
        key=lambda x: x["Sales Mix (Current)"],
        reverse=True,
    )

    total_sales_mix = sum(
        r.get("Sales Mix (Current)") or 0
        for r in existing_sorted
    )

    cumulative = 0.0
    top_80 = []

    for r in existing_sorted:
        mix = r.get("Sales Mix (Current)") or 0
        proportion = cumulative / total_sales_mix if total_sales_mix else 0

        if proportion <= 0.8:
            top_80.append(r)
            cumulative += mix

    growth_intent = user_objective.get("growth_intent", "balanced")
    profit_priority = user_objective.get("profit_priority", "protect_growth")

    # -------------------------------------------------
    # 1. Build live context, same style as single country
    # -------------------------------------------------
    sku_live_context = []

    for growth_row in top_80:
        sku = growth_row.get("sku")
        if not sku:
            continue

        sku_live_context.append({
            "sku": sku,
            "quantity": {
                "previous": growth_row.get("quantity_prev"),
                "current": growth_row.get("quantity_curr"),
            },
            "asp": {
                "previous": growth_row.get("asp_prev"),
                "current": growth_row.get("asp_curr"),
            },
            "net_sales": {
                "previous": growth_row.get("net_sales_prev"),
                "current": growth_row.get("net_sales_curr"),
            },
            "cm1_profit": {
                "previous": growth_row.get("profit_prev"),
                "current": growth_row.get("profit_curr"),
            },
            "cm2_profit": {
                "previous": growth_row.get("cm2_profit_prev", 0),
                "current": growth_row.get("cm2_profit_curr", 0),
                "growth_pct": growth_row.get("cm2_profit_growth_pct", 0),
            },
            "cm2_profit_per_unit": {
                "previous": growth_row.get("cm2_profit_per_unit_prev", 0),
                "current": growth_row.get("cm2_profit_per_unit_curr", 0),
            },
            "cm2_margin": {
                "previous": growth_row.get("cm2_margin_prev", 0),
                "current": growth_row.get("cm2_margin_curr", 0),
            },
            "ads": {
                "spend_previous": growth_row.get("ads_spend_prev", 0),
                "spend_current": growth_row.get("ads_spend_curr", 0),
                "spend_growth_pct": growth_row.get("ads_spend_growth_pct", 0),

                "sales_previous": growth_row.get("ads_sales_prev", 0),
                "sales_current": growth_row.get("ads_sales_curr", 0),
                "sales_growth_pct": growth_row.get("ads_sales_growth_pct", 0),

                "roas_previous": growth_row.get("roas_prev", 0),
                "roas_current": growth_row.get("roas_curr", 0),

                "acos_previous": growth_row.get("ads_acos_prev", 0),
                "acos_current": growth_row.get("ads_acos_curr", 0),

                "clicks_growth_pct": (growth_row.get("mtd_ads_change") or {}).get("clicks_pct", 0),
            },
            "profit_per_unit": {
                "previous": growth_row.get("unit_wise_profitability_prev"),
                "current": growth_row.get("unit_wise_profitability_curr"),
            },
            "movement_intensity": {
                "units": (growth_row.get("Unit Growth (%)") or {}).get("value"),
                "asp": (growth_row.get("ASP Growth (%)") or {}).get("value"),
                "net_sales": (growth_row.get("Net Sales Growth (%)") or {}).get("value"),
                "cm1_profit": (growth_row.get("CM1 Profit Impact (%)") or {}).get("value"),
                "profit_per_unit": (growth_row.get("Profit Per Unit (%)") or {}).get("value"),
            },
        })

    # -------------------------------------------------
    # 2. Excel recommendations, same as single-country override
    # -------------------------------------------------
    excel_live_recommendations = {}

    for row in sku_live_context:
        sku = row.get("sku")
        if not sku:
            continue

        rec = get_excel_recommendation_from_live_context(
            sku_live_row=row,
            growth_intent=growth_intent,
            profit_priority=profit_priority,
        )

        if rec is None:
            rec_text = "Monitor performance"
        else:
            try:
                rec_text = "Monitor performance" if pd.isna(rec) else str(rec)
            except Exception:
                rec_text = str(rec)

        excel_live_recommendations[sku] = rec_text

    # -------------------------------------------------
    # 3. Inventory flags for this country
    # -------------------------------------------------
    try:
        sku_inventory_flags = generate_sku_inventory_flags(
            user_id=user_id,
            country=country,
            focus_skus=[r.get("sku") for r in top_80],
        )
    except Exception as e:
        sku_inventory_flags = {}

    # -------------------------------------------------
    # 4. Ads context for this country
    # -------------------------------------------------
    sku_ads_context = []

    for r in top_80:
        sku = r.get("sku")
        if not sku:
            continue

        sku_ads_context.append({
            "sku": sku,
            "ads_spend_curr": r.get("ads_spend_curr", 0),
            "acos_curr": r.get("acos_curr", 0),
            "cm2_profit_curr": r.get("cm2_profit_curr", 0),
            "cm2_margin_curr": r.get("cm2_margin_curr", 0),
            "net_sales_curr": r.get("net_sales_curr", 0),
        })

    ads_monthly = {
        "total_ads_spend": sum(float(r.get("ads_spend_curr") or 0) for r in top_80),
        "total_cm2_profit": sum(float(r.get("cm2_profit_curr") or 0) for r in top_80),
    }

    # -------------------------------------------------
    # 5. SKU time series for journey_summary
    # -------------------------------------------------
    sku_time_series = {}

    for r in top_80:
        sku = r.get("sku")
        if not sku:
            continue

        try:
            sku_time_series[sku] = build_rolling_sku_series(
                user_id=user_id,
                country=country,
                sku=sku,
                anchor_year=anchor_year,
                anchor_month=anchor_month,
            )
        except Exception as e:
            pass

    # -------------------------------------------------
    # 6. Prompt-2 strategy for ads/inventory/journey
    # -------------------------------------------------
    strategy_parsed = {}

    try:
        strategy_raw = run_prompt_2_strategy(
            analysis_insights=analysis or {},
            objective_v2=user_objective,
            focus_skus=[r.get("sku") for r in top_80],
            sku_time_series=sku_time_series,
            inventory_alerts={},
            sku_inventory_flags=sku_inventory_flags,
            country=country,
            sku_ads_context=sku_ads_context,
            sku_live_context=sku_live_context,
            ads_monthly=ads_monthly,
            remaining_skus_context={},
            chatbot_client=chatbot_client,
        )

        strategy_parsed = json.loads(strategy_raw) if strategy_raw else {}

    except Exception as e:
        strategy_parsed = {}

    sku_strategy_actions = strategy_parsed.get("sku_actions", {}) or {}

    # -------------------------------------------------
    # 7. Build final country recommendations
    # -------------------------------------------------
    recommended_actions = {}

    for growth_row in top_80:
        sku = growth_row.get("sku")
        if not sku:
            continue

        sku_strategy = sku_strategy_actions.get(sku, {}) or {}

        recommendation_text = excel_live_recommendations.get(
            sku,
            sku_strategy.get("recommendation", "Monitor performance"),
        )

        def _safe_optional_text(value, fallback):
            if value is None:
                return fallback

            try:
                if pd.isna(value):
                    return fallback
            except Exception:
                pass

            value = str(value).strip()

            if value.lower() in ("", "0", "0.0", "nan", "none", "null"):
                return fallback

            return value


        def _safe_journey_list(value):
            if value is None:
                return []

            try:
                if pd.isna(value):
                    return []
            except Exception:
                pass

            if isinstance(value, list):
                return [str(x) for x in value if x]

            if isinstance(value, str):
                value = value.strip()
                if value.lower() in ("", "0", "0.0", "nan", "none", "null"):
                    return []
                return [value]

            return []


        ads_recommendation = _safe_optional_text(
            sku_strategy.get("ads_recommendation"),
            fallback="not coming.",
        )

        inventory_recommendation = _safe_optional_text(
            sku_strategy.get("inventory_recommendation"),
            fallback="not coming.",
        )

        journey_summary = _safe_journey_list(
            sku_strategy.get("journey_summary")
        )

        rendered_action = render_live_recommended_action(
            growth_row=growth_row,
            recommendation=recommendation_text,
            ads_recommendation=ads_recommendation,
            inventory_recommendation=inventory_recommendation,
            journey_summary=journey_summary,
            currency_symbol=currency_symbol,
        )

        recommended_actions[sku] = {
            "country": country,
            "sku": sku,
            "product_name": growth_row.get("product_name"),

            # separate fields
            "recommendation": recommendation_text,
            "ads_recommendation": ads_recommendation,
            "inventory_recommendation": inventory_recommendation,
            "journey_summary": journey_summary,

            # full old-style rendered text
            "rendered_action": rendered_action,

            # useful for frontend cards
            "growth_row": growth_row,
        }

    return recommended_actions

def read_saved_country_recommendations(user_id, country, year, month, curr_items):
    """Reuse country insights during a Global data merge without calling AI."""
    with engine_hist.connect() as conn:
        saved = conn.execute(text("""
            SELECT payload FROM public.live_dashboard_cache
            WHERE user_id = :user_id AND country = :country
              AND year = :year AND month = :month
            ORDER BY saved_at DESC LIMIT 1
        """), {"user_id": user_id, "country": country,
                 "year": int(year), "month": int(month)}).mappings().first()
    payload = saved.get("payload") if saved else {}
    bi = (payload or {}).get("liveBiPayload") or {}
    strategies = bi.get("sku_strategy_actions") or {}
    rendered = bi.get("recommended_actions_mtd") or {}
    names = {str(row.get("sku") or ""): row.get("product_name") for row in curr_items}
    actions = {}
    for sku, action in strategies.items():
        if not isinstance(action, dict):
            continue
        actions[sku] = {**action, "sku": sku, "country": country,
                        "product_name": names.get(sku) or action.get("product_name") or sku,
                        "rendered_action": rendered.get(sku, "")}
    return actions


def build_global_product_journey_from_country_actions(
    uk_actions,
    us_actions,
    generate_ai=True,
    chatbot_client=None,
):
    """
    Combines UK + US journey_summary by product_name.

    Output shape:
    {
        "passion fruit": {
            "product_name": "Passion Fruit",
            "journey_comparison": [...],
            "uk": {...},
            "us": {...}
        }
    }
    """

    product_journey = {}

    def _safe_product_name(value, fallback):
        if value is None:
            return fallback

        try:
            if pd.isna(value):
                return fallback
        except Exception:
            pass

        value = str(value).strip()

        if value.lower() in ("", "0", "0.0", "nan", "none", "null"):
            return fallback

        return value

    def _safe_journey_list(value):
        if value is None:
            return []

        try:
            if pd.isna(value):
                return []
        except Exception:
            pass

        if isinstance(value, list):
            return [str(x) for x in value if x]

        if isinstance(value, str):
            value = value.strip()
            if value.lower() in ("", "0", "0.0", "nan", "none", "null"):
                return []
            return [value]

        return []

    def add_country_actions(country, actions):
        for sku, action in (actions or {}).items():
            product_name = _safe_product_name(
                action.get("product_name"),
                fallback=str(sku),
            )

            product_key = product_name.strip().lower()

            if product_key not in product_journey:
                product_journey[product_key] = {
                    "product_name": product_name,
                    "uk": {},
                    "us": {},
                    "journey_comparison": [],
                }

            journey_summary = _safe_journey_list(action.get("journey_summary"))

            product_journey[product_key][country][sku] = {
                "sku": sku,
                "journey_summary": journey_summary,
                "recommendation": action.get("recommendation"),
                "ads_recommendation": action.get("ads_recommendation"),
                "inventory_recommendation": action.get("inventory_recommendation"),
                "growth_row": action.get("growth_row", {}),
            }

    add_country_actions("uk", uk_actions)
    add_country_actions("us", us_actions)

    for product_key, product_data in product_journey.items():
        if not generate_ai:
            continue
        product_data["journey_comparison"] = build_global_journey_comparison_for_product(
            product_name=product_data.get("product_name"),
            uk_data=product_data.get("uk", {}),
            us_data=product_data.get("us", {}),
            chatbot_client=chatbot_client,
        )

    return product_journey


def build_cm1_profit_pie_slices(
    rows,
    min_named=5,
    pareto_threshold=0.8,
    max_named=10,
    others_label="Others",
):
    """
    rows: list of dicts that must contain:
      - product_name (or name)
      - profit_curr
      - profit_prev
    Returns a list of slices:
      [{name, profit_curr, profit_prev, pct, delta_pct}, ...]
    """

    def safe_name(r):
        val = r.get("product_name") or r.get("name")
        if val is None:
            return ""
        return str(val).strip()

    def is_others(n: str) -> bool:
        return (n or "").strip().lower() == others_label.lower()

    items = []
    for r in rows:
        name = safe_name(r)
        if not name:
            continue
        items.append({
            "name": name,
            "profit_curr": float(r.get("profit_curr") or 0),
            "profit_prev": float(r.get("profit_prev") or 0),
        })

    # Total profit used for pct
    total_profit = sum(x["profit_curr"] for x in items) or 0.0

    # Sort by current profit desc
    items_sorted = sorted(items, key=lambda x: x["profit_curr"], reverse=True)

    # --- Pareto pick (80% of profit), BUT don't let a real "Others" be a named slice
    pareto_pick = []
    running = 0.0
    for it in items_sorted:
        if len(pareto_pick) >= max_named:
            break
        if is_others(it["name"]):  # reserve label for aggregate bucket
            continue
        pareto_pick.append(it)
        running += it["profit_curr"]
        if total_profit > 0 and (running / total_profit) >= pareto_threshold:
            break

    # Fallback if pareto yields nothing
    if not pareto_pick:
        pareto_pick = [it for it in items_sorted if not is_others(it["name"])][:min_named]

    chosen = list(pareto_pick)

    # --- Enforce at least min_named named slices (skip real "Others" name)
    if len(chosen) < min_named:
        chosen_names = {x["name"] for x in chosen}
        for it in items_sorted:
            if len(chosen) >= min_named:
                break
            if is_others(it["name"]):
                continue
            if it["name"] not in chosen_names:
                chosen.append(it)
                chosen_names.add(it["name"])

    # If total distinct non-others items <= min_named, just show them all
    non_others = [it for it in items_sorted if not is_others(it["name"])]
    if len(non_others) <= min_named:
        chosen = non_others

    chosen_names = {x["name"] for x in chosen}

    # --- Everything not chosen goes to Others (including any literal "Others" SKU rows)
    others_items = [it for it in items_sorted if it["name"] not in chosen_names]
    others_curr = sum(x["profit_curr"] for x in others_items)
    others_prev = sum(x["profit_prev"] for x in others_items)

    def delta_pct(curr, prev):
        if prev == 0:
            return None
        return ((curr - prev) / abs(prev)) * 100.0

    slices = []
    for it in chosen:
        pct = (it["profit_curr"] / total_profit * 100.0) if total_profit else 0.0
        slices.append({
            "name": it["name"],
            "profit_curr": it["profit_curr"],
            "profit_prev": it["profit_prev"],
            "pct": pct,
            "delta_pct": delta_pct(it["profit_curr"], it["profit_prev"]),
        })

    if others_curr != 0:
        pct = (others_curr / total_profit * 100.0) if total_profit else 0.0
        slices.append({
            "name": others_label,
            "profit_curr": others_curr,
            "profit_prev": others_prev,
            "pct": pct,
            "delta_pct": delta_pct(others_curr, others_prev),
        })

    return {
        "total_profit_curr": total_profit,
        "min_named": min_named,
        "pareto_threshold": pareto_threshold,
        "slices": slices,
    }


def _pie_safe_float(value):
    try:
        if value is None:
            return 0.0
        value = float(value)
        if np.isnan(value):
            return 0.0
        return value
    except Exception:
        return 0.0


def _pie_delta_pct(curr, prev):
    if prev == 0:
        return None
    return ((curr - prev) / abs(prev)) * 100.0


def _pie_pct_of_total(value, total):
    if not total:
        return 0.0
    return (value / total) * 100.0


def build_net_sales_pie_slices(rows, min_named=5, others_label="Others"):
    """
    Build live net-sales pie data with top 5 products + Others.

    Output mirrors the historic /pie-chart net-sales comparison fields and
    also includes pie-friendly slice fields for the live dashboard.
    """
    grouped = {}

    for row in rows or []:
        raw_name = row.get("product_name") or row.get("name") or row.get("sku")
        sku = str(row.get("sku") or "").strip()
        name = str(raw_name or "").strip()

        if name == "0" and sku:
            name = sku

        name_key = name.lower()
        sku_key = sku.upper()

        if (
            not name
            or name_key in ("unknown", "total", "grand total")
            or sku_key in ("TOTAL", "GRAND_TOTAL")
        ):
            continue

        current_value = _pie_safe_float(
            row.get("net_sales_curr", row.get("current_net_sales", row.get("net_sales")))
        )
        previous_value = _pie_safe_float(
            row.get("net_sales_prev", row.get("previous_net_sales"))
        )

        if current_value == 0 and previous_value == 0:
            continue

        if name_key not in grouped:
            grouped[name_key] = {
                "name": name,
                "net_sales_curr": 0.0,
                "net_sales_prev": 0.0,
            }

        grouped[name_key]["net_sales_curr"] += current_value
        grouped[name_key]["net_sales_prev"] += previous_value

    items = list(grouped.values())
    total_current = sum(item["net_sales_curr"] for item in items)
    total_previous = sum(item["net_sales_prev"] for item in items)

    def is_others(name):
        return str(name or "").strip().lower() == others_label.lower()

    sorted_items = sorted(items, key=lambda item: item["net_sales_curr"], reverse=True)
    named_items = [item for item in sorted_items if not is_others(item["name"])]
    top_items = named_items[:min_named]
    top_names = {item["name"].strip().lower() for item in top_items}

    remaining_items = [
        item
        for item in sorted_items
        if item["name"].strip().lower() not in top_names
    ]

    final_items = list(top_items)

    if remaining_items:
        final_items.append({
            "name": others_label,
            "net_sales_curr": sum(item["net_sales_curr"] for item in remaining_items),
            "net_sales_prev": sum(item["net_sales_prev"] for item in remaining_items),
        })

    def make_slice(item):
        curr = item["net_sales_curr"]
        prev = item["net_sales_prev"]
        current_sales_mix = _pie_pct_of_total(curr, total_current)
        previous_sales_mix = _pie_pct_of_total(prev, total_previous)
        sales_mix_change = current_sales_mix - previous_sales_mix

        return {
            "name": item["name"],
            "product": item["name"],
            "value": curr,
            "prevValue": prev,
            "net_sales_curr": curr,
            "net_sales_prev": prev,
            "current_net_sales": curr,
            "previous_net_sales": prev,
            "net_sales_delta": curr - prev,
            "net_sales_delta_percentage": _pie_delta_pct(curr, prev),
            "pct": current_sales_mix,
            "current_sales_mix_percentage": current_sales_mix,
            "previous_sales_mix_percentage": previous_sales_mix,
            "sales_mix_delta_percentage": sales_mix_change,
            "sales_mix_curr": current_sales_mix,
            "sales_mix_prev": previous_sales_mix,
            "sales_mix_change": sales_mix_change,
        }

    slices = [make_slice(item) for item in final_items]

    return {
        "total_net_sales_curr": total_current,
        "total_net_sales_prev": total_previous,
        "min_named": min_named,
        "slices": slices,
    }


def build_net_sales_pie_slices_from_period_rows(
    current_rows,
    previous_rows,
    min_named=5,
    others_label="Others",
    previous_total=None,
):
    """
    Build net-sales pie data from current product rows and an explicit previous
    period row source. This is used to keep the live pie comparison aligned with
    the P&L table, which gets previous net sales from the Amazon MTD payload.
    """
    previous_by_name = {}
    previous_by_sku = {}

    def clean_name(row):
        raw_name = (
            row.get("product_name")
            or row.get("name")
            or row.get("product")
            or row.get("sku")
        )
        sku = str(row.get("sku") or "").strip()
        name = str(raw_name or "").strip()

        if name == "0" and sku:
            name = sku

        return name

    def is_invalid(name, sku=""):
        name_key = str(name or "").strip().lower()
        sku_key = str(sku or "").strip().upper()
        return (
            not name_key
            or name_key in ("unknown", "total", "grand total")
            or sku_key in ("TOTAL", "GRAND_TOTAL")
        )

    for row in previous_rows or []:
        if not isinstance(row, dict):
            continue

        sku = str(row.get("sku") or "").strip()
        name = clean_name(row)

        if is_invalid(name, sku):
            continue

        value = _pie_safe_float(
            row.get(
                "net_sales_prev",
                row.get("previous_net_sales", row.get("net_sales")),
            )
        )

        name_key = name.lower()
        previous_by_name[name_key] = previous_by_name.get(name_key, 0.0) + value

        if sku:
            sku_key = sku.upper()
            previous_by_sku[sku_key] = previous_by_sku.get(sku_key, 0.0) + value

    grouped = {}

    for row in current_rows or []:
        if not isinstance(row, dict):
            continue

        sku = str(row.get("sku") or "").strip()
        name = clean_name(row)

        if is_invalid(name, sku):
            continue

        current_value = _pie_safe_float(
            row.get(
                "net_sales_curr",
                row.get("current_net_sales", row.get("net_sales")),
            )
        )

        name_key = name.lower()

        if name_key not in grouped:
            grouped[name_key] = {
                "name": name,
                "net_sales_curr": 0.0,
                "net_sales_prev": 0.0,
                "skus": set(),
            }

        grouped[name_key]["net_sales_curr"] += current_value
        if sku:
            grouped[name_key]["skus"].add(sku.upper())

    for name_key, item in grouped.items():
        previous_by_product_name = previous_by_name.get(name_key, 0.0)
        previous_by_current_skus = sum(
            previous_by_sku.get(sku, 0.0)
            for sku in item["skus"]
        )

        item["net_sales_prev"] = (
            previous_by_product_name
            if previous_by_product_name != 0
            else previous_by_current_skus
        )

    items = [
        {
            "name": item["name"],
            "net_sales_curr": item["net_sales_curr"],
            "net_sales_prev": item["net_sales_prev"],
        }
        for item in grouped.values()
        if item["net_sales_curr"] != 0 or item["net_sales_prev"] != 0
    ]

    total_current = sum(item["net_sales_curr"] for item in items)
    total_previous_from_rows = sum(previous_by_name.values())
    total_previous = _pie_safe_float(previous_total)
    if not total_previous:
        total_previous = total_previous_from_rows

    def is_others(name):
        return str(name or "").strip().lower() == others_label.lower()

    sorted_items = sorted(items, key=lambda item: item["net_sales_curr"], reverse=True)
    named_items = [item for item in sorted_items if not is_others(item["name"])]
    top_items = named_items[:min_named]
    top_names = {item["name"].strip().lower() for item in top_items}

    remaining_items = [
        item
        for item in sorted_items
        if item["name"].strip().lower() not in top_names
    ]

    final_items = list(top_items)

    if remaining_items:
        final_items.append({
            "name": others_label,
            "net_sales_curr": sum(item["net_sales_curr"] for item in remaining_items),
            "net_sales_prev": sum(item["net_sales_prev"] for item in remaining_items),
        })

    def make_slice(item):
        curr = item["net_sales_curr"]
        prev = item["net_sales_prev"]
        current_sales_mix = _pie_pct_of_total(curr, total_current)
        previous_sales_mix = _pie_pct_of_total(prev, total_previous)
        sales_mix_change = current_sales_mix - previous_sales_mix

        return {
            "name": item["name"],
            "product": item["name"],
            "value": curr,
            "prevValue": prev,
            "net_sales_curr": curr,
            "net_sales_prev": prev,
            "current_net_sales": curr,
            "previous_net_sales": prev,
            "net_sales_delta": curr - prev,
            "net_sales_delta_percentage": _pie_delta_pct(curr, prev),
            "pct": current_sales_mix,
            "current_sales_mix_percentage": current_sales_mix,
            "previous_sales_mix_percentage": previous_sales_mix,
            "sales_mix_delta_percentage": sales_mix_change,
            "sales_mix_curr": current_sales_mix,
            "sales_mix_prev": previous_sales_mix,
            "sales_mix_change": sales_mix_change,
        }

    slices = [make_slice(item) for item in final_items]

    return {
        "total_net_sales_curr": total_current,
        "total_net_sales_prev": total_previous,
        "min_named": min_named,
        "previous_source": "amazon_mtd_previous_period_sku_metrics",
        "slices": slices,
    }


def generate_objective_hash(obj):
    return hashlib.md5(
        json.dumps(obj, sort_keys=True).encode()
    ).hexdigest()

def generate_live_ai_cache_hash(user_objective, prev_totals, curr_totals):
    """
    AI cache should refresh when:
    - user objective changes
    - previous/current business totals change

    This prevents stale Business Summary numbers from being reused.
    """
    cache_signature = {
        "summary_version": 2,
        "objective": user_objective,
        "prev": {
            "quantity": round(float(prev_totals.get("quantity") or 0), 2),
            "net_sales": round(float(prev_totals.get("net_sales") or 0), 2),
            "profit": round(float(prev_totals.get("profit") or 0), 2),
            "total_asp": round(float(prev_totals.get("total_asp") or 0), 2),
            "unit_wise_profitability": round(float(prev_totals.get("unit_wise_profitability") or 0), 2),

            # ✅ NEW: refresh AI summary when previous CM2 changes
                        
            "cm2_profit": round(float(prev_totals.get("cm2_profit") or 0), 2),
            "advertising": round(float(prev_totals.get("advertising") or 0), 2),
        },
        "curr": {
            "quantity": round(float(curr_totals.get("quantity") or 0), 2),
            "net_sales": round(float(curr_totals.get("net_sales") or 0), 2),
            "profit": round(float(curr_totals.get("profit") or 0), 2),
            "total_asp": round(float(curr_totals.get("total_asp") or 0), 2),
            "unit_wise_profitability": round(float(curr_totals.get("unit_wise_profitability") or 0), 2),

            # ✅ refresh AI summary when current CM2 / ads / target changes
            "cm2_profit": round(float(curr_totals.get("cm2_profit") or 0), 2),
            "advertising": round(float(curr_totals.get("advertising") or 0), 2),
            "target_sales": round(float(curr_totals.get("target_sales") or 0), 2),
            "target_achievement_pct": round(float(curr_totals.get("target_achievement_pct") or 0), 2),
            "target_remaining": round(float(curr_totals.get("target_remaining") or 0), 2),
            "target_trend_pct": round(float(curr_totals.get("target_trend_pct") or 0), 2),
        },
    }

    return generate_objective_hash(cache_signature)

def safe_json_load(val):
    try:
        return json.loads(val) if val else {}
    except Exception:
        return {}

def _email_safe_float(value, default=0.0):
    try:
        if value is None:
            return default
        return float(value)
    except Exception:
        return default


def _email_pct_text(value):
    if value is None:
        return "0.0%"
    try:
        value = float(value)
        return f"{value:+.1f}%"
    except Exception:
        return "0.0%"


def _email_money(value, symbol="$"):
    try:
        return f"{symbol}{float(value):,.2f}"
    except Exception:
        return f"{symbol}0.00"


def _email_num(value):
    try:
        return f"{float(value):,.0f}"
    except Exception:
        return "0"
    
def _email_money_no_decimals(value, symbol="$"):
    try:
        return f"{symbol}{float(value):,.0f}"
    except Exception:
        return f"{symbol}0"


def _email_plain_2(value):
    try:
        return f"{float(value):,.2f}"
    except Exception:
        return "0.00"


def _email_metric_item(label, value, change=None):
    return {
        "label": label,
        "value": value,
        "change": change,
    }


def _email_pct_from_values(curr, prev):
    try:
        curr = float(curr or 0.0)
        prev = float(prev or 0.0)

        if prev == 0:
            return "0.00%"

        value = ((curr - prev) / abs(prev)) * 100.0
        sign = "+" if value > 0 else ""
        return f"{sign}{value:.2f}%"
    except Exception:
        return "0.00%"


def _email_pct_2(value):
    try:
        value = float(value or 0.0)
        sign = "+" if value > 0 else ""
        return f"{sign}{value:.2f}%"
    except Exception:
        return "0.00%"

def build_live_email_high_alert_summary_from_inventory_current(
    *,
    user_id,
    country,
    current_month,
    current_year,
):
    """
    Uses the same high-alert logic from inventory_current route.

    Source logic:
      High Alert = coverage_ratio > 0
      and coverage_ratio <= (ship_time_weeks + stock_unit_weeks) / 4.345

    Fallback threshold inside inventory_current:
      2.0 months
    """

    try:
        from app.routes.inventory_current_routes import (
            resolve_inventory_current_source,
            attach_current_month_units_sold,
            attach_inventory_monthly_qty,
            attach_zero_to_180_days,
            build_high_alert_coverage_summary,
        )
    except Exception as e:
        return {
            "high_alert_sku_count": 0,
            "high_alert_unit_count": 0,
            "average_coverage_ratio": 0,
            "high_alert_threshold": 0,
            "items": [],
        }

    month_text = month_name[int(current_month)].lower()

    source_result = resolve_inventory_current_source(
        user_id=user_id,
        country_key=country,
        range_type="monthly",
        month_name=month_text,
        year=current_year,
        quarter=None,
    )

    if not source_result.get("found"):
        return {
            "high_alert_sku_count": 0,
            "high_alert_unit_count": 0,
            "average_coverage_ratio": 0,
            "high_alert_threshold": 0,
            "items": [],
        }

    rows = source_result.get("rows") or []
    columns = source_result.get("columns") or []
    selected_month_for_units = source_result.get("selected_month")

    if selected_month_for_units:
        units_sold_result = attach_current_month_units_sold(
            rows=rows,
            columns=columns,
            user_id=user_id,
            country_key=country,
            month_name=selected_month_for_units,
            year=current_year,
        )

        rows = units_sold_result["rows"]
        columns = units_sold_result["columns"]

        monthly_attach_after_units = attach_inventory_monthly_qty(
            rows=rows,
            columns=columns,
            user_id=user_id,
            country_key=country,
            month_name=selected_month_for_units,
            year=current_year,
            use_currentinventory_sellable=source_result["source_type"] == "currentinventory_table",
        )

        rows = monthly_attach_after_units["rows"]
        columns = monthly_attach_after_units["columns"]

        zero_to_180_attach = attach_zero_to_180_days(
            rows=rows,
            columns=columns,
            use_currentinventory_split=source_result["source_type"] == "currentinventory_table",
        )

        rows = zero_to_180_attach["rows"]

    return build_high_alert_coverage_summary(
        rows=rows,
        user_id=user_id,
        country_key=country,
    )

def _pick_metric_change(row, keys):
    for key in keys:
        obj = row.get(key) or {}
        if isinstance(obj, dict) and obj.get("value") is not None:
            return obj.get("value")
    return 0.0


def _clean_email_action_text(value, fallback="Review this SKU in the dashboard."):
    value = str(value or "").strip()

    if not value:
        return fallback

    bad_values = {
        "not coming",
        "not coming.",
        "none",
        "null",
        "nan",
        "0",
        "0.0",
        "monitor current advertising",
        "monitor current advertising.",
        "inventory position is stable",
        "inventory position is stable.",
    }

    if value.lower().strip() in bad_values:
        return fallback

    value = value.replace("•", "").strip()
    value = " ".join(value.split())

    if len(value) > 220:
        value = value[:220].rsplit(" ", 1)[0] + "."

    return value


def _build_weekly_problem_from_growth(row, currency_symbol="$"):
    product_name = row.get("product_name") or row.get("sku") or "SKU"

    units_pct = _pick_metric_change(row, ["Unit Growth (%)", "Quantity Growth (%)"])
    sales_pct = _pick_metric_change(row, ["Net Sales Growth (%)", "Sales Growth (%)"])
    profit_pct = _pick_metric_change(row, ["CM1 Profit Impact (%)", "Profit Growth (%)"])
    asp_pct = _pick_metric_change(row, ["ASP Growth (%)"])

    parts = []

    if units_pct <= -10:
        parts.append(f"Units dropped {_email_pct_text(units_pct)}")

    if sales_pct <= -10:
        parts.append(f"Net Sales dropped {_email_pct_text(sales_pct)}")

    if profit_pct <= -10:
        parts.append(f"CM1 Profit dropped {_email_pct_text(profit_pct)}")

    if not parts:
        parts.append(
            f"Performance changed this week: Units {_email_pct_text(units_pct)}, "
            f"Net Sales {_email_pct_text(sales_pct)}, CM1 Profit {_email_pct_text(profit_pct)}"
        )

    if asp_pct >= 5 and units_pct <= -10:
        parts.append(f"ASP increased {_email_pct_text(asp_pct)}, indicating possible price sensitivity")
    elif asp_pct <= -5 and units_pct <= -10:
        parts.append(f"ASP decreased {_email_pct_text(asp_pct)}, but demand still weakened")

    return ". ".join(parts) + "."


# def build_weekly_email_summary_json(
#     *,
#     country,
#     prev_label,
#     curr_label,
#     currency,
#     overall_summary,
#     portfolio_recommendation,
#     recommended_actions_mtd,
#     sku_strategy_actions,
#     all_action_rows,
#     max_skus=3,
# ):
#     """
#     Weekly email-only JSON.
#     Keeps dashboard detailed but email short, precise, and actionable.
#     """

#     currency_symbol = (currency or {}).get("symbol") or "$"

#     summary_text = ""
#     if isinstance(overall_summary, dict):
#         summary_text = str(overall_summary.get("summary_text") or "").strip()

#     if len(summary_text) > 260:
#         summary_text = summary_text[:260].rsplit(" ", 1)[0] + "."

#     portfolio_action = _clean_email_action_text(
#         portfolio_recommendation,
#         fallback="Focus on the priority SKUs below and open the dashboard for the full journey.",
#     )

#     rows = all_action_rows or []

#     def priority_score(row):
#         units_pct = abs(_pick_metric_change(row, ["Unit Growth (%)", "Quantity Growth (%)"]))
#         sales_pct = abs(_pick_metric_change(row, ["Net Sales Growth (%)", "Sales Growth (%)"]))
#         profit_pct = abs(_pick_metric_change(row, ["CM1 Profit Impact (%)", "Profit Growth (%)"]))
#         mix = _email_safe_float(row.get("Sales Mix (Current)"))
#         return (sales_pct * 1.5) + profit_pct + units_pct + mix

#     priority_rows = sorted(rows, key=priority_score, reverse=True)[:max_skus]

#     priority_skus = []

#     for row in priority_rows:
#         sku = str(row.get("sku") or "").strip()
#         if not sku:
#             continue

#         strategy = (sku_strategy_actions or {}).get(sku, {}) or {}

#         product_name = (
#             row.get("product_name")
#             or strategy.get("product_name")
#             or sku
#         )

#         recommendation = strategy.get("recommendation")
#         ads_recommendation = strategy.get("ads_recommendation")
#         inventory_recommendation = strategy.get("inventory_recommendation")

#         action_parts = []

#         rec_text = _clean_email_action_text(recommendation, fallback="")
#         ads_text = _clean_email_action_text(ads_recommendation, fallback="")
#         inv_text = _clean_email_action_text(inventory_recommendation, fallback="")

#         if rec_text:
#             action_parts.append(rec_text)

#         if ads_text:
#             action_parts.append(ads_text)

#         if inv_text:
#             action_parts.append(inv_text)

#         if action_parts:
#             action = " ".join(action_parts)
#         else:
#             action = "Review traffic, conversion, ads visibility, and inventory before taking action."

#         if len(action) > 260:
#             action = action[:260].rsplit(" ", 1)[0] + "."

#         units_pct = _pick_metric_change(row, ["Unit Growth (%)", "Quantity Growth (%)"])
#         sales_pct = _pick_metric_change(row, ["Net Sales Growth (%)", "Sales Growth (%)"])
#         profit_pct = _pick_metric_change(row, ["CM1 Profit Impact (%)", "Profit Growth (%)"])
#         asp_pct = _pick_metric_change(row, ["ASP Growth (%)"])

#         ads_curr = row.get("ads_spend_curr", row.get("ads_spend", 0.0))
#         ads_prev = row.get("ads_spend_prev", 0.0)

#         cm2_profit_curr = row.get("cm2_profit_curr", row.get("cm2_profit", 0.0))
#         cm2_profit_prev = row.get("cm2_profit_prev", 0.0)

#         cm2_profit_growth_pct = (
#             row.get("cm2_profit_growth_pct")
#             or (row.get("CM2 Profit Growth (%)") or {}).get("value")
#             or 0.0
#         )

#         cm2_profit_per_unit_curr = row.get("cm2_profit_per_unit_curr", 0.0)
#         cm2_profit_per_unit_prev = row.get("cm2_profit_per_unit_prev", 0.0)

#         current_inventory = (
#             row.get("current_inventory")
#             or row.get("available_inventory")
#             or row.get("available_total")
#             or row.get("available")
#             or 0.0
#         )

#         stock_cover_months = (
#             row.get("coverage_ratio_months")
#             or row.get("stock_cover_months")
#             or row.get("coverage_months")
#             or row.get("inventory_coverage_ratio")
#             or 0.0
#         )

#         priority_skus.append({
#             "sku": sku,
#             "product_name": product_name,
#             "severity": "high" if sales_pct <= -20 or profit_pct <= -20 or units_pct <= -20 else "medium",

#             # ✅ Only final action will be shown in email.
#             # Problem and likely_driver are removed from email JSON.
#             "action": action,

#             # ✅ New email metric-card grid
#             "metric_cards": [
#                 _email_metric_item(
#                     "Units",
#                     _email_num(row.get("quantity_curr")),
#                     _email_pct_2(units_pct),
#                 ),
#                 _email_metric_item(
#                     "Net Sales",
#                     _email_money_no_decimals(row.get("net_sales_curr"), currency_symbol),
#                     _email_pct_2(sales_pct),
#                 ),
#                 _email_metric_item(
#                     "ASP",
#                     _email_money(row.get("asp_curr"), currency_symbol),
#                     _email_pct_2(asp_pct),
#                 ),
#                 _email_metric_item(
#                     "Ads",
#                     _email_money(ads_curr, currency_symbol),
#                     _email_pct_from_values(ads_curr, ads_prev),
#                 ),
#                 _email_metric_item(
#                     "CM2 Profit",
#                     _email_money_no_decimals(cm2_profit_curr, currency_symbol),
#                     _email_pct_2(cm2_profit_growth_pct),
#                 ),
#                 _email_metric_item(
#                     "CM2 Profit Per Unit",
#                     _email_money(cm2_profit_per_unit_curr, currency_symbol),
#                     _email_pct_from_values(cm2_profit_per_unit_curr, cm2_profit_per_unit_prev),
#                 ),
#                 _email_metric_item(
#                     "Current Inventory",
#                     f"{_email_num(current_inventory)} units",
#                     None,
#                 ),
#                 _email_metric_item(
#                     "Stock Cover (Months)",
#                     _email_plain_2(stock_cover_months),
#                     None,
#                 ),
#             ],
#         })

#     return {
#         "email_type": "weekly_live_bi",
#         "country": country,
#         "period": {
#             "previous": prev_label,
#             "current": curr_label,
#         },
#         "subject_line": f"[Phormula] Weekly Live BI Digest - {str(country).upper()} ({curr_label})",
#         "headline": summary_text or "Weekly Live BI summary is ready.",
#         "portfolio_summary": {
#             "what_changed": summary_text or "Open the dashboard to review the latest weekly movement.",
#             "weekly_action": portfolio_action,
#         },
#         "priority_skus": priority_skus,
#         "dashboard_cta": "Open dashboard for full SKU journey and detailed recommendations.",
#     }

def build_weekly_email_summary_json(
    *,
    country,
    prev_label,
    curr_label,
    currency,
    overall_summary,
    portfolio_recommendation,
    recommended_actions_mtd,
    sku_strategy_actions,
    all_action_rows,
    high_alert_coverage_summary=None,
    max_skus=3,
):
    """
    Weekly email-only JSON.
    Keeps dashboard detailed but email short, precise, and actionable.
    """

    from app.utils.live_bi_utils import safe_strip

    currency_symbol = (currency or {}).get("symbol") or "$"

    # ---------------------------
    # Overall summary
    # ---------------------------
    summary_text = ""
    if isinstance(overall_summary, dict):
        summary_text = str(overall_summary.get("summary_text") or "").strip()

    # IMPORTANT:
    # Do NOT slice summary_text.
    # Earlier this was cutting sentences like:
    # "ASP increased from."
    # Email should show the complete overall summary.

    fallback_summary = (
        f"Weekly performance for {str(country).upper()} has been updated for {curr_label}. "
        f"Review the priority SKUs below for key movement, CM2 impact, inventory position, "
        f"and this week’s recommended action."
    )

    # ---------------------------
    # Portfolio action
    # ---------------------------
    portfolio_action = _clean_email_action_text(
        portfolio_recommendation,
        fallback="Focus on the priority SKUs below and open the dashboard for the full journey.",
    )

    rows = all_action_rows or []

    # ---------------------------
    # Priority SKU sorting
    # ---------------------------
    def priority_score(row):
        units_pct = abs(_pick_metric_change(row, ["Unit Growth (%)", "Quantity Growth (%)"]))
        sales_pct = abs(_pick_metric_change(row, ["Net Sales Growth (%)", "Sales Growth (%)"]))
        profit_pct = abs(_pick_metric_change(row, ["CM1 Profit Impact (%)", "Profit Growth (%)"]))
        mix = _email_safe_float(row.get("Sales Mix (Current)"))

        return (sales_pct * 1.5) + profit_pct + units_pct + mix

    priority_rows = sorted(rows, key=priority_score, reverse=True)[:max_skus]

    priority_skus = []

    for row in priority_rows:
        sku = str(row.get("sku") or "").strip()
        if not sku:
            continue

        strategy = (sku_strategy_actions or {}).get(sku, {}) or {}

        product_name = (
            safe_strip(row.get("product_name"))
            or safe_strip(strategy.get("product_name"))
            or sku
        )

        recommendation = strategy.get("recommendation")
        ads_recommendation = strategy.get("ads_recommendation")
        inventory_recommendation = strategy.get("inventory_recommendation")

        # ---------------------------
        # Build action text
        # ---------------------------
        action_parts = []

        rec_text = _clean_email_action_text(recommendation, fallback="")
        ads_text = _clean_email_action_text(ads_recommendation, fallback="")
        inv_text = _clean_email_action_text(inventory_recommendation, fallback="")

        if rec_text:
            action_parts.append(rec_text)

        if ads_text:
            action_parts.append(ads_text)

        if inv_text:
            action_parts.append(inv_text)

        if action_parts:
            action = " ".join(action_parts)
        else:
            action = "Review traffic, conversion, ads visibility, and inventory before taking action."

        # Keep action short only.
        # Summary should remain full, but action can stay concise.
        if len(action) > 260:
            action = action[:260].rsplit(" ", 1)[0] + "."

        # ---------------------------
        # Metric movement values
        # ---------------------------
        units_pct = _pick_metric_change(row, ["Unit Growth (%)", "Quantity Growth (%)"])
        sales_pct = _pick_metric_change(row, ["Net Sales Growth (%)", "Sales Growth (%)"])
        profit_pct = _pick_metric_change(row, ["CM1 Profit Impact (%)", "Profit Growth (%)"])
        asp_pct = _pick_metric_change(row, ["ASP Growth (%)"])

        ads_curr = row.get("ads_spend_curr", row.get("ads_spend", 0.0))
        ads_prev = row.get("ads_spend_prev", 0.0)

        cm2_profit_curr = row.get("cm2_profit_curr", row.get("cm2_profit", 0.0))
        cm2_profit_prev = row.get("cm2_profit_prev", 0.0)

        cm2_profit_growth_pct = row.get("cm2_profit_growth_pct")
        if cm2_profit_growth_pct is None:
            cm2_profit_growth_pct = (row.get("CM2 Profit Growth (%)") or {}).get("value", 0.0)

        cm2_profit_per_unit_curr = row.get("cm2_profit_per_unit_curr", 0.0)
        cm2_profit_per_unit_prev = row.get("cm2_profit_per_unit_prev", 0.0)

        current_inventory = (
            row.get("current_inventory")
            or row.get("available_inventory")
            or row.get("available_total")
            or row.get("available")
            or 0.0
        )

        stock_cover_months = (
            row.get("coverage_ratio_months")
            or row.get("stock_cover_months")
            or row.get("coverage_months")
            or row.get("inventory_coverage_ratio")
            or 0.0
        )

        # ---------------------------
        # Build priority SKU card
        # ---------------------------
        priority_skus.append({
            "sku": sku,
            "product_name": product_name,
            "severity": "high" if sales_pct <= -20 or profit_pct <= -20 or units_pct <= -20 else "medium",

            # Only final action will be shown in email.
            # Problem and likely_driver are intentionally removed.
            "action": action,

            # Email metric-card grid
            "metric_cards": [
                _email_metric_item(
                    "Units",
                    _email_num(row.get("quantity_curr")),
                    _email_pct_2(units_pct),
                ),
                _email_metric_item(
                    "Net Sales",
                    _email_money_no_decimals(row.get("net_sales_curr"), currency_symbol),
                    _email_pct_2(sales_pct),
                ),
                _email_metric_item(
                    "ASP",
                    _email_money(row.get("asp_curr"), currency_symbol),
                    _email_pct_2(asp_pct),
                ),
                _email_metric_item(
                    "Ads",
                    _email_money(ads_curr, currency_symbol),
                    _email_pct_from_values(ads_curr, ads_prev),
                ),
                _email_metric_item(
                    "CM2 Profit",
                    _email_money_no_decimals(cm2_profit_curr, currency_symbol),
                    _email_pct_2(cm2_profit_growth_pct),
                ),
                _email_metric_item(
                    "CM2 Profit Per Unit",
                    _email_money(cm2_profit_per_unit_curr, currency_symbol),
                    _email_pct_from_values(cm2_profit_per_unit_curr, cm2_profit_per_unit_prev),
                ),
                _email_metric_item(
                    "Current Inventory",
                    f"{_email_num(current_inventory)} units",
                    None,
                ),
                _email_metric_item(
                    "Stock Cover (Months)",
                    _email_plain_2(stock_cover_months),
                    None,
                ),
            ],
        })


    # ---------------------------
    # Final weekly email JSON
    # ---------------------------
    final_summary = summary_text or fallback_summary

    high_alert_coverage_summary = high_alert_coverage_summary or {}

    high_alert_sku_count = int(
        high_alert_coverage_summary.get("high_alert_sku_count") or 0
    )

    high_alert_avg_coverage = _email_safe_float(
        high_alert_coverage_summary.get("average_coverage_ratio")
    )

    high_alert_message = ""

    if high_alert_sku_count > 0:
        high_alert_message = (
            f"High Alert -> Shipment is Required across {high_alert_sku_count} SKUs "
            f"and the Avg Coverage Ratio is {high_alert_avg_coverage:.2f}."
        )

    return {
        "email_type": "weekly_live_bi",
        "country": country,
        "period": {
            "previous": prev_label,
            "current": curr_label,
        },
        "subject_line": f"[Phormula] Weekly Live BI Digest - {str(country).upper()} ({curr_label})",
        "headline": final_summary,
        "portfolio_summary": {
            "what_changed": final_summary,
            "weekly_action": portfolio_action,
        },
        "high_alert": {
            "available": high_alert_sku_count > 0,
            "sku_count": high_alert_sku_count,
            "avg_coverage_ratio": round(high_alert_avg_coverage, 2),
            "message": high_alert_message,
        },
        "priority_skus": priority_skus,
        "dashboard_cta": "Open dashboard for full SKU journey and detailed recommendations.",
    }


def save_weekly_email_summary_json(user_id, country, weekly_email_summary_json):
    """
    Saves compact weekly email JSON into LiveAISummary without changing dashboard JSON.
    """

    try:
        record = LiveAISummary.query.filter_by(
            user_id=user_id,
            country=country,
        ).first()

        if not record:
            return None

        record.weekly_email_summary_json = json.dumps(
            weekly_email_summary_json,
            default=str,
        )
        db.session.commit()
        return record

    except Exception as e:
        db.session.rollback()
        return None




def format_ai_last_refreshed_at(dt, country: str) -> dict:
    """
    Returns AI refresh timestamp for frontend display.

    UK       -> Europe/London, shows BST/GMT automatically
    US/global -> America/Los_Angeles, shows PDT/PST automatically
    """
    if not dt:
        return {
            "iso": None,
            "display": None,
            "timezone": None,
            "timezone_label": None,
        }

    # DB stores datetime.utcnow(), so if naive, treat it as UTC.
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)

    country_lower = str(country or "").strip().lower()

    if country_lower == "uk":
        tz_name = "Europe/London"
    else:
        # us and global
        tz_name = "America/Los_Angeles"

    local_dt = dt.astimezone(ZoneInfo(tz_name))
    tz_label = local_dt.tzname()  # BST/GMT or PDT/PST

    return {
        "iso": local_dt.isoformat(),
        "display": local_dt.strftime("%d %b %Y, %I:%M %p ") + tz_label,
        "date": local_dt.strftime("%d %b %Y"),
        "time": local_dt.strftime("%I:%M %p"),
        "timezone": tz_name,
        "timezone_label": tz_label,
    }

def get_cached_live_ai(user_id, country, start_date, end_date, objective_hash):

    record = LiveAISummary.query.filter_by(
        user_id=user_id,
        country=country,
        start_date=start_date,
        end_date=end_date
    ).first()

    if not record:
        return None

    # objective changed
    if record.objective_hash != objective_hash:
        return None


    return {
    "analysis": safe_json_load(record.analysis),
    "summary": safe_json_load(record.summary),
    "strategy": safe_json_load(record.strategy),
    "weekly_email_summary_json": safe_json_load(
        getattr(record, "weekly_email_summary_json", None)
    ),
    "created_at": record.created_at,
}



# def save_live_ai_cache(
#     user_id,
#     country,
#     start_date,
#     end_date,
#     objective_hash,
#     analysis,
#     summary,
#     strategy
# ):

#     record = LiveAISummary.query.filter_by(
#         user_id=user_id,
#         country=country,
#         start_date=start_date,
#         end_date=end_date
#     ).first()

#     if record:
#         record.analysis = json.dumps(analysis)
#         record.summary = json.dumps(summary)
#         record.strategy = json.dumps(strategy)
#         record.objective_hash = objective_hash
#         record.created_at = datetime.utcnow()

#     else:
#         record = LiveAISummary(
#             user_id=user_id,
#             country=country,
#             start_date=start_date,
#             end_date=end_date,
#             objective_hash=objective_hash,
#             analysis=json.dumps(analysis),
#             summary=json.dumps(summary),
#             strategy=json.dumps(strategy)
#         )

#         db.session.add(record)

#     db.session.commit()
#     return record

def save_live_ai_cache(
    user_id,
    country,
    start_date,
    end_date,
    objective_hash,
    analysis,
    summary,
    strategy
):

    record = LiveAISummary.query.filter_by(
        user_id=user_id,
        country=country
    ).first()

    if record:
        record.start_date = start_date
        record.end_date = end_date
        record.analysis = json.dumps(analysis)
        record.summary = json.dumps(summary)
        record.strategy = json.dumps(strategy)
        record.objective_hash = objective_hash
        record.created_at = datetime.utcnow()

    else:
        record = LiveAISummary(
            user_id=user_id,
            country=country,
            start_date=start_date,
            end_date=end_date,
            objective_hash=objective_hash,
            analysis=json.dumps(analysis),
            summary=json.dumps(summary),
            strategy=json.dumps(strategy)
        )

        db.session.add(record)

    db.session.commit()
    return record

def _live_free_ai_failed(client):
    return client is not None and client.chat.completions.failed


def _live_ai_cache_is_empty(cached_ai):
    if not cached_ai:
        return False
    summary = cached_ai.get("summary") or {}
    return not (cached_ai.get("analysis") or cached_ai.get("strategy")
                or summary.get("summary_text") or summary.get("metric_bullets"))


def _live_summary_finance_totals(daily_totals, finance_totals):
    """Use the previous-period finance KPI values, including genuine zeroes."""
    totals = dict(daily_totals)
    # The dashboard's Units KPI is net of refunds; quantity alone is gross.
    quantity_source = "total_quantity" if "total_quantity" in finance_totals else "quantity"
    for source, dest in ((quantity_source, "quantity"), ("net_sales", "net_sales"),
                         ("profit", "profit"), ("asp", "total_asp"),
                         ("cm2_profit", "cm2_profit")):
        try:
            value = float(finance_totals[source])
            if math.isfinite(value):
                totals[dest] = value
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    qty = totals.get("quantity", 0)
    totals["unit_wise_profitability"] = totals.get("profit", 0) / qty if qty else 0.0
    return totals


def _live_dashboard_metric_summary(payload, prev_totals, curr_totals, prev_fees, curr_fees):
    """Render numeric narrative using KPI inputs rather than model-generated numbers."""
    symbol = (payload.get("currency") or {}).get("symbol", "")

    def money(value):
        return f"{symbol}{value:,.2f}"

    def compare(label, old, new, formatter, round_asp=False):
        try:
            old, new = float(old), float(new)
            if not (math.isfinite(old) and math.isfinite(new)):
                return ""
        except (TypeError, ValueError, OverflowError):
            return ""
        if round_asp:
            old, new = round(old, 2), round(new, 2)
        change = f" ({(new - old) / abs(old) * 100:+.2f}%)" if old else ""
        return f"{label}: {formatter(new)} vs {formatter(old)}{change}."

    bullets = []
    target = payload.get("target_context") or {}
    if target.get("target_sales", 0) > 0:
        remaining = target["target_remaining"]
        trend = target["target_trend_pct"]
        remainder_text = (f"{money(remaining)} remaining to meet the target." if remaining > 0
                          else f"Target met; {money(abs(remaining))} above target.")
        trend_text = (f"{abs(trend):.2f}% {'behind' if trend < 0 else 'ahead of'} the expected run-rate."
                      if trend else "On the expected run-rate.")
        bullets.append(f"Target Progress: {target['target_achievement_pct']:.2f}% of {money(target['target_sales'])} achieved; {remainder_text} {trend_text}")
    metrics = [compare(label, prev_totals.get(key), curr_totals.get(key), formatter, key == "total_asp")
               for label, key, formatter in (("Units", "quantity", lambda n: f"{n:,.0f}"),
                   ("ASP", "total_asp", money), ("Net Sales", "net_sales", money), ("CM1 Profit", "profit", money))]
    if any(metrics):
        bullets.append(" ".join(filter(None, metrics)))
    costs = [compare("Advertising costs", prev_fees.get("advertising"), curr_fees.get("advertising"), money),
             compare("Platform Fees", prev_fees.get("platform_fee"), curr_fees.get("platform_fee"), money),
             compare("CM2 Profit", prev_totals.get("cm2_profit"), curr_totals.get("cm2_profit"), money)]
    if any(costs):
        bullets.append(" ".join(filter(None, costs)))
    if curr_totals.get("miscellaneous_spend") is not None:
        bullets.append(f"Miscellaneous Spend: Current miscellaneous spend is {money(float(curr_totals['miscellaneous_spend']))}.")
    coverage = payload.get("portfolio_coverage_context") or {}
    statuses = {"overstock": "excess stock", "low_stock": "low stock", "understock": "low stock", "correct_stock": "appropriate stock"}
    if coverage.get("inventory_coverage_status") in statuses:
        status = statuses[coverage["inventory_coverage_status"]]
        bullets.append(f"Inventory Coverage: Total coverage ratio is {coverage['avg_coverage_ratio_months']:.2f} months, required coverage is {coverage['required_coverage_months']:.2f} months, indicating {status}.")
    return {"summary_text": " ".join(bullets), "metric_bullets": bullets}


def _live_fallback_payload(payload, prev_totals, curr_totals):
    result = dict(payload or {})
    periods = result.get("periods") or {}
    previous = dict(periods.get("previous") or {})
    current = dict(periods.get("current") or {})
    changes = dict(result.get("pct_changes") or {})
    # Match the live dashboard's CM2 source of truth; don't reuse monthly
    # analysis-period CM2 values for the MTD comparative display.
    previous.pop("cm2_profit_total", None)
    current.pop("cm2_profit_total", None)
    changes.pop("cm2_profit_pct", None)
    try:
        old = float(prev_totals["cm2_profit"])
        new = float(curr_totals["cm2_profit"])
        if math.isfinite(old) and math.isfinite(new):
            previous["cm2_profit_total"] = old
            current["cm2_profit_total"] = new
            if old:
                changes["cm2_profit_pct"] = round((new - old) / abs(old) * 100, 2)
    except (KeyError, TypeError, ValueError, OverflowError):
        pass
    result["periods"] = {**periods, "previous": previous, "current": current}
    result["pct_changes"] = changes
    return result


def _live_free_summary_if_needed(summary, client, payload=None):
    if not _live_free_ai_failed(client) or summary.get("summary_text") or summary.get("metric_bullets"):
        return summary
    # Use the already-calculated comparable period metrics, not AI estimates.
    payload = payload or {}
    periods = payload.get("periods") or {}
    previous = periods.get("previous") or {}
    current = periods.get("current") or {}
    changes = payload.get("pct_changes") or {}
    symbol = (payload.get("currency") or {}).get("symbol", "")
    bullets = []
    for label, key, change_key, money in (
        ("Units sold", "quantity_total", "quantity_pct", False),
        ("Net sales", "net_sales_total", "net_sales_pct", True),
        ("ASP", "total_asp", "asp_pct", True),
        ("CM1 profit", "profit_total", "profit_pct", True),
        ("CM2 profit", "cm2_profit_total", "cm2_profit_pct", True),
    ):
        try:
            old, new = float(previous[key]), float(current[key])
            if not (math.isfinite(old) and math.isfinite(new)):
                continue
            fmt = (lambda n: f"{symbol}{n:,.2f}") if money else (lambda n: f"{n:,.0f}")
            message = f"{label}: {fmt(new)} vs {fmt(old)} in the previous comparable period."
            delta = changes.get(change_key)
            if delta is not None and old != 0 and math.isfinite(float(delta)):
                message += f" Change: {float(delta):+.2f}%."
            bullets.append(message)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    return {
        "summary_text": "AI narrative is temporarily unavailable. The following is a calculated comparison of the current and previous periods." if bullets else "AI narrative is temporarily unavailable. Calculated dashboard metrics and existing rule-based recommendations are still available.",
        "metric_bullets": bullets,
    }


def _live_portfolio_fallback(payload, client):
    if not _live_free_ai_failed(client):
        return "AI portfolio recommendation could not be generated for this refresh."
    periods = (payload or {}).get("periods") or {}
    previous = periods.get("previous") or {}
    current = periods.get("current") or {}
    try:
        prev_profit = float(previous["cm2_profit_total"])
        curr_profit = float(current["cm2_profit_total"])
        if math.isfinite(prev_profit) and math.isfinite(curr_profit) and curr_profit < prev_profit:
            return ("Rule-based review (AI unavailable): CM2 profit is below the previous comparable period. "
                    "Review SKU-level profit, advertising costs and selling fees before changing budgets or pricing.")
    except (KeyError, TypeError, ValueError, OverflowError):
        pass
    return ("Rule-based review (AI unavailable): use the existing SKU performance and inventory "
            "recommendations to check profitability, stock coverage and advertising efficiency before taking action.")


@live_data_bi_bp.route("/live_mtd_bi", methods=["GET"])
def live_mtd_vs_previous(period_mode=None):
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]

    try:
        # One free-only adapter is shared by all AI calls for this request.
        live_ai_client = create_free_chat_client() if groq_selected() else None

        # ✅ PRE-INITIALIZE (VERY IMPORTANT)
        portfolio_recommendation = None
        sku_strategy_actions = {}
        remaining_skus_reco = None
        remaining_skus_journey = None
        remaining_skus_ads_reco = None
        remaining_skus_inventory_reco = None

        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = payload.get("user_id")
        if not user_id:
            return jsonify({"error": "Invalid token payload: user_id missing"}), 401

        country = (request.args.get("countryName", "uk") or "uk").strip().lower()
        if country == "glabol":
            country = "global"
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
        as_of = request.args.get("as_of")
        if (period_mode == "last_30_days" and country in {"uk", "us", "global"}
                and (not as_of or country == "global")):
            # Global uses the earlier marketplace calendar (US), so neither
            # UK nor US can contribute a still-in-progress local day.
            market_tz = "Europe/London" if country == "uk" else "America/Los_Angeles"
            marketplace_today = datetime.now(ZoneInfo(market_tz)).date()
            if not as_of:
                as_of = marketplace_today
            elif country == "global":
                # Older clients may send an India-calendar date, which can
                # be tomorrow in the US. Preserve historical dates.
                as_of = min(date.fromisoformat(as_of), marketplace_today)

        # ---------------------------
        # USER OBJECTIVE (SHARED WITH HISTORIC BI)
        # ---------------------------
        user_objective = fetch_user_objective(user_id, country)
    
        # ---------------------------
        # DATE RANGE
        # ---------------------------
        start_day_str = request.args.get("start_day")
        end_day_str = request.args.get("end_day")
        end_day_uk_str = request.args.get("end_day_uk")
        end_day_us_str = request.args.get("end_day_us")
        try:
            start_day = int(start_day_str) if start_day_str else None
            end_day = int(end_day_str) if end_day_str else None
            end_day_uk = int(end_day_uk_str) if end_day_uk_str else None
            end_day_us = int(end_day_us_str) if end_day_us_str else None
        except ValueError:
            start_day = None
            end_day = None
            end_day_uk = None
            end_day_us = None

        generate_ai_insights = (
            request.args.get("generate_ai_insights", "false").lower()
            in ("true", "1", "yes")
        )

        manual_ai_refresh = (
            request.args.get("manual_ai_refresh", "false").lower()
            in ("true", "1", "yes")
        )

        data_only_refresh = (
            request.args.get("data_only_refresh", "false").lower()
            in ("true", "1", "yes")
        )
        if country == "global" and not generate_ai_insights and not manual_ai_refresh:
            data_only_refresh = True


        ranges = (
            get_last_30_days_ranges(as_of=as_of)
            if period_mode == "last_30_days"
            else get_mtd_and_prev_ranges(
                as_of=as_of,
                start_day=start_day,
                end_day=end_day,
            )
        )
        prev_start = ranges["previous"]["start"]
        prev_end = ranges["previous"]["end"]
        prev_end_uk = prev_end
        prev_end_us = prev_end
        curr_start = ranges["current"]["start"]
        curr_end = ranges["current"]["end"]

        # --------------------------------------------
        # AI REFRESH SLOT
        # AI insights/recommendations refresh only on:
        # 1st, 8th, 15th, 22nd, 29th.
        # Everything else still uses curr_end normally.
        # --------------------------------------------
        today = ranges["meta"]["today"]
        ai_refresh_slot = get_ai_refresh_slot(today)

        # --------------------------------------------
        # HISTORIC MOVEMENT CONTEXT (24 MONTHS)
        # --------------------------------------------

        # Anchor on LAST COMPLETED MONTH (never current MTD)
        anchor_year = today.year
        anchor_month = today.month - 1
        if anchor_month == 0:
            anchor_month = 12
            anchor_year -= 1

        movement_series = build_rolling_monthly_series(
            user_id=user_id,
            country=country,
            anchor_year=anchor_year,
            anchor_month=anchor_month,
        )

        movement_context = build_movement_context(movement_series)



        # FULL previous month (charts)
        if period_mode == "last_30_days":
            prev_full_start = prev_start
            prev_full_end = prev_end
        else:
            prev_full_start = date(
                ranges["meta"]["previous_year"],
                ranges["meta"]["previous_month"],
                1,
            )
            last_day_prev = monthrange(prev_full_start.year, prev_full_start.month)[1]
            prev_full_end = date(prev_full_start.year, prev_full_start.month, last_day_prev)

        key_column = "sku"

        if country == "global":
            key_column = "product_name"

            from app.routes.amazon_api_routes import get_current_global_data_for_live_bi
            current_global_payload = get_current_global_data_for_live_bi(user_id)

            previous_global_payload = get_previous_global_data_for_live_bi(
                user_id=user_id,
                as_of=as_of,
                start_day=start_day,
                end_day=end_day,
                end_day_uk=end_day_uk,
                end_day_us=end_day_us,
                period_mode=period_mode,
            )
            prev_period_meta = previous_global_payload.get("previous_period") or {}
            prev_end_uk = date.fromisoformat(prev_period_meta.get("prev_end_uk", prev_end.isoformat()))
            prev_end_us = date.fromisoformat(prev_period_meta.get("prev_end_us", prev_end.isoformat()))

            curr_global_items = remove_total_rows(
                current_global_payload.get("skuwise_items_global", [])
            )
            prev_global_items = remove_total_rows(
                previous_global_payload.get("skuwise_items_global", [])
            )

            # =========================================================
            # ✅ GLOBAL current:
            # Read productwise ads_spend, cm2_profit, cm2_profit_per_unit
            # from current global monthly table.
            # =========================================================
            curr_global_ads_cm2_map, curr_global_ads_cm2_totals = fetch_current_global_monthly_ads_cm2(
                user_id=int(user_id),
                year=int(ranges["meta"]["current_year"]),
                month=int(ranges["meta"]["current_month"]),
            )

            # =========================================================
            # ✅ GLOBAL current source correction:
            # Correct current_global_payload itself so every downstream
            # consumer uses the same total CM2 value.
            #
            # Source of truth:
            # skuwisemonthly_{user_id}_global_{month}{year}_table
            # TOTAL row -> total_cm2_profit
            # =========================================================
            correct_global_current_cm2 = float(
                curr_global_ads_cm2_totals.get("total_cm2_profit")
                or curr_global_ads_cm2_totals.get("cm2_profit")
                or 0.0
            )

            correct_global_current_cm2_per_unit = float(
                curr_global_ads_cm2_totals.get("cm2_profit_per_unit")
                or 0.0
            )

            if not isinstance(current_global_payload.get("derived_totals_global"), dict):
                current_global_payload["derived_totals_global"] = {}

            current_global_payload["derived_totals_global"]["cm2_profit"] = round(
                correct_global_current_cm2,
                2,
            )
            current_global_payload["derived_totals_global"]["total_cm2_profit"] = round(
                correct_global_current_cm2,
                2,
            )
            current_global_payload["derived_totals_global"]["cm2_profit_per_unit"] = round(
                correct_global_current_cm2_per_unit,
                2,
            )

            current_global_payload["derived_totals_global"]["cm2_profit_source_table"] = (
                curr_global_ads_cm2_totals.get("source_table")
            )
            current_global_payload["derived_totals_global"]["cm2_profit_source_column"] = (
                curr_global_ads_cm2_totals.get("cm2_profit_source_column")
            )


            curr_global_items = attach_current_global_ads_cm2_to_rows(
                curr_global_items,
                curr_global_ads_cm2_map,
            )

            # =========================================================
            # ✅ GLOBAL previous MTD ads:
            # Do NOT read previous ads from previous global monthly table.
            # Read previous MTD UK + US adsdaily, convert UK to USD,
            # then aggregate by product_name.
            # =========================================================
            prev_global_ads_map, prev_global_ads_totals = fetch_global_previous_mtd_ads_from_adsdaily(
                user_id=int(user_id),
                prev_start=prev_start,
                prev_end=prev_end,
                curr_end=curr_end,
            )

            prev_global_items = attach_previous_global_ads_to_rows(
                prev_global_items,
                prev_global_ads_map,
            )

            # =========================================================
            # ✅ GLOBAL previous productwise CM2:
            # Previous CM2 = Previous CM1 Profit - Previous Ads Spend
            # Previous CM2/unit = Previous CM2 / Previous Units
            #
            # Important:
            # - Previous ads already comes from adsdaily UK + US converted to USD.
            # - Previous profit comes from previous global product rows.
            # - Do NOT use previous monthly CM2 table for productwise previous CM2.
            # =========================================================
            prev_global_items = attach_previous_global_calculated_cm2_to_rows(
                prev_global_items
            )

            curr_uk_items = remove_total_rows(
                current_global_payload.get("skuwise_items_uk", [])
            )
            curr_us_items = remove_total_rows(
                current_global_payload.get("skuwise_items_us", [])
            )

            prev_uk_items = remove_total_rows(
                previous_global_payload.get("skuwise_items_uk", [])
            )
            prev_us_items = remove_total_rows(
                previous_global_payload.get("skuwise_items_us", [])
            )

            prev_data_aligned, curr_data = align_prev_curr_by_product_name(
                prev_global_items,
                curr_global_items,
            )

            if not curr_data:
                return jsonify({
                    "status": "loading",
                    "message": "Global data is still syncing. Please wait a few seconds."
                }), 202

            growth_data = calculate_growth(
                prev_data_aligned,
                curr_data,
                key="product_name",
            )

            prev_keys = {
                r.get("product_name")
                for r in prev_data_aligned
                if r.get("product_name")
            }

            existing = [
                r for r in growth_data
                if r.get("product_name") in prev_keys
                and r.get("Sales Mix (Current)") is not None
            ]

            existing_sorted = sorted(
                existing,
                key=lambda x: x["Sales Mix (Current)"],
                reverse=True,
            )

            # -------------------------------------------------
            # GLOBAL DISPLAY RULE:
            # Show top 5 products + one combined Other SKUs card
            # -------------------------------------------------
            top_80_skus = existing_sorted[:5]
            other_skus = existing_sorted[5:]

            # -------------------------------------------------
            # GLOBAL: Combined Other SKUs card
            # -------------------------------------------------
            other_products_total_row = None

            if other_skus:
                other_product_names = {
                    r.get("product_name")
                    for r in other_skus
                    if r.get("product_name")
                }

                prev_other_products = [
                    r for r in prev_data_aligned
                    if r.get("product_name") in other_product_names
                ]

                curr_other_products = [
                    r for r in curr_data
                    if r.get("product_name") in other_product_names
                ]

                other_products_total_row = build_segment_total_row(
                    prev_other_products,
                    curr_other_products,
                    key="product_name",
                    label="Other SKUs",
                )

                if other_products_total_row:
                    other_products_total_row["product_name"] = "Other SKUs"
                    other_products_total_row["is_other_skus_card"] = True


            prev_label = _format_live_period_label(prev_start, prev_end)
            curr_label = _format_live_period_label(curr_start, curr_end)

            prev_totals = aggregate_totals(prev_data_aligned)
            curr_totals = aggregate_totals(curr_data)

            # ✅ Previous global ads from previous MTD adsdaily UK + US converted to USD
            prev_totals["ads_spend"] = prev_global_ads_totals.get("ads_spend", 0.0)
            prev_totals["advertising"] = prev_global_ads_totals.get("ads_spend", 0.0)

            # ✅ Current global ads from current global monthly product rows
            curr_totals["ads_spend"] = curr_global_ads_cm2_totals.get("ads_spend", 0.0)
            curr_totals["advertising"] = curr_global_ads_cm2_totals.get("ads_spend", 0.0)

            # ✅ GLOBAL CURRENT TOTAL CM2:
            # Source object was corrected above, so read from current_global_payload.
            # Productwise rows still use product row cm2_profit.
            # Overall/business summary uses TOTAL row total_cm2_profit.
            current_global_totals_source = current_global_payload.get("derived_totals_global", {}) or {}

            curr_totals["cm2_profit"] = current_global_totals_source.get("total_cm2_profit", 0.0)
            curr_totals["total_cm2_profit"] = current_global_totals_source.get("total_cm2_profit", 0.0)
            curr_totals["cm2_profit_per_unit"] = current_global_totals_source.get("cm2_profit_per_unit", 0.0)

            # ✅ Debug/source tracking
            curr_totals["cm2_profit_source_table"] = current_global_totals_source.get("cm2_profit_source_table")
            curr_totals["cm2_profit_source_column"] = current_global_totals_source.get("cm2_profit_source_column")


            prev_totals["total_asp"] = compute_total_asp(prev_data_aligned)
            curr_totals["total_asp"] = compute_total_asp(curr_data)

            prev_totals["unit_wise_profitability"] = compute_total_unit_profitability(
                prev_data_aligned
            )
            curr_totals["unit_wise_profitability"] = compute_total_unit_profitability(
                curr_data
            )

            currency = {
                "symbol": "$",
                "code": "USD",
            }

            # ✅ GLOBAL: available countries must be created BEFORE coverage context
            available_countries = (
                current_global_payload.get("available_countries")
                or previous_global_payload.get("available_countries")
                or []
            )

            # Optional fallback: if payload does not send available_countries
            if not available_countries:
                available_countries = []
                if curr_uk_items or prev_uk_items:
                    available_countries.append("uk")
                if curr_us_items or prev_us_items:
                    available_countries.append("us")

            # -------------------------------------------------
            # GLOBAL: Target + Inventory Coverage Context
            # -------------------------------------------------
            def _safe_float_global(value, default=0.0):
                try:
                    if value is None:
                        return default
                    return float(value)
                except Exception:
                    return default


            def _build_global_target_context():
                """
                Global target = UK target converted to USD + US target.
                Current net sales should use Global dashboard net sales first.
                """

                def _get_first_number(source: dict, keys: list[str], default=0.0):
                    source = source or {}

                    for key in keys:
                        value = source.get(key)

                        if value in (None, "", "nan", "None", "null"):
                            continue

                        try:
                            return float(value)
                        except Exception:
                            continue

                    return default

                uk_to_usd_rate = fetch_conversion_rate(
                    country="us",
                    year=curr_end.year,
                    month_name=month_name[curr_end.month].lower(),
                    user_currency="gbp",
                    selected_currency="usd",
                ) or 1.0

                curr_global_totals_for_target = current_global_payload.get("derived_totals_global", {}) or {}
                curr_uk_totals_for_target = current_global_payload.get("derived_totals_uk", {}) or {}
                curr_us_totals_for_target = current_global_payload.get("derived_totals_us", {}) or {}

                # ✅ Main source: Global dashboard net sales
                global_current_net_sales = _get_first_number(
                    curr_global_totals_for_target,
                    [
                        "net_sales",
                        "total_current_net_sales",
                        "current_net_sales",
                        "sales",
                        "sales_metric",
                    ],
                )

                # Backup country-level current sales
                uk_current_net_sales_usd = _get_first_number(
                    curr_uk_totals_for_target,
                    [
                        "net_sales",
                        "total_current_net_sales",
                        "current_net_sales",
                        "sales",
                        "sales_metric",
                    ],
                )

                us_current_net_sales = _get_first_number(
                    curr_us_totals_for_target,
                    [
                        "net_sales",
                        "total_current_net_sales",
                        "current_net_sales",
                        "sales",
                        "sales_metric",
                    ],
                )

                uk_target_raw = fetch_live_target_context(
                    user_id=user_id,
                    country="uk",
                    curr_end=curr_end,
                    current_net_sales=uk_current_net_sales_usd,
                )

                us_target_raw = fetch_live_target_context(
                    user_id=user_id,
                    country="us",
                    curr_end=curr_end,
                    current_net_sales=us_current_net_sales,
                )

                uk_target_sales_usd = _safe_float_global(uk_target_raw.get("target_sales")) * uk_to_usd_rate
                uk_current_sales_usd = _safe_float_global(uk_target_raw.get("current_net_sales")) * uk_to_usd_rate
                uk_expected_sales_usd = _safe_float_global(uk_target_raw.get("expected_sales_till_date")) * uk_to_usd_rate
                uk_remaining_usd = _safe_float_global(uk_target_raw.get("target_remaining")) * uk_to_usd_rate

                us_target_sales = _safe_float_global(us_target_raw.get("target_sales"))
                us_current_sales = _safe_float_global(us_target_raw.get("current_net_sales"))
                us_expected_sales = _safe_float_global(us_target_raw.get("expected_sales_till_date"))
                us_remaining = _safe_float_global(us_target_raw.get("target_remaining"))

                target_sales = uk_target_sales_usd + us_target_sales

                # ✅ Important fix:
                # Use Global dashboard net sales first, otherwise use country-level backup.
                current_net_sales = global_current_net_sales or (uk_current_sales_usd + us_current_sales)

                expected_sales_till_date = uk_expected_sales_usd + us_expected_sales

                target_remaining = max(target_sales - current_net_sales, 0.0)

                target_achievement_pct = (
                    round((current_net_sales / target_sales) * 100, 2)
                    if target_sales else 0.0
                )

                target_trend_pct = (
                    round(((current_net_sales - expected_sales_till_date) / target_sales) * 100, 2)
                    if target_sales else 0.0
                )

                

                return {
                    "target_sales": round(target_sales, 2),
                    "current_net_sales": round(current_net_sales, 2),
                    "expected_sales_till_date": round(expected_sales_till_date, 2),
                    "target_achievement_pct": target_achievement_pct,
                    "target_remaining": round(target_remaining, 2),
                    "target_trend_pct": target_trend_pct,
                    "target_trend": round(current_net_sales - expected_sales_till_date, 2),
                    "current_day": curr_end.day,
                    "total_days_in_month": monthrange(curr_end.year, curr_end.month)[1],
                    "target_source": "global_combined_country_targets",
                    "country_split": {
                        "uk": {
                            **uk_target_raw,
                            "currency": "GBP",
                            "converted_currency": "USD",
                            "conversion_rate": uk_to_usd_rate,
                            "target_sales_usd": round(uk_target_sales_usd, 2),
                            "current_net_sales_usd": round(uk_current_sales_usd, 2),
                            "expected_sales_till_date_usd": round(uk_expected_sales_usd, 2),
                            "target_remaining_usd": round(uk_remaining_usd, 2),
                        },
                        "us": {
                            **us_target_raw,
                            "currency": "USD",
                        },
                    },
                }


            def _build_global_portfolio_coverage_context():
                """
                Global coverage = total available units / required coverage basis across UK + US.
                Because coverage is country-specific, we keep UK/US split also.
                """
                def _country_coverage(country_key):
                    inventory_map, inventory_totals = fetch_current_inventory_snapshot(
                        user_id=user_id,
                        country=country_key,
                        year=ranges["meta"]["current_year"],
                        month=ranges["meta"]["current_month"],
                    )

                    policy = fetch_inventory_policy_context(user_id, country_key)

                    avg_coverage_ratio_months = _safe_float_global(
                        inventory_totals.get("avg_coverage_ratio_months")
                    )

                    available_total = _safe_float_global(
                        inventory_totals.get("available_total")
                    )

                    required_coverage_months = _safe_float_global(
                        policy.get("required_coverage_months")
                    )

                    if not required_coverage_months:
                        required_coverage_months = (
                            _safe_float_global(policy.get("sea_threshold_weeks"))
                            / 4.345
                        )

                    coverage_gap_months = round(avg_coverage_ratio_months - required_coverage_months, 2)

                    coverage_tolerance_months = 0.25

                    if avg_coverage_ratio_months <= 0 or required_coverage_months <= 0:
                        inventory_coverage_status = "insufficient_data"
                    elif avg_coverage_ratio_months < required_coverage_months - coverage_tolerance_months:
                        inventory_coverage_status = "low_stock"
                    elif avg_coverage_ratio_months > required_coverage_months + coverage_tolerance_months:
                        inventory_coverage_status = "overstock"
                    else:
                        inventory_coverage_status = "correct_stock"

                    return {
                        "available_total": round(available_total, 2),
                        "avg_coverage_ratio_months": round(avg_coverage_ratio_months, 2),
                        "total_coverage_ratio_months": round(avg_coverage_ratio_months, 2),
                        "ship_time_weeks": _safe_float_global(policy.get("ship_time_weeks")),
                        "air_time_weeks": _safe_float_global(policy.get("air_time_weeks")),
                        "stock_unit_weeks": _safe_float_global(policy.get("stock_unit_weeks")),
                        "sea_threshold_weeks": _safe_float_global(policy.get("sea_threshold_weeks")),
                        "air_threshold_weeks": _safe_float_global(policy.get("air_threshold_weeks")),
                        "required_coverage_months": round(required_coverage_months, 2),
                        "coverage_gap_months": coverage_gap_months,
                        "inventory_coverage_status": inventory_coverage_status,
                        "source_table": inventory_totals.get("source_table"),
                    }

                uk_cov = _country_coverage("uk") if "uk" in available_countries else {}
                us_cov = _country_coverage("us") if "us" in available_countries else {}

                countries = [x for x in [uk_cov, us_cov] if x]

                total_available = sum(_safe_float_global(x.get("available_total")) for x in countries)

                # Weighted average by available inventory.
                if total_available:
                    total_coverage_ratio_months = sum(
                        _safe_float_global(x.get("total_coverage_ratio_months"))
                        * _safe_float_global(x.get("available_total"))
                        for x in countries
                    ) / total_available

                    required_coverage_months = sum(
                        _safe_float_global(x.get("required_coverage_months"))
                        * _safe_float_global(x.get("available_total"))
                        for x in countries
                    ) / total_available
                else:
                    total_coverage_ratio_months = 0.0
                    required_coverage_months = 0.0

                coverage_gap_months = round(total_coverage_ratio_months - required_coverage_months, 2)

                coverage_tolerance_months = 0.25

                if total_coverage_ratio_months <= 0 or required_coverage_months <= 0:
                    inventory_coverage_status = "insufficient_data"
                elif total_coverage_ratio_months < required_coverage_months - coverage_tolerance_months:
                    inventory_coverage_status = "low_stock"
                elif total_coverage_ratio_months > required_coverage_months + coverage_tolerance_months:
                    inventory_coverage_status = "overstock"
                else:
                    inventory_coverage_status = "correct_stock"


                # -------------------------------------------------
                # GLOBAL AI DISPLAY: keep UK and US coverage separate
                # -------------------------------------------------
                uk_ratio = _safe_float_global(uk_cov.get("avg_coverage_ratio_months"))
                uk_required = _safe_float_global(uk_cov.get("required_coverage_months"))
                uk_gap = _safe_float_global(uk_cov.get("coverage_gap_months"))
                uk_status = uk_cov.get("inventory_coverage_status")

                us_ratio = _safe_float_global(us_cov.get("avg_coverage_ratio_months"))
                us_required = _safe_float_global(us_cov.get("required_coverage_months"))
                us_gap = _safe_float_global(us_cov.get("coverage_gap_months"))
                us_status = us_cov.get("inventory_coverage_status")

                coverage_split_text_parts = []

                if uk_cov:
                    coverage_split_text_parts.append(
                        f"UK coverage ratio is {uk_ratio:.2f} months against required coverage of {uk_required:.2f} months, "
                        f"with a gap of {uk_gap:.2f} months and status {uk_status}."
                    )

                if us_cov:
                    coverage_split_text_parts.append(
                        f"US coverage ratio is {us_ratio:.2f} months against required coverage of {us_required:.2f} months, "
                        f"with a gap of {us_gap:.2f} months and status {us_status}."
                    )

                return {
                    "available_total": round(total_available, 2),

                    # Global weighted average - keep only for fallback/cards
                    "avg_coverage_ratio_months": round(total_coverage_ratio_months, 2),
                    "total_coverage_ratio_months": round(total_coverage_ratio_months, 2),
                    "required_coverage_months": round(required_coverage_months, 2),
                    "coverage_gap_months": coverage_gap_months,
                    "inventory_coverage_status": inventory_coverage_status,

                    # AI should use these fields for Global summary
                    "coverage_view": "country_split",
                    "coverage_split_text": " ".join(coverage_split_text_parts),

                    "country_split": {
                        "uk": uk_cov,
                        "us": us_cov,
                    },
                }
                


            global_target_context = _build_global_target_context()
            global_portfolio_coverage_context = _build_global_portfolio_coverage_context()

            

            # -------------------------------------------------
            # GLOBAL: Portfolio inventory blocks by available country only
            # Keep response structure same:
            # portfolio_inventory_block = {"uk": "...", "us": "..."}
            # portfolio_inventory_alerts = {"uk": {...}, "us": {...}}
            # -------------------------------------------------

            try:
                portfolio_inventory_alerts_uk = {}
                portfolio_inventory_alerts_us = {}

                portfolio_inventory_block_uk = ""
                portfolio_inventory_block_us = ""

                if "uk" in available_countries:
                    inv_df_uk = fetch_inventory_aged_by_user(user_id, "uk")

                    portfolio_inventory_alerts_uk = build_portfolio_inventory_alerts(
                        inv_df_uk,
                        user_id=user_id,
                        country="uk",
                    )

                    portfolio_inventory_block_uk = render_portfolio_inventory_block(
                        inventory_alerts=portfolio_inventory_alerts_uk,
                        currency_symbol="£",
                    )

                if "us" in available_countries:
                    inv_df_us = fetch_inventory_aged_by_user(user_id, "us")

                    portfolio_inventory_alerts_us = build_portfolio_inventory_alerts(
                        inv_df_us,
                        user_id=user_id,
                        country="us",
                    )

                    portfolio_inventory_block_us = render_portfolio_inventory_block(
                        inventory_alerts=portfolio_inventory_alerts_us,
                        currency_symbol="$",
                    )

            except Exception as e:

                portfolio_inventory_alerts_uk = {}
                portfolio_inventory_alerts_us = {}

                portfolio_inventory_block_uk = ""
                portfolio_inventory_block_us = ""

            sku_context = build_sku_context(
                top_80_skus + ([other_products_total_row] if other_products_total_row else []),
                max_items=6,
            )

            global_summary_products = (
                top_80_skus + ([other_products_total_row] if other_products_total_row else [])
            )

            payload_ai = build_ai_summary(
            prev_totals,
            curr_totals,
            global_summary_products,
            prev_label,
            curr_label,
            sku_context=sku_context,
            inventory_signals={},
            portfolio_inventory_alerts={
                "uk": portfolio_inventory_alerts_uk,
                "us": portfolio_inventory_alerts_us,
            },
            prev_fee_totals=previous_global_payload.get("derived_totals_global", {}),
            curr_fee_totals=current_global_payload.get("derived_totals_global", {}),

            # For global, do not call fetch_estimated_storage_cost_next_month(user_id, "global")
            # because inventory tables are country-specific.
            estimated_storage_cost_next_month=(
                fetch_estimated_storage_cost_next_month(user_id, "uk")
                + fetch_estimated_storage_cost_next_month(user_id, "us")
            ),

            currency=currency,
            user_objective=user_objective,
            movement_context=movement_context,
            sku_to_product={},
            user_id=user_id,
            country="global",
            current_year=ranges["meta"]["current_year"],
            current_month=ranges["meta"]["current_month"],

            # ✅ Global AI context
            portfolio_coverage_context=global_portfolio_coverage_context,
            target_context=global_target_context,
        )

           
            # -------------------------------------------------
            # GLOBAL: Country split for deeper UK vs US summary
            # -------------------------------------------------
            prev_uk_aligned_for_summary, curr_uk_aligned_for_summary = align_prev_curr_by_sku(
                prev_uk_items,
                curr_uk_items,
            )

            prev_us_aligned_for_summary, curr_us_aligned_for_summary = align_prev_curr_by_sku(
                prev_us_items,
                curr_us_items,
            )

            uk_growth_for_summary = calculate_growth(
                prev_uk_aligned_for_summary,
                curr_uk_aligned_for_summary,
                key="sku",
            )

            us_growth_for_summary = calculate_growth(
                prev_us_aligned_for_summary,
                curr_us_aligned_for_summary,
                key="sku",
            )

            def _country_driver_summary(growth_rows):
                rows = growth_rows or []

                total_units_curr = sum(float(r.get("quantity_curr") or 0) for r in rows)
                total_units_prev = sum(float(r.get("quantity_prev") or 0) for r in rows)

                total_sales_curr = sum(float(r.get("net_sales_curr") or 0) for r in rows)
                total_sales_prev = sum(float(r.get("net_sales_prev") or 0) for r in rows)

                total_profit_curr = sum(float(r.get("profit_curr") or 0) for r in rows)
                total_profit_prev = sum(float(r.get("profit_prev") or 0) for r in rows)

                total_unit_profit_curr = (
                    total_profit_curr / total_units_curr
                    if total_units_curr else 0
                )

                total_unit_profit_prev = (
                    total_profit_prev / total_units_prev
                    if total_units_prev else 0
                )

                total_asp_curr = (
                    total_sales_curr / total_units_curr
                    if total_units_curr else 0
                )

                total_asp_prev = (
                    total_sales_prev / total_units_prev
                    if total_units_prev else 0
                )

                def pct(curr, prev):
                    if not prev:
                        return None
                    return ((curr - prev) / abs(prev)) * 100

                return {
                    "units": {
                        "previous": total_units_prev,
                        "current": total_units_curr,
                        "absolute_change": total_units_curr - total_units_prev,
                        "pct_change": pct(total_units_curr, total_units_prev),
                    },
                    "net_sales": {
                        "previous": total_sales_prev,
                        "current": total_sales_curr,
                        "absolute_change": total_sales_curr - total_sales_prev,
                        "pct_change": pct(total_sales_curr, total_sales_prev),
                    },
                    "cm1_profit": {
                        "previous": total_profit_prev,
                        "current": total_profit_curr,
                        "absolute_change": total_profit_curr - total_profit_prev,
                        "pct_change": pct(total_profit_curr, total_profit_prev),
                    },
                    "cm1_profit_per_unit": {
                        "previous": total_unit_profit_prev,
                        "current": total_unit_profit_curr,
                        "absolute_change": total_unit_profit_curr - total_unit_profit_prev,
                        "pct_change": pct(total_unit_profit_curr, total_unit_profit_prev),
                    },
                    "asp": {
                        "previous": total_asp_prev,
                        "current": total_asp_curr,
                        "absolute_change": total_asp_curr - total_asp_prev,
                        "pct_change": pct(total_asp_curr, total_asp_prev),
                    },
                }

            def _top_country_products(growth_rows, limit=5):
                return sorted(
                    [
                        r for r in (growth_rows or [])
                        if r.get("Sales Mix (Current)") is not None
                    ],
                    key=lambda x: x.get("Sales Mix (Current)") or 0,
                    reverse=True,
                )[:limit]

            payload_ai["country_split"] = {
                "uk": {
                    "previous": previous_global_payload.get("derived_totals_uk", {}),
                    "current": current_global_payload.get("derived_totals_uk", {}),
                    "driver_summary": _country_driver_summary(uk_growth_for_summary),
                    "top_products": _top_country_products(uk_growth_for_summary),
                },
                "us": {
                    "previous": previous_global_payload.get("derived_totals_us", {}),
                    "current": current_global_payload.get("derived_totals_us", {}),
                    "driver_summary": _country_driver_summary(us_growth_for_summary),
                    "top_products": _top_country_products(us_growth_for_summary),
                },
            }
            # -------------------------------------------------
            # GLOBAL: ACOS / TACoS + CLEAN CM1 METRICS
            # -------------------------------------------------
            def _safe_float(value, default=0.0):
                try:
                    if value is None:
                        return default
                    return float(value)
                except Exception:
                    return default


            def _pct_change(curr, prev):
                curr = _safe_float(curr)
                prev = _safe_float(prev)

                if prev == 0:
                    return 0.0

                return round(((curr - prev) / abs(prev)) * 100, 2)


            curr_global_for_summary = current_global_payload.get("derived_totals_global", {}) or {}
            prev_global_for_summary = previous_global_payload.get("derived_totals_global", {}) or {}
            aligned_global_for_summary = previous_global_payload.get("aligned_totals_global", {}) or {}

            # -----------------------------
            # CM1 CLEAN GLOBAL METRICS
            # -----------------------------
            current_units = _safe_float(curr_global_for_summary.get("quantity"))
            previous_units = _safe_float(prev_global_for_summary.get("quantity"))

            current_net_sales = _safe_float(curr_global_for_summary.get("net_sales"))
            previous_net_sales = _safe_float(
                prev_global_for_summary.get("net_sales")
                or aligned_global_for_summary.get("total_previous_net_sales")
            )

            # IMPORTANT: CM1 Profit only = profit
            current_cm1_profit = _safe_float(curr_global_for_summary.get("profit"))
            previous_cm1_profit = _safe_float(
                prev_global_for_summary.get("profit")
                or aligned_global_for_summary.get("total_previous_profit")
            )

            current_cm1_profit_per_unit = (
                current_cm1_profit / current_units
                if current_units else 0.0
            )

            previous_cm1_profit_per_unit = (
                previous_cm1_profit / previous_units
                if previous_units else 0.0
            )

            current_asp = _safe_float(curr_global_for_summary.get("asp"))
            previous_asp = _safe_float(prev_global_for_summary.get("asp"))

            if not current_asp and current_units:
                current_asp = current_net_sales / current_units

            if not previous_asp and previous_units:
                previous_asp = previous_net_sales / previous_units

            # -----------------------------
            # ACOS / TACoS
            # -----------------------------
            current_ads = _safe_float(
                curr_global_for_summary.get("advertising_fees")
                or curr_global_for_summary.get("total_ads")
            )

            previous_ads = _safe_float(
                prev_global_for_summary.get("advertising_fees")
                or aligned_global_for_summary.get("total_previous_advertising")
            )

            # Prefer dashboard TACoS / ACOS if available
            current_acos = _safe_float(
                curr_global_for_summary.get("tacos_total_advertising_cost_of_sale")
            )

            # Fallback calculation
            if not current_acos and current_net_sales:
                current_acos = round((current_ads / current_net_sales) * 100, 2)

            previous_acos = (
                round((previous_ads / previous_net_sales) * 100, 2)
                if previous_net_sales else 0.0
            )

            acos_pct_change = _pct_change(current_acos, previous_acos)

            if current_acos < previous_acos:
                acos_interpretation = "improved"
                acos_direction_text = (
                    f"ACOS/TACoS decreased from {previous_acos:.2f}% to {current_acos:.2f}%, "
                    f"meaning advertising efficiency improved by {abs(acos_pct_change):.2f}%."
                )
                acos_improvement_pct = abs(acos_pct_change)
            elif current_acos > previous_acos:
                acos_interpretation = "worsened"
                acos_direction_text = (
                    f"ACOS/TACoS increased from {previous_acos:.2f}% to {current_acos:.2f}%, "
                    f"meaning advertising efficiency worsened by {abs(acos_pct_change):.2f}%."
                )
                acos_improvement_pct = 0.0
            else:
                acos_interpretation = "stable"
                acos_direction_text = (
                    f"ACOS/TACoS remained unchanged at {current_acos:.2f}%."
                )
                acos_improvement_pct = 0.0

            acos_context = {
                "metric": "ACOS/TACoS",
                "current": round(current_acos, 2),
                "previous": round(previous_acos, 2),
                "pct_change": round(acos_pct_change, 2),
                "improvement_pct": round(acos_improvement_pct, 2),
                "current_ads": round(current_ads, 2),
                "previous_ads": round(previous_ads, 2),
                "ads_pct_change": _pct_change(current_ads, previous_ads),
                "lower_is_better": True,
                "interpretation": acos_interpretation,
                "direction_text": acos_direction_text,
            }

            clean_global_metrics = {
                "units": {
                    "current": round(current_units, 2),
                    "previous": round(previous_units, 2),
                    "pct_change": _pct_change(current_units, previous_units),
                },
                "net_sales": {
                    "current": round(current_net_sales, 2),
                    "previous": round(previous_net_sales, 2),
                    "pct_change": _pct_change(current_net_sales, previous_net_sales),
                },
                "cm1_profit": {
                    "current": round(current_cm1_profit, 2),
                    "previous": round(previous_cm1_profit, 2),
                    "pct_change": _pct_change(current_cm1_profit, previous_cm1_profit),
                },
                "cm1_profit_per_unit": {
                    "current": round(current_cm1_profit_per_unit, 2),
                    "previous": round(previous_cm1_profit_per_unit, 2),
                    "pct_change": _pct_change(
                        current_cm1_profit_per_unit,
                        previous_cm1_profit_per_unit,
                    ),
                },
                "asp": {
                    "current": round(current_asp, 2),
                    "previous": round(previous_asp, 2),
                    "pct_change": _pct_change(current_asp, previous_asp),
                },
                "acos": acos_context,
            }

            # ✅ Add global target + coverage into cache hash inputs
            curr_totals["target_sales"] = global_target_context.get("target_sales", 0.0)
            curr_totals["target_achievement_pct"] = global_target_context.get("target_achievement_pct", 0.0)
            curr_totals["target_remaining"] = global_target_context.get("target_remaining", 0.0)
            curr_totals["target_trend_pct"] = global_target_context.get("target_trend_pct", 0.0)

            curr_totals["avg_coverage_ratio_months"] = global_portfolio_coverage_context.get("avg_coverage_ratio_months", 0.0)
            curr_totals["required_coverage_months"] = global_portfolio_coverage_context.get("required_coverage_months", 0.0)
            curr_totals["coverage_gap_months"] = global_portfolio_coverage_context.get("coverage_gap_months", 0.0)

            objective_hash = generate_live_ai_cache_hash(
                user_objective=user_objective,
                prev_totals=prev_totals,
                curr_totals=curr_totals,
            )

            cached_ai = None
            ai_cache_record = None
            ai_last_refreshed_at = None

            if not manual_ai_refresh:
                cached_ai = get_cached_live_ai(
                    user_id=user_id,
                    country="global",
                    start_date=curr_start,
                    end_date=ai_refresh_slot,
                    objective_hash=objective_hash,
                )

                if live_ai_client is not None and not data_only_refresh and _live_ai_cache_is_empty(cached_ai):
                    cached_ai = None
                if cached_ai:
                    ai_last_refreshed_at = format_ai_last_refreshed_at(
                        cached_ai.get("created_at"),
                        "global",
                    )

            analysis = {}
            summary_out = {
                "summary_text": "",
                "metric_bullets": [],
            }
            global_strategy_parsed = {}

            if cached_ai:
                analysis = cached_ai["analysis"]
                summary_out = cached_ai["summary"]
                global_strategy_parsed = cached_ai.get("strategy", {}) or {}
            elif data_only_refresh:
                analysis = {}
                summary_out = {
                    "summary_text": "",
                    "metric_bullets": [],
                }
                global_strategy_parsed = {}
            else:
                try:
                    analysis = run_live_prompt_1_analysis(payload_ai, chatbot_client=live_ai_client)

                    summary_out = run_live_prompt_1_5_summary(
                    chatbot_client=live_ai_client,
                    analysis_output=analysis,
                    numeric_context={
                    "report_type": "global",
                    "periods": payload_ai["periods"],
                    "pct_changes": payload_ai["pct_changes"],
                    "selling_costs": payload_ai["selling_costs"],
                    "roas": payload_ai["roas"],
                    "movement_context": payload_ai["movement_context"],
                    "currency": payload_ai["currency"],

                    # ✅ Global target + inventory coverage
                    "target_context": global_target_context,
                    "portfolio_coverage_context": global_portfolio_coverage_context,

                    # Important: force country-level global comparison
                    "country_split": payload_ai.get("country_split", {}),
                    "global_top_products": top_80_skus[:5],

                    # Use this as the MAIN source for executive summary
                    "clean_global_metrics": clean_global_metrics,

                    # Keep raw totals only for backup/context
                    "global_totals": {
                        "previous": previous_global_payload.get("derived_totals_global", {}),
                        "current": current_global_payload.get("derived_totals_global", {}),
                        "aligned_previous": previous_global_payload.get("aligned_totals_global", {}),
                    },

                    # Direct ACOS/TACoS context
                    "acos": acos_context,

                    # Important: force CM1 only
                    "profit_metric": "CM1 Profit",

                    "metric_rules": {
                        "primary_source": "Use numeric_context.clean_global_metrics as the primary source for Units, Net Sales, CM1 Profit, CM1 Profit per Unit, ASP, and ACOS/TACoS.",
                        "profit_metric_source": "Use CM1 Profit only from clean_global_metrics.cm1_profit for CM1 lines.",
                        "cm2_profit_source": (
                            "For CM2 Profit line, use numeric_context.global_totals.current.total_cm2_profit "
                            "or numeric_context.global_totals.current.cm2_profit. These values are already corrected "
                            "from the Global monthly TOTAL row total_cm2_profit."
                        ),
                        "target_source": "Use numeric_context.target_context for Global Target Progress. Do not use 0 values if target_context exists.",
                        "coverage_source": (
                            "For Global Inventory Coverage, do not use the combined/global average coverage ratio. "
                            "Use numeric_context.portfolio_coverage_context.coverage_split_text and show UK and US separately. "
                            "Mention each country's coverage ratio, required coverage, gap, and status. "
                            "Only use avg_coverage_ratio_months as fallback if country_split or coverage_split_text is missing."
                        ),
                        "acos_source": "Use numeric_context.acos as the source of truth for ACOS/TACoS.",
                        "acos_interpretation": "Lower ACOS/TACoS is better. If current is lower than previous, advertising efficiency improved.",
                    },
                },
                    user_objective=user_objective,
                )

                    

                except Exception as e:
                    pass


            # -------------------------------------------------
            # GLOBAL: Prompt-2 portfolio strategy
            # -------------------------------------------------
            if not global_strategy_parsed and not data_only_refresh:
                try:
                    global_live_context = []

                    for r in top_80_skus:
                        product_name = r.get("product_name")
                        if not product_name:
                            continue

                        global_live_context.append({
                            "sku": product_name,
                            "product_name": product_name,
                            "quantity": {
                                "previous": r.get("quantity_prev"),
                                "current": r.get("quantity_curr"),
                            },
                            "asp": {
                                "previous": r.get("asp_prev"),
                                "current": r.get("asp_curr"),
                            },
                            "net_sales": {
                                "previous": r.get("net_sales_prev"),
                                "current": r.get("net_sales_curr"),
                            },
                            "cm1_profit": {
                                "previous": r.get("profit_prev"),
                                "current": r.get("profit_curr"),
                            },
                            "profit_per_unit": {
                                "previous": r.get("unit_wise_profitability_prev"),
                                "current": r.get("unit_wise_profitability_curr"),
                            },
                            "movement_intensity": {
                                "units": (r.get("Unit Growth (%)") or {}).get("value"),
                                "asp": (r.get("ASP Growth (%)") or {}).get("value"),
                                "net_sales": (r.get("Net Sales Growth (%)") or {}).get("value"),
                                "cm1_profit": (r.get("CM1 Profit Impact (%)") or {}).get("value"),
                                "profit_per_unit": (r.get("Profit Per Unit (%)") or {}).get("value"),
                            },
                        })

                    global_ads_context = []

                    for r in top_80_skus:
                        product_name = r.get("product_name")
                        if not product_name:
                            continue

                        global_ads_context.append({
                            "sku": product_name,
                            "product_name": product_name,
                            "ads_spend_curr": r.get("ads_spend_curr", 0),
                            "acos_curr": r.get("acos_curr", 0),
                            "cm2_profit_curr": r.get("cm2_profit_curr", 0),
                            "cm2_margin_curr": r.get("cm2_margin_curr", 0),
                            "net_sales_curr": r.get("net_sales_curr", 0),
                        })

                    global_ads_monthly = {
                        "total_ads_spend": sum(float(r.get("ads_spend_curr") or 0) for r in top_80_skus),
                        "total_cm2_profit": sum(float(r.get("cm2_profit_curr") or 0) for r in top_80_skus),
                    }

                    global_inventory_alerts = {
                        "available_countries": available_countries,
                        "uk": portfolio_inventory_alerts_uk if "uk" in available_countries else {},
                        "us": portfolio_inventory_alerts_us if "us" in available_countries else {},
                    }

                    global_strategy_raw = run_prompt_2_strategy(
                        chatbot_client=live_ai_client,
                        analysis_insights=analysis or {},
                        objective_v2=user_objective,
                        focus_skus=[
                            r.get("product_name")
                            for r in top_80_skus
                            if r.get("product_name")
                        ],
                        sku_time_series={},
                        inventory_alerts=global_inventory_alerts,
                        sku_inventory_flags={},
                        country="global",
                        sku_ads_context=global_ads_context,
                        sku_live_context=global_live_context,
                        ads_monthly=global_ads_monthly,
                        remaining_skus_context={
                            "label": "Other SKUs",
                            "aggregated_metrics": other_products_total_row,
                            "products": other_skus,
                            "instruction": (
                                "You must generate BOTH fields for the aggregated Other SKUs group. "
                                "This is not a single SKU; it represents all products outside the top products. "
                                "Return a concise action recommendation under the exact key remaining_skus_recommendation. "
                                "Return the journey explanation under the exact key remaining_skus_journey_summary. "
                                "Do not omit remaining_skus_recommendation."
                            ),
                        } if other_products_total_row else {},
                    )

                    global_strategy_parsed = json.loads(global_strategy_raw) if global_strategy_raw else {}


                except Exception as e:
                    global_strategy_parsed = {}

            summary_out = _live_free_summary_if_needed(summary_out, live_ai_client, _live_fallback_payload(payload_ai, prev_totals, curr_totals))

            portfolio_recommendation = (
                global_strategy_parsed.get("portfolio_recommendation")
                or global_strategy_parsed.get("recommendation")
                or global_strategy_parsed.get("recommended_action")
            )

            if not portfolio_recommendation:
                portfolio_recommendation = _live_portfolio_fallback(_live_fallback_payload(payload_ai, prev_totals, curr_totals), live_ai_client)

            if not cached_ai and not data_only_refresh and not _live_free_ai_failed(live_ai_client):
                try:
                    ai_cache_record = save_live_ai_cache(
                        user_id=user_id,
                        country="global",
                        start_date=curr_start,
                        end_date=ai_refresh_slot,
                        objective_hash=objective_hash,
                        analysis=analysis,
                        summary=summary_out,
                        strategy=global_strategy_parsed,
                    )

                    ai_last_refreshed_at = format_ai_last_refreshed_at(
                        ai_cache_record.created_at,
                        "global",
                    )

                except Exception as e:

                    ai_last_refreshed_at = format_ai_last_refreshed_at(
                        datetime.utcnow(),
                        "global",
                    )

            
            if data_only_refresh:
                recommended_actions_uk = read_saved_country_recommendations(
                    user_id, "uk", anchor_year, anchor_month, curr_uk_items,
                )
                recommended_actions_us = read_saved_country_recommendations(
                    user_id, "us", anchor_year, anchor_month, curr_us_items,
                )
            else:
                recommended_actions_uk = build_global_country_recommendations(
                    user_id=user_id,
                    country="uk",
                    prev_items=prev_uk_items,
                    curr_items=curr_uk_items,
                    user_objective=user_objective,
                    currency_symbol="$",
                    anchor_year=anchor_year,
                    anchor_month=anchor_month,
                    analysis=analysis,
                    chatbot_client=live_ai_client,
                )

                recommended_actions_us = build_global_country_recommendations(
                    user_id=user_id,
                    country="us",
                    prev_items=prev_us_items,
                    curr_items=curr_us_items,
                    user_objective=user_objective,
                    currency_symbol="$",
                    anchor_year=anchor_year,
                    anchor_month=anchor_month,
                    analysis=analysis,
                    chatbot_client=live_ai_client,
                )

            product_journey = build_global_product_journey_from_country_actions(
                uk_actions=recommended_actions_uk,
                us_actions=recommended_actions_us,
                generate_ai=not data_only_refresh,
                chatbot_client=live_ai_client,
            )

            # -------------------------------------------------
            # GLOBAL: Add Other SKUs recommendation + journey
            # -------------------------------------------------
            other_skus_recommendation = None
            other_skus_journey = []

            if other_products_total_row:
                try:
                    remaining_context = global_strategy_parsed.get("remaining_skus_context") or {}
                    remaining_strategy = global_strategy_parsed.get("remaining_skus_strategy") or {}

                    other_skus_recommendation = (
                        global_strategy_parsed.get("remaining_skus_recommendation")
                        or global_strategy_parsed.get("other_skus_recommendation")
                        or global_strategy_parsed.get("other_products_recommendation")
                        or remaining_context.get("recommendation")
                        or remaining_strategy.get("recommendation")
                    )

                    raw_other_journey = (
                        global_strategy_parsed.get("remaining_skus_journey_summary")
                        or global_strategy_parsed.get("other_skus_journey_summary")
                        or global_strategy_parsed.get("other_products_journey_summary")
                        or []
                    )

                    if isinstance(raw_other_journey, list):
                        other_skus_journey = [str(x) for x in raw_other_journey if x]
                    elif isinstance(raw_other_journey, str) and raw_other_journey.strip():
                        other_skus_journey = [raw_other_journey.strip()]
                    else:
                        other_skus_journey = []

                except Exception as e:
                    other_skus_recommendation = None
                    other_skus_journey = []

                if not other_skus_recommendation:
                    other_skus_recommendation = None

                if not other_skus_journey:
                    other_skus_journey = []

               
                product_journey["other skus"] = {
                    "product_name": "Other SKUs",
                    "journey_comparison": other_skus_journey,
                    "uk": {},
                    "us": {},
                    "recommendation": other_skus_recommendation,
                    "journey_summary": other_skus_journey,
                    "is_other_skus_card": True,
                }

                other_products_total_row["recommendation"] = other_skus_recommendation
                other_products_total_row["journey_summary"] = other_skus_journey
                other_products_total_row["product_journey"] = other_skus_journey

            # -------------------------------------------------
            # GLOBAL: Daily series for charts
            # Best-effort: use whichever country exists.
            # Do NOT crash if UK or US historical/current table is missing.
            # -------------------------------------------------

            current_chart_rate = current_global_payload["conversion"]["rate"]
            previous_chart_rate = previous_global_payload["conversion"]["rate"]
            if period_mode == "last_30_days":
                # Use the same period-end exchange rate for charts, account
                # totals and the country/product breakdowns.
                current_chart_rate = fetch_conversion_rate(
                    country="us", year=curr_end.year,
                    month_name=month_name[curr_end.month].lower(),
                    user_currency="gbp", selected_currency="usd",
                ) or 1.0
                previous_chart_rate = fetch_conversion_rate(
                    country="us", year=prev_end.year,
                    month_name=month_name[prev_end.month].lower(),
                    user_currency="gbp", selected_currency="usd",
                ) or 1.0


            def safe_fetch_previous_period_data_for_global(user_id, country, start_date, end_date):
                try:
                    items, daily_rows = fetch_previous_period_data(
                        user_id,
                        country,
                        start_date,
                        end_date,
                    )
                    return items or [], daily_rows or []
                except Exception as e:
                    return [], []


            def safe_fetch_current_mtd_data_for_global(user_id, country, start_date, end_date):
                try:
                    if period_mode == "last_30_days":
                        items, daily_rows, dashboard_totals = fetch_last_30_days_current_data(
                            user_id,
                            country,
                            start_date,
                            end_date,
                            ranges["meta"]["today"],
                            include_dashboard_totals=True,
                        )
                    else:
                        items, daily_rows = fetch_current_mtd_data(
                            user_id,
                            country,
                            start_date,
                            end_date,
                        )
                        dashboard_totals = {}
                    return items or [], daily_rows or [], dashboard_totals or {}
                except Exception as e:
                    return [], [], {}


            # -------------------------------------------------
            # Previous FULL month daily series
            # Used by daily_series.previous_global / previous_uk / previous_us
            # -------------------------------------------------
            _, previous_uk_raw = safe_fetch_previous_period_data_for_global(
                user_id,
                "uk",
                prev_full_start,
                prev_full_end,
            )

            _, previous_us_raw = safe_fetch_previous_period_data_for_global(
                user_id,
                "us",
                prev_full_start,
                prev_full_end,
            )

            previous_uk = _convert_daily_series_to_usd(
                previous_uk_raw,
                previous_chart_rate,
            ) if previous_uk_raw else []

            previous_us = _tag_daily_series(
                previous_us_raw,
                "us",
            ) if previous_us_raw else []

            previous_global = _build_global_daily_series(
                previous_us,
                previous_uk,
            )


            # -------------------------------------------------
            # Current MTD daily series
            # Used by daily_series.current_mtd_global / current_mtd_uk / current_mtd_us
            # -------------------------------------------------
            (
                current_mtd_uk_sku_items,
                current_mtd_uk_raw,
                current_mtd_uk_totals,
            ) = safe_fetch_current_mtd_data_for_global(
                user_id,
                "uk",
                curr_start,
                curr_end,
            )

            (
                current_mtd_us_sku_items,
                current_mtd_us_raw,
                current_mtd_us_totals,
            ) = safe_fetch_current_mtd_data_for_global(
                user_id,
                "us",
                curr_start,
                curr_end,
            )

            current_mtd_uk = _convert_daily_series_to_usd(
                current_mtd_uk_raw,
                current_chart_rate,
            ) if current_mtd_uk_raw else []

            current_mtd_us = _tag_daily_series(
                current_mtd_us_raw,
                "us",
            ) if current_mtd_us_raw else []

            current_mtd_global = _build_global_daily_series(
                current_mtd_us,
                current_mtd_uk,
            )


            # -------------------------------------------------
            # Previous ALIGNED period daily series
            # Used by daily_series_aligned.previous_global / previous_uk / previous_us
            # -------------------------------------------------
            _, previous_aligned_uk_raw = safe_fetch_previous_period_data_for_global(
                user_id,
                "uk",
                prev_start,
                prev_end_uk,
            )

            _, previous_aligned_us_raw = safe_fetch_previous_period_data_for_global(
                user_id,
                "us",
                prev_start,
                prev_end_us,
            )

            previous_aligned_uk = _convert_daily_series_to_usd(
                previous_aligned_uk_raw,
                previous_chart_rate,
            ) if previous_aligned_uk_raw else []

            previous_aligned_us = _tag_daily_series(
                previous_aligned_us_raw,
                "us",
            ) if previous_aligned_us_raw else []

            previous_aligned_global = _build_global_daily_series(
                previous_aligned_us,
                previous_aligned_uk,
            )


           # -------------------------------------------------
            # Backward-compatible selected-country chart keys
            # Frontend may still read daily_series.previous/current_mtd
            # -------------------------------------------------
            prev_daily_full = previous_global
            prev_daily_aligned_selected = previous_aligned_global
            curr_daily_selected = current_mtd_global


            # -------------------------------------------------
            # GLOBAL: categorized_growth compatibility defaults
            # -------------------------------------------------
            # These variables are normally built in the UK/US branch.
            # Global branch has its own product_name-based flow, so define safe equivalents
            # here to preserve the existing frontend response shape.

            frontend_focus_sku_rows = top_80_skus or []

            new_skus = []
            reviving_skus = []

            top_80_total_row = None
            new_skus_total_row = None
            reviving_skus_total_row = None
            other_total_row = other_products_total_row

            global_net_sales_pie = build_net_sales_pie_slices(
                growth_data,
                min_named=5,
            )
            global_compare_top5_net_sales = global_net_sales_pie.get("slices", [])


            # ✅ Weekly email-only short JSON for GLOBAL
            global_weekly_email_summary_json = build_weekly_email_summary_json(
                country="global",
                prev_label=prev_label,
                curr_label=curr_label,
                currency=currency,
                overall_summary={
                    "summary_text": summary_out.get("summary_text", ""),
                    "metric_bullets": summary_out.get("metric_bullets", []),
                },
                portfolio_recommendation=portfolio_recommendation,
                recommended_actions_mtd={},
                sku_strategy_actions=global_strategy_parsed.get("sku_actions", {}) or {},
                all_action_rows=top_80_skus,
                max_skus=3,
            )

            save_weekly_email_summary_json(
                user_id=user_id,
                country="global",
                weekly_email_summary_json=global_weekly_email_summary_json,
            )

            current_global_sku_items = curr_global_items
            current_uk_sku_items = curr_uk_items
            current_us_sku_items = curr_us_items

            if period_mode == "last_30_days":
                prev_uk_items, _, previous_uk_account_totals = fetch_previous_period_data(
                    user_id, "uk", prev_start, prev_end, include_dashboard_totals=True
                )
                prev_us_items, _, previous_us_account_totals = fetch_previous_period_data(
                    user_id, "us", prev_start, prev_end, include_dashboard_totals=True
                )
                current_uk_sku_items = remove_total_rows(current_mtd_uk_sku_items)
                current_us_sku_items = remove_total_rows(current_mtd_us_sku_items)
                current_uk_ads, _ = fetch_adsdaily_sku_mtd_ads(
                    user_id, "uk", curr_start, curr_end
                )
                current_us_ads, _ = fetch_adsdaily_sku_mtd_ads(
                    user_id, "us", curr_start, curr_end
                )
                previous_uk_ads, _ = fetch_adsdaily_sku_mtd_ads(
                    user_id, "uk", prev_start, prev_end
                )
                previous_us_ads, _ = fetch_adsdaily_sku_mtd_ads(
                    user_id, "us", prev_start, prev_end
                )

                def add_last30_brand_spend(country, items, ads_by_sku):
                    # The daily SKU map already covers the exact rolling range.
                    # A monthly summary may include today's partial spend.
                    brand_by_sku = {
                        str(sku).strip().upper(): float(metrics.get("brand_spend", 0) or 0)
                        for sku, metrics in ads_by_sku.items()
                    }
                    brand_total = fetch_sponsored_brands_spend(
                        user_id=user_id, country=country,
                        start_date=curr_start, end_date=curr_end,
                    )
                    if brand_total is None:
                        brand_total = sum(brand_by_sku.values())

                    for row in items:
                        sku = str(row.get("sku") or "").strip()
                        if not sku:
                            continue
                        brand_spend = brand_by_sku.get(sku.upper(), 0.0)
                        row["brand_spend"] = brand_spend
                        ads_metrics = dict(ads_by_sku.get(sku, {}))
                        ads_metrics["brand_spend"] = brand_spend
                        ads_by_sku[sku] = ads_metrics

                    return brand_total

                current_uk_brand_spend = add_last30_brand_spend(
                    "uk", current_uk_sku_items, current_uk_ads
                )
                current_us_brand_spend = add_last30_brand_spend(
                    "us", current_us_sku_items, current_us_ads
                )

                current_uk_sku_items = _enrich_skuwise_period_rows(
                    current_uk_sku_items, "uk", "GBP", current_uk_ads, user_id, curr_end
                )
                current_us_sku_items = _enrich_skuwise_period_rows(
                    current_us_sku_items, "us", "USD", current_us_ads, user_id, curr_end
                )
                prev_uk_items = _enrich_skuwise_period_rows(
                    prev_uk_items, "uk", "GBP", previous_uk_ads, user_id, prev_end
                )
                prev_us_items = _enrich_skuwise_period_rows(
                    prev_us_items, "us", "USD", previous_us_ads, user_id, prev_end
                )
                current_conversion_rate = current_chart_rate
                current_uk_df = _convert_uk_to_usd(
                    _items_to_df(current_uk_sku_items, "uk"),
                    current_conversion_rate,
                )
                current_us_df = _items_to_df(current_us_sku_items, "us")
                current_global_sku_items = _build_global_skuwise(
                    current_us_df,
                    current_uk_df,
                )

                def finalize_country_last30_totals(totals, items, brand_spend):
                    totals = dict(totals or {})
                    monthly_cm2 = totals.get("total_cm2_profit") if totals.get("monthly_cm2_authoritative") else None
                    if "net_reimbursement" not in totals:
                        totals["net_reimbursement"] = float(totals.get("previous_net_reimbursement", 0) or 0)
                    totals["brand_spend"] = brand_spend
                    totals["advertising_fees"] = sum(
                        float(row.get("ads_spend", 0) or 0) for row in items
                    )
                    totals["advertising_total"] = (
                        totals["advertising_fees"]
                        + totals["brand_spend"]
                        + float(totals.get("dealsvouchar_ads", 0) or 0)
                    )
                    totals["cm2_profit"] = sum(
                        float(row.get("cm2_profit", 0) or 0) for row in items
                    )
                    totals["total_cm2_profit"] = _calculate_total_cm2_profit(
                        totals["cm2_profit"], totals
                    )
                    if monthly_cm2 is not None:
                        totals["total_cm2_profit"] = monthly_cm2
                    net_sales = float(totals.get("net_sales", 0) or 0)
                    totals["total_cm2_margins"] = (
                        totals["total_cm2_profit"] / net_sales * 100
                        if net_sales else 0.0
                    )
                    net_reimbursement = float(
                        totals.get("net_reimbursement", 0) or 0
                    )
                    totals["reimbursement_vs_cm2_margins"] = (
                        net_reimbursement / totals["total_cm2_profit"] * 100
                        if totals["total_cm2_profit"] else 0.0
                    )
                    totals["reimbursement_vs_sales"] = (
                        net_reimbursement / net_sales * 100 if net_sales else 0.0
                    )
                    return totals

                current_uk_last30_totals = finalize_country_last30_totals(
                    current_mtd_uk_totals,
                    current_uk_sku_items,
                    current_uk_brand_spend,
                )
                current_us_last30_totals = finalize_country_last30_totals(
                    current_mtd_us_totals,
                    current_us_sku_items,
                    current_us_brand_spend,
                )
                current_global_last30_totals = _combine_global_last30_totals(
                    current_us_last30_totals,
                    current_uk_last30_totals,
                    current_conversion_rate,
                )
                previous_uk_last30_totals = finalize_country_last30_totals(
                    previous_uk_account_totals, prev_uk_items,
                    sum(float(row.get("brand_spend", 0) or 0) for row in prev_uk_items),
                )
                previous_us_last30_totals = finalize_country_last30_totals(
                    previous_us_account_totals, prev_us_items,
                    sum(float(row.get("brand_spend", 0) or 0) for row in prev_us_items),
                )

                previous_conversion_rate = previous_chart_rate
                previous_global_last30_totals = _combine_global_last30_totals(
                    previous_us_last30_totals, previous_uk_last30_totals,
                    previous_conversion_rate,
                )
                previous_uk_df = _convert_uk_to_usd(
                    _items_to_df(prev_uk_items, "uk"),
                    previous_conversion_rate,
                )
                previous_us_df = _items_to_df(prev_us_items, "us")
                prev_global_items = _build_global_skuwise(
                    previous_us_df,
                    previous_uk_df,
                )

            response_payload = {
                "message": "Live GLOBAL MTD vs previous-month-same-period comparison",
                "country": "global",
                "currency": currency,
                "weekly_email_summary_json": global_weekly_email_summary_json,
                "ai_last_refreshed_at": ai_last_refreshed_at,

            "portfolio_inventory_block": {
                "uk": portfolio_inventory_block_uk if "uk" in available_countries else "",
                "us": portfolio_inventory_block_us if "us" in available_countries else "",
            },

            "portfolio_inventory_alerts": {
                "uk": portfolio_inventory_alerts_uk if "uk" in available_countries else {},
                "us": portfolio_inventory_alerts_us if "us" in available_countries else {},
            },

            "periods": {
                    "previous": {
                        "label": prev_label,
                        "start": prev_start.isoformat(),
                        "end": prev_end.isoformat(),
                    },
                    "current_mtd": {
                        "label": curr_label,
                        "start": curr_start.isoformat(),
                        "end": curr_end.isoformat(),
                    },
                },

                "overall_summary": {
                    "summary_text": summary_out.get("summary_text", ""),
                    "metric_bullets": summary_out.get("metric_bullets", []),
                },

                "portfolio_recommendation": portfolio_recommendation,

                "categorized_growth": {
                # Keep old key name, but return frontend-enriched focus rows
                # so existing frontend cards can access:
                # current_inventory + coverage_ratio_months
                "top_80_skus": frontend_focus_sku_rows,

                "new_skus": new_skus,
                "reviving_skus": reviving_skus,
                "other_skus": other_skus,

                "top_80_total": top_80_total_row,
                "new_skus_total": new_skus_total_row,
                "reviving_skus_total": reviving_skus_total_row,
                "other_total": other_total_row,
            },
                "net_sales_pie": global_net_sales_pie,
                "compare_top5_net_sales": global_compare_top5_net_sales,
                # ✅ ADD THIS BACK FOR GLOBAL CHARTS
                "daily_series": {
                    "current_mtd_global": current_mtd_global,
                    "current_mtd_uk": current_mtd_uk,
                    "current_mtd_us": current_mtd_us,

                    "previous_global": previous_global,
                    "previous_uk": previous_uk,
                    "previous_us": previous_us,

                    # old keys keep frontend compatibility
                    "previous": prev_daily_full,
                    "current_mtd": curr_daily_selected,
                },

                # ✅ ADD THIS BACK FOR GLOBAL CHARTS
                "daily_series_aligned": {
                    "current_mtd_global": current_mtd_global,
                    "current_mtd_uk": current_mtd_uk,
                    "current_mtd_us": current_mtd_us,

                    "previous_global": previous_aligned_global,
                    "previous_uk": previous_aligned_uk,
                    "previous_us": previous_aligned_us,

                    # old keys keep frontend compatibility
                    "previous": prev_daily_aligned_selected,
                    "current_mtd": curr_daily_selected,
                },


                "product_journey": product_journey,

                "other_skus_strategy": {
                    "recommendation": other_skus_recommendation,
                    "journey_summary": other_skus_journey,
                } if other_products_total_row else {},

                "recommended_actions_mtd": {
                    "uk": recommended_actions_uk,
                    "us": recommended_actions_us,
                },

                "skuwise_items": {
                    "current_global": current_global_sku_items,
                    "previous_global": prev_global_items,
                    "current_uk": current_uk_sku_items,
                    "previous_uk": prev_uk_items,
                    "current_us": current_us_sku_items,
                    "previous_us": prev_us_items,
                },

                "aligned_totals": previous_global_payload.get("aligned_totals_global", {}),
                "derived_totals": {
                    "previous_global": previous_global_payload.get("derived_totals_global", {}),
                    "current_global": current_global_payload.get("derived_totals_global", {}),

                    "previous_uk": previous_global_payload.get("derived_totals_uk", {}),
                    "current_uk": current_global_payload.get("derived_totals_uk", {}),

                    "previous_us": previous_global_payload.get("derived_totals_us", {}),
                    "current_us": current_global_payload.get("derived_totals_us", {}),
                },

                # ✅ Debug: confirms global current CM2 source
                "global_current_ads_cm2_totals": curr_global_ads_cm2_totals,

                "conversion": {
                    "current": current_global_payload.get("conversion"),
                    "previous": previous_global_payload.get("conversion"),
                },
            }

            if period_mode == "last_30_days":
                response_payload["conversion"] = {
                    "current": {**(current_global_payload.get("conversion") or {}),
                                "rate": current_chart_rate, "month": month_name[curr_end.month].lower(), "year": curr_end.year},
                    "previous": {**(previous_global_payload.get("conversion") or {}),
                                 "rate": previous_chart_rate, "month": month_name[prev_end.month].lower(), "year": prev_end.year},
                }
                global_skuwise_items = _build_skuwise_period_payload(
                    current_global_sku_items,
                    "global",
                    "USD",
                    user_id=user_id,
                    period_end=curr_end,
                )
                global_total_row = next(
                    (
                        row for row in global_skuwise_items
                        if str(row.get("sku") or "").strip().upper() == "TOTAL"
                    ),
                    None,
                )
                if global_total_row:
                    global_total_row.update(current_global_last30_totals)
                    global_total_row["ads_spend"] = current_global_last30_totals.get(
                        "advertising_fees", 0
                    )
                    global_total_row["total_ads"] = current_global_last30_totals.get(
                        "advertising_total", 0
                    )
                    global_total_row["current_net_reimbursement"] = (
                        current_global_last30_totals.get("net_reimbursement", 0)
                    )
                    global_total_row["tax"] = current_global_last30_totals.get(
                        "net_taxes", 0
                    )
                    global_total_row["credits"] = current_global_last30_totals.get(
                        "net_credits", 0
                    )

                response_payload.update({
                    "skuwise_items_global": _filter_zero_unit_sku_rows(
                        global_skuwise_items
                    ),
                    "previous_skuwise_items_global": _filter_zero_unit_sku_rows(
                        _build_skuwise_period_payload(
                            prev_global_items,
                            "global",
                            "USD",
                            user_id=user_id,
                            period_end=prev_end,
                        )
                    ),
                    "skuwise_items_uk": _build_skuwise_period_payload(
                        current_uk_sku_items,
                        "uk",
                        "GBP",
                        user_id=user_id,
                        period_end=curr_end,
                    ),
                    "previous_skuwise_items_uk": _build_skuwise_period_payload(
                        prev_uk_items,
                        "uk",
                        "GBP",
                        user_id=user_id,
                        period_end=prev_end,
                    ),
                    "skuwise_items_us": _build_skuwise_period_payload(
                        current_us_sku_items,
                        "us",
                        "USD",
                        user_id=user_id,
                        period_end=curr_end,
                    ),
                    "previous_skuwise_items_us": _build_skuwise_period_payload(
                        prev_us_items,
                        "us",
                        "USD",
                        user_id=user_id,
                        period_end=prev_end,
                    ),
                    "last30_totals": current_global_last30_totals,
                    "last30_totals_uk": current_uk_last30_totals,
                    "last30_totals_us": current_us_last30_totals,
                    "previous_last30_totals": previous_global_last30_totals,
                    "previous_last30_totals_uk": previous_uk_last30_totals,
                    "previous_last30_totals_us": previous_us_last30_totals,
                })

                for key, totals in (
                    ("skuwise_items_global", current_global_last30_totals),
                    ("skuwise_items_uk", current_uk_last30_totals),
                    ("skuwise_items_us", current_us_last30_totals),
                    ("previous_skuwise_items_global", previous_global_last30_totals),
                    ("previous_skuwise_items_uk", previous_uk_last30_totals),
                    ("previous_skuwise_items_us", previous_us_last30_totals),
                ):
                    _apply_last30_account_totals(response_payload[key], totals)

                apply_pnl_column_placements_to_payload(
                    response_payload,
                    {
                        "skuwise_items_global": ("last30_totals",),
                        "skuwise_items_uk": ("last30_totals_uk",),
                        "skuwise_items_us": ("last30_totals_us",),
                        "previous_skuwise_items_global": ("previous_last30_totals",),
                        "previous_skuwise_items_uk": ("previous_last30_totals_uk",),
                        "previous_skuwise_items_us": ("previous_last30_totals_us",),
                    },
                    promotions_placement,
                    amazon_fees_placement,
                )
                for key in (
                    "skuwise_items_global", "previous_skuwise_items_global",
                    "skuwise_items_uk", "previous_skuwise_items_uk",
                    "skuwise_items_us", "previous_skuwise_items_us",
                ):
                    add_per_unit_fields(response_payload.get(key))

                _align_last30_card_totals(response_payload)
                convert_uk_last30_response_to_usd(response_payload)
                # Do not expose this month's unrestricted MTD account totals
                # as rolling data via the older derived_totals response keys.
                for region, suffix in (("global", ""), ("uk", "_uk"), ("us", "_us")):
                    response_payload["derived_totals"][f"current_{region}"] = response_payload[f"last30_totals{suffix}"]
                    response_payload["derived_totals"][f"previous_{region}"] = response_payload[f"previous_last30_totals{suffix}"]
                _complete_rolling_chart_payload(response_payload, curr_start, curr_end, prev_start, prev_end)

            try:
                response_payload = round_numeric_values(response_payload, ndigits=2)
            except Exception as e:
                pass

            _attach_unit_economics_comparison(
                response_payload,
                country=country,
                period_mode=period_mode,
                selected_sku=request.args.get("unit_economics_sku"),
                selected_product=request.args.get("unit_economics_product"),
                promotions_placement=promotions_placement,
            )
            return jsonify(response_payload), 200

        # ---------------------------
        # FETCH DATA
        # ---------------------------
        previous_last30_totals = {}
        if period_mode == "last_30_days":
            prev_data_aligned, prev_daily_aligned, previous_last30_totals = fetch_previous_period_data(
                user_id, country, prev_start, prev_end, include_dashboard_totals=True
            )
        else:
            prev_data_aligned, prev_daily_aligned = fetch_previous_period_data(
                user_id, country, prev_start, prev_end
            )

        last30_period_totals = {}
        if period_mode == "last_30_days" and country in {"uk", "us"}:
            curr_data, curr_daily, last30_period_totals = fetch_last_30_days_current_data(
                user_id,
                country,
                curr_start,
                curr_end,
                ranges["meta"]["today"],
                include_dashboard_totals=True,
            )
        else:
            curr_data, curr_daily = fetch_current_mtd_data(
                user_id, country, curr_start, curr_end
            )

        last_30_current_sku_items = (
            [dict(row) for row in curr_data or []]
            if period_mode == "last_30_days"
            else []
        )
        last_30_previous_sku_items = (
            [dict(row) for row in prev_data_aligned or []]
            if period_mode == "last_30_days"
            else []
        )

        # ✅ Current values for AI only, from skuwisemonthly monthly table
        if period_mode == "last_30_days":
            curr_ai_data = curr_data
            curr_ai_totals = aggregate_totals(curr_ai_data)
            curr_ai_totals["total_asp"] = compute_total_asp(curr_ai_data)
            curr_ai_totals["unit_wise_profitability"] = compute_total_unit_profitability(curr_ai_data)
            curr_ai_fee_totals = totals_from_daily_series(curr_daily)
        else:
            curr_ai_data, curr_ai_totals, curr_ai_fee_totals = fetch_current_ai_values_from_skuwisemonthly(
                user_id=user_id,
                country=country,
                curr_end=curr_end,
            )

        # -------------------------------------------------
        # CASE: Current month has no sales yet
        # Example: July table exists, but sales/orders are 0.
        # We still want to show previous SKUs and pass current values as 0.
        # -------------------------------------------------
        current_has_no_sales = not curr_ai_data and not curr_data

        # ✅ Fallback: if monthly table missing, AI uses liveorders values
        if not curr_ai_data:
            curr_ai_data = curr_data

            curr_ai_totals = aggregate_totals(curr_ai_data)
            curr_ai_totals["total_asp"] = compute_total_asp(curr_ai_data)
            curr_ai_totals["unit_wise_profitability"] = compute_total_unit_profitability(curr_ai_data)

            curr_ai_fee_totals = totals_from_daily_series(curr_daily)

        # ✅ If current month has no sales, build current rows from previous SKUs with 0 values
        if current_has_no_sales and prev_data_aligned:
            curr_ai_data = build_zero_current_rows_from_previous(prev_data_aligned)

            curr_ai_totals = {
                "quantity": 0.0,
                "net_sales": 0.0,
                "profit": 0.0,
                "total_asp": 0.0,
                "unit_wise_profitability": 0.0,
                "miscellaneous_spend": 0.0,
                "cm2_profit": 0.0,
            }

            curr_ai_fee_totals = {
                "platform_fee": 0.0,
                "advertising": 0.0,
                "rembursement_fee": 0.0,
                "reimbursement_fee": 0.0,
            }

            curr_daily = []

        curr_ai_data_for_net_sales_pie = list(curr_ai_data or [])


        # ---------------------------
        # ALIGN SKUs (PREVIOUS + CURRENT)
        # ---------------------------
        prev_data_aligned, curr_ai_data = align_prev_curr_by_sku(
            prev_data_aligned,
            curr_ai_data,
        )

        # ---------------------------
        # DATA STILL WARMING UP
        # Only return loading when BOTH previous and current are missing.
        # If previous exists and current has no sales, current rows are already 0.
        # ---------------------------
        if not prev_data_aligned and not curr_ai_data:
            return jsonify({
                "status": "loading",
                "message": "Data is still syncing. Please wait a few seconds."
            }), 202
        
        # -------------------------------------------------
        # ADSDAILY MTD ADS: previous MTD vs current MTD
        # Example:
        #   curr_start/curr_end = 1 Jun to 24 Jun
        #   prev_start/prev_end = 1 May to 24 May
        # Aggregated product-wise by SKU.
        # -------------------------------------------------
        last30_brand_spend_total = None
        last30_brand_spend_by_sku = {}
        try:
            prev_ads_sku_map, prev_ads_totals = fetch_adsdaily_sku_mtd_ads(
                user_id=user_id,
                country=country,
                start_date=prev_start,
                end_date=prev_end,
            )

            curr_ads_sku_map, curr_ads_totals = fetch_adsdaily_sku_mtd_ads(
                user_id=user_id,
                country=country,
                start_date=curr_start,
                end_date=curr_end,
            )

        except Exception as e:

            prev_ads_sku_map = {}
            curr_ads_sku_map = {}

            prev_ads_totals = {
                "ads_spend": 0.0,
                "ads_sales": 0.0,
                "clicks": 0.0,
                "impressions": 0.0,
                "sale_units": 0.0,
                "roas": 0.0,
                "acos": 0.0,
                "source_table": None,
                "start_date": prev_start.isoformat(),
                "end_date": prev_end.isoformat(),
            }

            curr_ads_totals = {
                "ads_spend": 0.0,
                "ads_sales": 0.0,
                "clicks": 0.0,
                "impressions": 0.0,
                "sale_units": 0.0,
                "roas": 0.0,
                "acos": 0.0,
                "source_table": None,
                "start_date": curr_start.isoformat(),
                "end_date": curr_end.isoformat(),
            }

        if period_mode == "last_30_days" and country in {"uk", "us"}:
            # Use date-filtered daily Ads instead of an unrestricted monthly
            # total, which can include today's spend or out-of-window dates.
            last30_brand_spend_by_sku = {
                str(sku).strip().upper(): float(metrics.get("brand_spend", 0) or 0)
                for sku, metrics in curr_ads_sku_map.items()
            }
            last30_brand_spend_total = fetch_sponsored_brands_spend(
                user_id=user_id, country=country,
                start_date=curr_start, end_date=curr_end,
            )
            if last30_brand_spend_total is None:
                last30_brand_spend_total = sum(last30_brand_spend_by_sku.values())

            for row in last_30_current_sku_items:
                sku = str(row.get("sku") or "").strip()
                if not sku:
                    continue
                brand_spend = last30_brand_spend_by_sku.get(sku.upper(), 0.0)
                row["brand_spend"] = brand_spend
                ads_metrics = dict(curr_ads_sku_map.get(sku, {}))
                ads_metrics["brand_spend"] = brand_spend
                curr_ads_sku_map[sku] = ads_metrics

        # ---------------------------
        # FULL PREVIOUS MONTH + DAILY SERIES: UK / US / GLOBAL
        # ---------------------------

        uk_to_usd_rate = fetch_conversion_rate(
            country="us",
            year=prev_start.year,
            month_name=month_name[prev_start.month].lower(),
            user_currency="gbp",
            selected_currency="usd",
        ) or 1.0

        # Previous full month
        previous_uk = []
        previous_us = []
        previous_global = []

        if country == "uk":
            _, previous_uk_raw = fetch_previous_period_data(
                user_id, "uk", prev_full_start, prev_full_end
            )
            previous_uk = _tag_daily_series(previous_uk_raw, "uk")

        elif country == "us":
            _, previous_us_raw = fetch_previous_period_data(
                user_id, "us", prev_full_start, prev_full_end
            )
            previous_us = _tag_daily_series(previous_us_raw, "us")

        # ✅ Full previous month total based on selected country
        if country == "uk":
            prev_full_totals = totals_from_daily_series(previous_uk)
        else:
            prev_full_totals = totals_from_daily_series(previous_us)

        total_previous_net_sales_full_month = float(
            prev_full_totals.get("net_sales", 0) or 0
        )

        # Current MTD
        current_mtd_uk = []
        current_mtd_us = []
        current_mtd_global = []

        if country == "uk":
            if period_mode == "last_30_days":
                current_mtd_uk_raw = curr_daily
            else:
                _, current_mtd_uk_raw = fetch_current_mtd_data(
                    user_id, "uk", curr_start, curr_end
                )
            current_mtd_uk = _tag_daily_series(current_mtd_uk_raw, "uk")

        elif country == "us":
            if period_mode == "last_30_days":
                current_mtd_us_raw = curr_daily
            else:
                _, current_mtd_us_raw = fetch_current_mtd_data(
                    user_id, "us", curr_start, curr_end
                )
            current_mtd_us = _tag_daily_series(current_mtd_us_raw, "us")

        # Previous aligned period
        previous_aligned_uk = []
        previous_aligned_us = []
        previous_aligned_global = []

        if country == "uk":
            _, previous_aligned_uk_raw = fetch_previous_period_data(
                user_id, "uk", prev_start, prev_end
            )
            previous_aligned_uk = _tag_daily_series(previous_aligned_uk_raw, "uk")

        elif country == "us":
            _, previous_aligned_us_raw = fetch_previous_period_data(
                user_id, "us", prev_start, prev_end
            )
            previous_aligned_us = _tag_daily_series(
                previous_aligned_us_raw,
                "us",
            )

        # ✅ Backward-compatible selected-country series
        if country == "uk":
            prev_daily_full = previous_uk
            prev_daily_aligned_selected = previous_aligned_uk
            curr_daily_selected = current_mtd_uk
        else:
            prev_daily_full = previous_us
            prev_daily_aligned_selected = previous_aligned_us
            curr_daily_selected = current_mtd_us
        # ---------------------------
        # PLATFORM FEES + ADS (SUMMARY ONLY)
        # ---------------------------
        # ---------------------------
        # PLATFORM FEES + ADS (SUMMARY ONLY)
        # ---------------------------
        prev_fee_totals = totals_from_daily_series(prev_daily_aligned)

        # ✅ For AI payload only
        curr_fee_totals = curr_ai_fee_totals

        # -------------------------------------------------
        # ✅ Previous ads for OVERALL SUMMARY
        # Match /amazon_api/finances/mtd_transactions
        # previous_period.totals.advertising_fees
        # -------------------------------------------------
        previous_card_payload_for_summary = {}
        previous_card_totals_for_summary = {}

        try:
            from app.routes.amazon_api_routes import get_previous_month_mtd_payload

            # Match /amazon_api/finances/mtd_transactions exactly. That route
            # derives previous MTD from the current UTC day, so using curr_end
            # here can lag by one day for US/PDT late-night refreshes.
            now_for_previous_card = datetime.now(timezone.utc)

            previous_card_payload_for_summary = get_previous_month_mtd_payload(
                user_id=int(user_id),
                country=country,
                now_utc=now_for_previous_card,
                as_of=curr_end.isoformat(),
                start_day=curr_start.day,
                end_day=curr_end.day,
            )

            previous_card_totals_for_summary = (
                previous_card_payload_for_summary.get("totals", {})
                if isinstance(previous_card_payload_for_summary, dict)
                else {}
            ) or {}

            previous_card_ads = previous_card_totals_for_summary.get("advertising_fees")

            if previous_card_ads not in (None, "", "nan", "None", "null"):
                prev_fee_totals["advertising"] = round(float(previous_card_ads), 2)
                prev_fee_totals["advertising_source"] = (
                    "amazon_api.finances_mtd_transactions.previous_period.totals.advertising_fees"
                )

        except Exception as e:
            pass

        # ---------------------------
        # GROWTH
        # ---------------------------
        growth_data = calculate_growth(
            prev_data_aligned,
            curr_ai_data,
            key=key_column,
        )

        # -------------------------------------------------
        # Attach previous/current MTD ads to every SKU row
        # This must happen BEFORE top_80/new/reviving/other split,
        # so frontend + AI both receive ads movement.
        # -------------------------------------------------
        if key_column == "sku":
            growth_data = attach_adsdaily_mtd_ads_to_growth_rows(
                rows=growth_data,
                prev_ads_sku_map=prev_ads_sku_map,
                curr_ads_sku_map=curr_ads_sku_map,
            )
       

        prev_keys = {r.get(key_column) for r in prev_data_aligned if r.get(key_column)}
        curr_keys = {r.get(key_column) for r in curr_ai_data if r.get(key_column)}

  
        # ---------------------------
        # NEW / REVIVING SPLIT
        # ---------------------------

        if country == "global":
            # Keep global behavior safe and table/history-based.
            # Global uses product_name as key_column in the global branch.
            first_seen_map = fetch_first_seen_sku_date(user_id, country)

            six_months_cutoff = curr_start - relativedelta(months=6)

            new_sku_keys = {
                sku
                for sku in curr_keys
                if first_seen_map.get(sku) and first_seen_map[sku] >= six_months_cutoff
            }

            new_sku_keys |= {
                sku for sku in curr_keys if sku not in first_seen_map
            }

            reviving_keys = (curr_keys - prev_keys) - new_sku_keys

        else:
            # For UK / US, use products.open_date from DATABASE_AMAZON_URL.
            new_sku_keys = fetch_new_skus_from_products_open_date(
                country=country,
                sku_keys=curr_keys,
                ref_date=curr_start,
            )

            # Reviving = present in current, absent in previous,
            # but not already classified as new.
            reviving_keys = (curr_keys - prev_keys) - new_sku_keys


        # Internal combined key set only for dedupe from Top 80 / Other.
        new_reviving_keys = new_sku_keys | reviving_keys

        new_skus = [
            r for r in growth_data
            if r.get(key_column) in new_sku_keys
        ]

        reviving_skus = [
            r for r in growth_data
            if r.get(key_column) in reviving_keys
        ]

        # Optional compatibility inside backend only.
        # Do not return this as JSON if frontend wants separated buckets.
        new_reviving = new_skus + reviving_skus

        # ---------------------------
        # TOP 80 / OTHER
        # ---------------------------
        existing = [
            r for r in growth_data
            if r.get(key_column) in prev_keys
            and r.get("Sales Mix (Current)") is not None
            and r.get(key_column) not in new_reviving_keys
        ]

        existing_sorted = sorted(
            existing,
            key=lambda x: x["Sales Mix (Current)"],
            reverse=True,
        )

        total_sales_mix = sum(
            r["Sales Mix (Current)"]
            for r in existing_sorted
            if r["Sales Mix (Current)"] is not None
        )

        cumulative = 0.0
        top_80_skus, other_skus = [], []

        for r in existing_sorted:
            mix = r["Sales Mix (Current)"]
            if mix is None:
                continue
            proportion = cumulative / total_sales_mix if total_sales_mix else 0
            if proportion <= 0.8:
                top_80_skus.append(r)
                cumulative += mix
            else:
                other_skus.append(r)

        # ---------------------------
        # SEGMENT TOTALS
        # ---------------------------
        top_keys = {r.get(key_column) for r in top_80_skus}
        other_keys = {r.get(key_column) for r in other_skus}
        new_keys = {r.get(key_column) for r in new_skus}
        reviving_keys_for_total = {r.get(key_column) for r in reviving_skus}

        prev_top = [r for r in prev_data_aligned if r.get(key_column) in top_keys]
        curr_top = [r for r in curr_ai_data if r.get(key_column) in top_keys]

        prev_other = [r for r in prev_data_aligned if r.get(key_column) in other_keys]
        curr_other = [r for r in curr_ai_data if r.get(key_column) in other_keys]

        prev_new = [r for r in prev_data_aligned if r.get(key_column) in new_keys]
        curr_new = [r for r in curr_ai_data if r.get(key_column) in new_keys]

        prev_reviving = [
            r for r in prev_data_aligned
            if r.get(key_column) in reviving_keys_for_total
        ]

        curr_reviving = [
            r for r in curr_ai_data
            if r.get(key_column) in reviving_keys_for_total
        ]

        top_80_total_row = build_segment_total_row(
            prev_top,
            curr_top,
            key=key_column,
            label="Total"
        )

        other_total_row = (
            build_segment_total_row(
                prev_other,
                curr_other,
                key=key_column,
                label="Total"
            )
            if other_skus else None
        )

        new_skus_total_row = (
            build_segment_total_row(
                prev_new,
                curr_new,
                key=key_column,
                label="Total"
            )
            if new_skus else None
        )

        reviving_skus_total_row = (
            build_segment_total_row(
                prev_reviving,
                curr_reviving,
                key=key_column,
                label="Total"
            )
            if reviving_skus else None
        )

        # =========================================================
        # ✅ Build Remaining SKUs (NOT in top_80_skus)
        # =========================================================

        remaining_growth_row = None  # safety

        top_keys = {r.get("sku") for r in top_80_skus}

        remaining_prev = [
            r for r in prev_data_aligned
            if r.get("sku") not in top_keys
        ]

        remaining_curr = [
            r for r in curr_ai_data
            if r.get("sku") not in top_keys
        ]

        if remaining_curr:
            agg_prev = aggregate_totals(remaining_prev)
            agg_curr = aggregate_totals(remaining_curr)

            remaining_growth_row = calculate_growth(
                prev_data=[{
                    "sku": "REMAINING",
                    "product_name": "Other SKUs",
                    **agg_prev
                }],
                curr_data=[{
                    "sku": "REMAINING",
                    "product_name": "Other SKUs",
                    **agg_curr
                }],
                key="sku"
            )[0]

        # ---------------------------
        # CM1 PROFIT PIE (SAFE, NON-BREAKING)
        # ---------------------------
        pie_rows = [
            {
                "product_name": r.get("product_name"),
                "profit_curr": r.get("profit_curr", 0),
                "profit_prev": r.get("profit_prev", 0),
            }
            for r in (top_80_skus + other_skus)
        ]

        cm1_profit_pie = build_cm1_profit_pie_slices(
            pie_rows,
            min_named=5,
            pareto_threshold=0.8,
        )

        previous_rows_for_net_sales_pie = (
            previous_card_payload_for_summary.get("sku_metrics", [])
            if isinstance(previous_card_payload_for_summary, dict)
            else []
        )

        if previous_rows_for_net_sales_pie:
            net_sales_pie = build_net_sales_pie_slices_from_period_rows(
                current_rows=curr_ai_data_for_net_sales_pie or curr_ai_data,
                previous_rows=previous_rows_for_net_sales_pie,
                min_named=5,
                previous_total=previous_card_totals_for_summary.get("net_sales"),
            )
        else:
            net_sales_pie = build_net_sales_pie_slices(
                growth_data,
                min_named=5,
            )
        compare_top5_net_sales = net_sales_pie.get("slices", [])


        # ---------------------------
        # PORTFOLIO INVENTORY ALERTS (HISTORIC-PARITY)
        # ---------------------------
        try:
            inv_df = fetch_inventory_aged_by_user(user_id, country)

            portfolio_inventory_alerts = build_portfolio_inventory_alerts(
                inv_df,
                user_id=user_id,
                country=country,
            )
        except Exception as e:
            portfolio_inventory_alerts = {}

        # ---------------------------
        # SKU INVENTORY ALERTS (ONLY IF YOU STILL NEED THEM ELSEWHERE)
        # ---------------------------
        inventory_signals = {}



        # ---------------------------
        # LABELS
        # ---------------------------
        prev_label = _format_live_period_label(prev_start, prev_end)
        curr_label = _format_live_period_label(curr_start, curr_end)
        prev_label_full = (
            f"{month_abbr[prev_full_start.month].capitalize()}'"
            f"{str(prev_full_start.year)[-2:]} 1–{prev_full_end.day}"
        )

        # ---------------------------
        # AI SUMMARY (ONCE)
        # Use the SAME previous-period totals source as the dashboard/KPI cards,
        # so Business Summary previous values match cards.
        # ---------------------------
        prev_totals = totals_from_daily_series(prev_daily_aligned)

        prev_totals["total_asp"] = (
            prev_totals["net_sales"] / prev_totals["quantity"]
            if prev_totals.get("quantity") else 0.0
        )

        prev_totals["unit_wise_profitability"] = (
            prev_totals["profit"] / prev_totals["quantity"]
            if prev_totals.get("quantity") else 0.0
        )

        # ✅ Current AI totals come from skuwisemonthly TOTAL row / monthly table
        curr_totals = curr_ai_totals

        # MTD cards use finance totals, not the gross daily-series totals.
        if period_mode != "last_30_days" and previous_card_totals_for_summary:
            prev_totals = _live_summary_finance_totals(prev_totals, previous_card_totals_for_summary)
            try:
                previous_fee = float(previous_card_totals_for_summary["platform_fee"])
                if math.isfinite(previous_fee):
                    prev_fee_totals["platform_fee"] = previous_fee
            except (KeyError, TypeError, ValueError, OverflowError):
                pass

        # -------------------------------------------------
        # ✅ CM2 for Business Summary
        # Previous CM2 must match the card.
        # Card source:
        # /amazon_api/finances/mtd_transactions
        # -> previous_period.totals.cm2_profit
        # -------------------------------------------------
        try:
            previous_card_totals = previous_card_totals_for_summary or {}

            previous_card_cm2_profit = previous_card_totals.get("cm2_profit")

            if previous_card_cm2_profit not in (None, "", "nan", "None", "null"):
                prev_totals["cm2_profit"] = round(float(previous_card_cm2_profit), 2)
                prev_totals["cm2_profit_source"] = (
                    "amazon_api.finances_mtd_transactions.previous_period.totals.cm2_profit"
                )

        except Exception as e:

            # Fallback: old logic only if finance API helper fails.
            prev_ads_for_cm2 = float(prev_fee_totals.get("advertising", 0.0) or 0.0)
            prev_platform_for_cm2 = float(prev_fee_totals.get("platform_fee", 0.0) or 0.0)

            prev_totals["cm2_profit"] = round(
                float(prev_totals.get("profit", 0.0) or 0.0)
                - prev_ads_for_cm2
                - prev_platform_for_cm2,
                2,
            )
            prev_totals["cm2_profit_source"] = "fallback_live_bi_profit_minus_ads_platform"

        # ✅ Keep previous/current advertising in totals too,
        # so AI cache hash can refresh when ads changes.
        prev_totals["advertising"] = round(
            float(prev_fee_totals.get("advertising", 0.0) or 0.0),
            2,
        )

        curr_totals["advertising"] = round(
            float(curr_fee_totals.get("advertising", 0.0) or 0.0),
            2,
        )

        curr_totals["cm2_profit"] = round(
            float(curr_totals.get("cm2_profit", 0.0) or 0.0),
            2,
        )

        # ✅ Current CM2 comes from current skuwisemonthly TOTAL row.
        # Fallback only if current monthly table did not return cm2_profit.
        if not curr_totals.get("cm2_profit"):
            curr_ads_for_cm2 = float(curr_fee_totals.get("advertising", 0.0) or 0.0)
            curr_platform_for_cm2 = float(curr_fee_totals.get("platform_fee", 0.0) or 0.0)

            curr_totals["cm2_profit"] = round(
                float(curr_totals.get("profit", 0.0) or 0.0)
                - curr_ads_for_cm2
                - curr_platform_for_cm2,
                2,
            )
            curr_totals["cm2_profit_source"] = "fallback_current_profit_minus_ads_platform"
        else:
            curr_totals["cm2_profit_source"] = "current_skuwisemonthly_total_row"




        curr_totals["total_asp"] = curr_totals.get("total_asp") or (
            curr_totals["net_sales"] / curr_totals["quantity"]
            if curr_totals.get("quantity") else 0.0
        )

        curr_totals["unit_wise_profitability"] = curr_totals.get("unit_wise_profitability") or (
            curr_totals["profit"] / curr_totals["quantity"]
            if curr_totals.get("quantity") else 0.0
        )

        sku_context = build_sku_context(growth_data, max_items=5)
        estimated_storage_cost_next_month = fetch_estimated_storage_cost_next_month(user_id, country)

        # -------------------------------------------------
        # ✅ NEW: Target context for AI summary
        # -------------------------------------------------
        target_context = fetch_live_target_context(
            user_id=user_id,
            country=country,
            curr_end=curr_end,
            current_net_sales=curr_totals.get("net_sales", 0.0),
        )



        # ✅ Add target + CM2 values into curr_totals BEFORE objective_hash
        curr_totals["cm2_profit"] = curr_totals.get("cm2_profit", 0.0)

        curr_totals["target_sales"] = target_context.get("target_sales", 0.0)
        curr_totals["target_achievement_pct"] = target_context.get("target_achievement_pct", 0.0)
        curr_totals["target_remaining"] = target_context.get("target_remaining", 0.0)
        curr_totals["target_trend_pct"] = target_context.get("target_trend_pct", 0.0)

        # -------------------------------------------------
        # ✅ NEW: Portfolio coverage context for AI summary
        # -------------------------------------------------
        try:
            _, frontend_inventory_totals = fetch_current_inventory_snapshot(
                user_id=user_id,
                country=country,
                year=ranges["meta"]["current_year"],
                month=ranges["meta"]["current_month"],
            )
        except Exception as e:
            frontend_inventory_totals = {
                "available_total": 0.0,
                "avg_coverage_ratio_months": 0.0,
                "source_table": None,
            }

        inventory_policy_context = fetch_inventory_policy_context(
            user_id=user_id,
            country=country,
        )

        avg_coverage_ratio_months = float(
            frontend_inventory_totals.get("avg_coverage_ratio_months", 0.0) or 0.0
        )

        # ✅ Fallback: if inventory snapshot gives 0, calculate avg coverage directly
        if avg_coverage_ratio_months <= 0:
            try:
                coverage_df = compute_inventory_coverage_ratio(user_id, country)

                if coverage_df is not None and not coverage_df.empty:
                    coverage_col = "inventory_coverage_ratio"

                    if coverage_col in coverage_df.columns:
                        coverage_series = pd.to_numeric(
                            coverage_df[coverage_col],
                            errors="coerce",
                        ).dropna()

                        coverage_series = coverage_series[coverage_series > 0]

                        avg_coverage_ratio_months = (
                            float(coverage_series.mean())
                            if not coverage_series.empty
                            else 0.0
                        )

            except Exception as e:
                pass

        required_coverage_months = float(
            inventory_policy_context.get("required_coverage_months", 0.0) or 0.0
        )

        coverage_gap_months = round(
            avg_coverage_ratio_months - required_coverage_months,
            2,
        )

        # ✅ Tolerance avoids calling very small gaps low/overstock
        coverage_tolerance_months = 0.25

        if avg_coverage_ratio_months <= 0 or required_coverage_months <= 0:
            inventory_coverage_status = "insufficient_data"
        elif avg_coverage_ratio_months < required_coverage_months - coverage_tolerance_months:
            inventory_coverage_status = "low_stock"
        elif avg_coverage_ratio_months > required_coverage_months + coverage_tolerance_months:
            inventory_coverage_status = "overstock"
        else:
            inventory_coverage_status = "correct_stock"


        portfolio_coverage_context = {
            "available_total": round(float(frontend_inventory_totals.get("available_total", 0.0) or 0.0), 2),
            "avg_coverage_ratio_months": round(avg_coverage_ratio_months, 2),
            "ship_time_weeks": inventory_policy_context.get("ship_time_weeks", 0.0),
            "air_time_weeks": inventory_policy_context.get("air_time_weeks", 0.0),
            "stock_unit_weeks": inventory_policy_context.get("stock_unit_weeks", 0.0),
            "sea_threshold_weeks": inventory_policy_context.get("sea_threshold_weeks", 0.0),
            "air_threshold_weeks": inventory_policy_context.get("air_threshold_weeks", 0.0),
            "required_coverage_months": round(required_coverage_months, 2),
            "coverage_gap_months": coverage_gap_months,
            "inventory_coverage_status": inventory_coverage_status,
            "source_table": frontend_inventory_totals.get("source_table"),
        }



        # ✅ NEW: include coverage values in curr_totals so AI cache refreshes when coverage changes
        curr_totals["avg_coverage_ratio_months"] = portfolio_coverage_context.get("avg_coverage_ratio_months", 0.0)
        curr_totals["required_coverage_months"] = portfolio_coverage_context.get("required_coverage_months", 0.0)
        curr_totals["coverage_gap_months"] = portfolio_coverage_context.get("coverage_gap_months", 0.0)
        curr_totals["inventory_coverage_status"] = portfolio_coverage_context.get("inventory_coverage_status", "insufficient_data")
        curr_totals["cm2_profit"] = curr_totals.get("cm2_profit", 0.0)
        # ✅ NEW: include target values in cache hash
        curr_totals["target_sales"] = target_context.get("target_sales", 0.0)
        curr_totals["target_achievement_pct"] = target_context.get("target_achievement_pct", 0.0)
        curr_totals["target_remaining"] = target_context.get("target_remaining", 0.0)
        curr_totals["target_trend_pct"] = target_context.get("target_trend_pct", 0.0)

        currency_map = {
            "uk": {"symbol": "£", "code": "GBP"},
            "us": {"symbol": "$", "code": "USD"},
            "global": {"symbol": "$", "code": "USD"},
        }
        currency = currency_map.get(country, {"symbol": "$", "code": "USD"})

        # ---------------------------
        # SKU → PRODUCT NAME MAP (FOR INVENTORY CLUBBING)
        # ---------------------------
        try:
            sku_map_df = fetch_sku_product_mapping(user_id)
            sku_to_product = (
                dict(zip(sku_map_df["sku"], sku_map_df["product_name"]))
                if not sku_map_df.empty
                else {}
            )
        except Exception as e:
            sku_to_product = {}


        # ====================================================
        # ✅ ALL SKUs FOR PRODUCT JOURNEY + RECOMMENDATIONS
        # Includes top_80 + other + new + reviving.
        # This does NOT change categorized_growth display buckets.
        # ====================================================
        all_skus_for_actions = []
        _seen_action_skus = set()

        for row in (
            (top_80_skus or [])
            + (other_skus or [])
            + (new_skus or [])
            + (reviving_skus or [])
        ):
            sku = str(row.get("sku") or "").strip()
            if not sku or sku in _seen_action_skus:
                continue

            all_skus_for_actions.append(row)
            _seen_action_skus.add(sku)


        # ---------------------------
        # BUILD PAYLOAD (NO AI HERE)
        # ---------------------------
        payload_ai = build_ai_summary(
        prev_totals,
        curr_totals,

        # ✅ CHANGED: pass all SKU rows, not only top_80_skus
        all_skus_for_actions,

        prev_label,
        curr_label,
        sku_context=sku_context,
        inventory_signals=inventory_signals,
        portfolio_inventory_alerts=portfolio_inventory_alerts, 
        prev_fee_totals=prev_fee_totals,
        curr_fee_totals=curr_fee_totals,
        estimated_storage_cost_next_month=estimated_storage_cost_next_month,
        currency=currency,
        user_objective=user_objective,
        movement_context=movement_context,
        sku_to_product=sku_to_product, 
        user_id=user_id,
        country=country,
        current_year=ranges["meta"]["current_year"],
        current_month=ranges["meta"]["current_month"],

        # ✅ NEW
        portfolio_coverage_context=portfolio_coverage_context,
        target_context=target_context,
        )

        if period_mode != "last_30_days":
            payload_ai = _live_fallback_payload(payload_ai, prev_totals, curr_totals)

        payload_ai["ads_mtd"] = {
        "previous": {
            "ads_spend": round(prev_ads_totals.get("ads_spend", 0.0), 2),
            "ads_sales": round(prev_ads_totals.get("ads_sales", 0.0), 2),
            "clicks": round(prev_ads_totals.get("clicks", 0.0), 2),
            "impressions": round(prev_ads_totals.get("impressions", 0.0), 2),
            "sale_units": round(prev_ads_totals.get("sale_units", 0.0), 2),
            "roas": round(prev_ads_totals.get("roas", 0.0), 2),
            "acos": round(prev_ads_totals.get("acos", 0.0), 2),
            "ctr": round(prev_ads_totals.get("ctr", 0.0), 2),
            "cpc": round(prev_ads_totals.get("cpc", 0.0), 2),
            "conversion_rate": round(prev_ads_totals.get("conversion_rate", 0.0), 2),
            "source_table": prev_ads_totals.get("source_table"),
            "start_date": prev_ads_totals.get("start_date"),
            "end_date": prev_ads_totals.get("end_date"),
        },
        "current": {
            "ads_spend": round(curr_ads_totals.get("ads_spend", 0.0), 2),
            "ads_sales": round(curr_ads_totals.get("ads_sales", 0.0), 2),
            "clicks": round(curr_ads_totals.get("clicks", 0.0), 2),
            "impressions": round(curr_ads_totals.get("impressions", 0.0), 2),
            "sale_units": round(curr_ads_totals.get("sale_units", 0.0), 2),
            "roas": round(curr_ads_totals.get("roas", 0.0), 2),
            "acos": round(curr_ads_totals.get("acos", 0.0), 2),
            "ctr": round(curr_ads_totals.get("ctr", 0.0), 2),
            "cpc": round(curr_ads_totals.get("cpc", 0.0), 2),
            "conversion_rate": round(curr_ads_totals.get("conversion_rate", 0.0), 2),
            "source_table": curr_ads_totals.get("source_table"),
            "start_date": curr_ads_totals.get("start_date"),
            "end_date": curr_ads_totals.get("end_date"),
        },
    }

        # ====================================================
        # ✅ ACTION SKU CONTEXT
        # Source of truth from build_ai_summary()
        # - focus_skus_for_cards = only 5 focus SKUs
        # - all_action_skus = every SKU that should get journey + 3 recommendations
        # - all_action_rows = full rows for those SKUs
        # - remaining_growth_row = one aggregated Remaining SKUs row
        # ====================================================
        sku_tables_from_payload = payload_ai.get("sku_tables", {}) or {}
        product_action_context = payload_ai.get("product_action_context", {}) or {}

        focus_skus_for_cards = sku_tables_from_payload.get("focus_skus") or [
            str(r.get("sku")).strip()
            for r in (top_80_skus or [])
            if r.get("sku")
        ][:5]

        # -------------------------------------------------
        # ✅ Frontend-only card rows
        # These rows include:
        # current_inventory + coverage_ratio_months
        # They are used only for frontend cards.
        # -------------------------------------------------
        frontend_focus_sku_rows = sku_tables_from_payload.get("focus_sku_rows") or []
        frontend_all_action_rows = sku_tables_from_payload.get("all_sku_action_rows") or []
        frontend_remaining_skus_aggregate = sku_tables_from_payload.get("remaining_skus_aggregate")

        # -------------------------------------------------
        # ✅ AI/action rows
        # Keep these from product_action_context so inventory is NOT passed to AI.
        # These rows are used later for sku_live_context, ads context, time series, Prompt-2, etc.
        # -------------------------------------------------
        all_action_skus = product_action_context.get("action_skus") or [
            str(r.get("sku")).strip()
            for r in (all_skus_for_actions or [])
            if r.get("sku")
        ]

        all_action_rows = product_action_context.get("action_rows") or [
            r for r in (all_skus_for_actions or [])
            if r.get("sku")
        ]

        # Prefer frontend-enriched Remaining SKUs for response/cards.
        # This should not be sent to AI.
        remaining_growth_row = (
            frontend_remaining_skus_aggregate
            or remaining_growth_row
        )

        # ====================================================
        # AI CACHE CHECK
        # ====================================================



        objective_hash = generate_live_ai_cache_hash(
            user_objective=user_objective,
            prev_totals=prev_totals,
            curr_totals=curr_totals,
        )

        # default safe values
        analysis = {}
        summary_out = {"summary_text": "", "metric_bullets": []}
        strategy_parsed = {}
        cached_ai = None
        ai_cache_record = None
        ai_last_refreshed_at = None

        

        try:
           

            if not manual_ai_refresh:
                cached_ai = get_cached_live_ai(
                    user_id=user_id,
                    country=country,
                    start_date=curr_start,
                    end_date=ai_refresh_slot,
                    objective_hash=objective_hash,
                )

              

                if live_ai_client is not None and not data_only_refresh and _live_ai_cache_is_empty(cached_ai):
                    cached_ai = None
                if cached_ai:
                    ai_last_refreshed_at = format_ai_last_refreshed_at(
                        cached_ai.get("created_at"),
                        country,
                    )
            else:


                if cached_ai:
                    ai_last_refreshed_at = format_ai_last_refreshed_at(
                        cached_ai.get("created_at"),
                        country,
                    )

            if cached_ai:
                analysis = cached_ai.get("analysis", {}) or {}
                summary_out = cached_ai.get("summary", {}) or {
                    "summary_text": "",
                    "metric_bullets": [],
                }
                strategy_parsed = cached_ai.get("strategy", {}) or {}

            elif data_only_refresh:
                # Top-right dashboard refresh:
                # refresh data only, do not regenerate AI summary/recommendations.
                analysis = {}
                summary_out = {
                    "summary_text": "",
                    "metric_bullets": [],
                }
                strategy_parsed = {}

            else:
                
               
                # ---------------------------
                # PROMPT-1 (ANALYSIS)
                # ---------------------------
                analysis = run_live_prompt_1_analysis(payload_ai, chatbot_client=live_ai_client)

                # ---------------------------
                # PROMPT-1.5 (EXECUTIVE SUMMARY)
                # ---------------------------
                if period_mode == "last_30_days":
                    cm2_previous_value = float(prev_totals.get("cm2_profit", 0.0) or 0.0)
                    cm2_current_value = float(curr_totals.get("cm2_profit", 0.0) or 0.0)

                    cm2_pct_change_value = (
                        round(((cm2_current_value - cm2_previous_value) / abs(cm2_previous_value)) * 100, 2)
                        if cm2_previous_value
                        else 0.0
                    )

                    cm2_absolute_change = cm2_current_value - cm2_previous_value

                    summary_numeric_context = {
                        "periods": payload_ai["periods"],
                        "pct_changes": payload_ai["pct_changes"],
                        "selling_costs": payload_ai["selling_costs"],
                        "roas": payload_ai["roas"],
                        "movement_context": payload_ai["movement_context"],
                        "currency": payload_ai["currency"],
                        "miscellaneous_spend": payload_ai["periods"]["current"].get("miscellaneous_spend", 0.0),
                        "portfolio_coverage_context": payload_ai.get("portfolio_coverage_context", {}),
                        "target_context": payload_ai.get("target_context", {}),

                        # ✅ CM2 source of truth for AI summary
                        "cm2_profit": {
                            "previous": round(cm2_previous_value, 2),
                            "current": round(cm2_current_value, 2),
                            "absolute_change": round(cm2_absolute_change, 2),
                            "pct_change": cm2_pct_change_value,

                            "current_value_label": f'{payload_ai["currency"]["symbol"]}{cm2_current_value:,.2f}',
                            "previous_value_label": f'{payload_ai["currency"]["symbol"]}{cm2_previous_value:,.2f}',
                            "absolute_change_label": f'{payload_ai["currency"]["symbol"]}{cm2_absolute_change:,.2f}',

                            "source_of_truth": (
                                "Use current_value_label as current CM2 Profit. "
                                "Use previous_value_label as previous CM2 Profit. "
                                "Do not use absolute_change_label as current CM2 Profit."
                            ),
                        },
                    }



                    summary_out = run_live_prompt_1_5_summary(
                        chatbot_client=live_ai_client,
                        analysis_output=analysis,
                        numeric_context=summary_numeric_context,
                        user_objective=user_objective,
                    )



        except Exception as e:


            # fallback values (graphs still work)
            analysis = {}
            summary_out = {"summary_text": "", "metric_bullets": []}
            strategy_parsed = {}

     
        # ===========================
        # EXTRACT EXECUTIVE SUMMARY  ✅ (THIS IS STEP 3)
        # ===========================
        if period_mode != "last_30_days":
            summary_out = _live_dashboard_metric_summary(payload_ai, prev_totals, curr_totals, prev_fee_totals, curr_fee_totals)
        else:
            summary_out = _live_free_summary_if_needed(summary_out, live_ai_client, _live_fallback_payload(payload_ai, prev_totals, curr_totals))
        overall_summary_text = summary_out.get("summary_text", "")
        overall_summary_bullets = summary_out.get("metric_bullets", [])

        # ---------------------------
        # STRATEGY ENGINE (MONTH-END PROMPT 2)
        # ---------------------------
        sku_live_context = []

        for row in all_action_rows:
            sku = row.get("sku")
            if not sku:
                continue

            mtd_ads_change = row.get("mtd_ads_change") or {}

            sku_live_context.append({
                "sku": sku,

                "quantity": {
                    "previous": row.get("quantity_prev"),
                    "current": row.get("quantity_curr"),
                },

                "asp": {
                    "previous": row.get("asp_prev"),
                    "current": row.get("asp_curr"),
                },

                "net_sales": {
                    "previous": row.get("net_sales_prev"),
                    "current": row.get("net_sales_curr"),
                },

                "cm1_profit": {
                    "previous": row.get("profit_prev"),
                    "current": row.get("profit_curr"),
                },

                "cm2_profit": {
                    "previous": row.get("cm2_profit_prev", 0),
                    "current": row.get("cm2_profit_curr", 0),
                    "growth_pct": row.get("cm2_profit_growth_pct", 0),
                },

                "cm2_profit_per_unit": {
                    "previous": row.get("cm2_profit_per_unit_prev", 0),
                    "current": row.get("cm2_profit_per_unit_curr", 0),
                },

                "profit_per_unit": {
                    "previous": row.get("unit_wise_profitability_prev"),
                    "current": row.get("unit_wise_profitability_curr"),
                },

                # NEW: ads factor for Excel recommendation
                "ads": {
                    "spend_previous": row.get("ads_spend_prev", 0),
                    "spend_current": row.get("ads_spend_curr", 0),
                    "spend_growth_pct": row.get("ads_spend_growth_pct", 0),

                    "sales_previous": row.get("ads_sales_prev", 0),
                    "sales_current": row.get("ads_sales_curr", 0),
                    "sales_growth_pct": row.get("ads_sales_growth_pct", 0),

                    "roas_previous": row.get("roas_prev", 0),
                    "roas_current": row.get("roas_curr", 0),

                    "acos_previous": row.get("ads_acos_prev", 0),
                    "acos_current": row.get("ads_acos_curr", 0),

                    "clicks_growth_pct": mtd_ads_change.get("clicks_pct", 0),
                    "conversion_rate_change": mtd_ads_change.get("conversion_rate_change", 0),
                },

                "movement_intensity": {
                    "units": (row.get("Unit Growth (%)") or {}).get("value"),
                    "asp": (row.get("ASP Growth (%)") or {}).get("value"),
                    "net_sales": (row.get("Net Sales Growth (%)") or {}).get("value"),
                    "cm1_profit": (row.get("CM1 Profit Impact (%)") or {}).get("value"),
                    "profit_per_unit": (row.get("Profit Per Unit (%)") or {}).get("value"),
                },
            })
            


        # -------------------------------------------------
        # EXCEL-BASED LIVE SKU RECOMMENDATIONS
        # -------------------------------------------------

        excel_live_recommendations = {}

        growth_intent = user_objective.get("growth_intent", "balanced")
        profit_priority = user_objective.get("profit_priority", "protect_growth")

        for row in sku_live_context:

            sku = row.get("sku")
            if not sku:
                continue

            rec = get_excel_recommendation_from_live_context(
                sku_live_row=row,
                growth_intent=growth_intent,
                profit_priority=profit_priority
            )

            excel_live_recommendations[sku] = rec

        # -------------------------------------------------
        # 🔥 SKU-LEVEL INVENTORY FLAGS
        # Alerts/recommendations are still generated ONLY inside
        # generate_sku_inventory_flags().
        #
        # Route only passes the correct coverage source because
        # frontend_all_action_rows already has current_inventory
        # and coverage_ratio_months.
        # -------------------------------------------------

        coverage_override_by_sku = {}

        for row in (frontend_all_action_rows or all_action_rows or []):
            sku = str(row.get("sku") or "").strip().upper()
            if not sku:
                continue

            cov = row.get("coverage_ratio_months")

            if cov is None:
                cov = row.get("inventory_coverage_ratio")

            if cov is not None:
                coverage_override_by_sku[sku] = cov

        try:
            sku_inventory_flags = generate_sku_inventory_flags(
                user_id=user_id,
                country=country,
                focus_skus=all_action_skus,
                coverage_override_by_sku=coverage_override_by_sku,
            )


        except Exception as e:
            sku_inventory_flags = {}

            


        # ==========================================
        # 🔥 ADD THIS BLOCK RIGHT HERE
        # ==========================================

        sku_ads_context = []

        for r in all_action_rows:
            sku = r.get("sku")
            if not sku:
                continue

            sku_ads_context.append({
            "sku": sku,
            "product_name": r.get("product_name"),

            # Nested MTD ads, easiest for AI to understand
            "previous_mtd_ads": r.get("mtd_ads_prev", {}),
            "current_mtd_ads": r.get("mtd_ads_curr", {}),
            "mtd_ads_change": r.get("mtd_ads_change", {}),

            # Flat values for compatibility
            "ads_spend_prev": r.get("ads_spend_prev", 0),
            "ads_spend_curr": r.get("ads_spend_curr", 0),

            "ads_sales_prev": r.get("ads_sales_prev", 0),
            "ads_sales_curr": r.get("ads_sales_curr", 0),

            "roas_prev": r.get("roas_prev", 0),
            "roas_curr": r.get("roas_curr", 0),

            # spend / ad sales
            "ads_acos_prev": r.get("ads_acos_prev", 0),
            "ads_acos_curr": r.get("ads_acos_curr", 0),

            # spend / total net sales
            "tacos_prev": r.get("tacos_prev", 0),
            "tacos_curr": r.get("tacos_curr", 0),
            "acos_prev": r.get("acos_prev", 0),
            "acos_curr": r.get("acos_curr", 0),

            "ads_spend_growth_pct": r.get("ads_spend_growth_pct", 0),
            "ads_sales_growth_pct": r.get("ads_sales_growth_pct", 0),

            # Business context
            "net_sales_prev": r.get("net_sales_prev", 0),
            "net_sales_curr": r.get("net_sales_curr", 0),
            "quantity_prev": r.get("quantity_prev", 0),
            "quantity_curr": r.get("quantity_curr", 0),

            # Existing CM2 fields
            "cm2_profit_prev": r.get("cm2_profit_prev", 0),
            "cm2_profit_curr": r.get("cm2_profit_curr", 0),
            "cm2_profit_per_unit_prev": r.get("cm2_profit_per_unit_prev", 0),
            "cm2_profit_per_unit_curr": r.get("cm2_profit_per_unit_curr", 0),
            "cm2_margin_prev": r.get("cm2_margin_prev", 0),
            "cm2_margin_curr": r.get("cm2_margin_curr", 0),
            "cm2_profit_growth_pct": r.get("cm2_profit_growth_pct", 0),
        })

        ads_monthly_from_payload = payload_ai.get("ads_monthly", {}) or {}

        ads_monthly = {
            "previous": ads_monthly_from_payload.get("previous", {}),
            "current": ads_monthly_from_payload.get("current", {}),

            # Backward-compatible current aliases
            "total_ads_spend": (
                ads_monthly_from_payload.get("current", {}).get("ads_spend_total", 0)
                if isinstance(ads_monthly_from_payload.get("current"), dict)
                else ads_monthly_from_payload.get("ads_spend_total", 0)
            ),
            "total_cm2_profit": (
                ads_monthly_from_payload.get("current", {}).get("cm2_profit_total", 0)
                if isinstance(ads_monthly_from_payload.get("current"), dict)
                else ads_monthly_from_payload.get("cm2_profit_total", 0)
            ),

            # New previous totals
            "total_ads_spend_prev": (
                ads_monthly_from_payload.get("previous", {}).get("ads_spend_total", 0)
                if isinstance(ads_monthly_from_payload.get("previous"), dict)
                else 0
            ),
            "total_cm2_profit_prev": (
                ads_monthly_from_payload.get("previous", {}).get("cm2_profit_total", 0)
                if isinstance(ads_monthly_from_payload.get("previous"), dict)
                else 0
            ),
        }

        # -------------------------------------------------
        # 🔥 BUILD SKU TIME SERIES (24-month history)
        # -------------------------------------------------
        sku_time_series = {}

        for r in all_action_rows:
            sku = r.get("sku")
            if not sku:
                continue

            try:
                sku_time_series[sku] = build_rolling_sku_series(
                    user_id=user_id,
                    country=country,
                    sku=sku,
                    anchor_year=anchor_year,
                    anchor_month=anchor_month,
                )
            except Exception as e:
                pass


        # -------------------------------------------------
        # 🔥 BUILD REMAINING SKU TIME SERIES (Other SKUs)
        # -------------------------------------------------
        remaining_series = []

        try:
            remaining_series = build_remaining_skus_time_series(
                user_id=user_id,
                country=country,
                focus_skus=focus_skus_for_cards,
                anchor_year=anchor_year,
                anchor_month=anchor_month,
                months=24,
            )
        except Exception as e:
            pass


        # ---------------------------------------
        # STRATEGY ENGINE (SAFE WRAPPED)
        # ---------------------------------------

        if not cached_ai and not data_only_refresh:

            strategy_raw = None
            strategy_parsed = {}

            try:
                strategy_debug_payload = {
                    "analysis_insights": analysis,
                    "objective_v2": user_objective,

                    # ✅ Generate journey + recommendations for every action SKU
                    "focus_skus": all_action_skus,

                    "sku_time_series": sku_time_series,
                    "inventory_alerts": payload_ai.get("inventory_signals", {}),
                    "sku_inventory_flags": sku_inventory_flags,
                    "country": country,
                    "sku_ads_context": sku_ads_context,
                    "sku_live_context": sku_live_context,
                    "ads_monthly": ads_monthly,

                    # ✅ One aggregated Remaining SKUs card
                    "remaining_skus_context": {
                        "aggregated_metrics": product_action_context.get("remaining_skus") or {},
                        "time_series": remaining_series,
                        "included_products": (
                            (product_action_context.get("remaining_skus") or {}).get("included_products", [])
                            if isinstance(product_action_context.get("remaining_skus"), dict)
                            else []
                        ),
                        "instruction": (
                            "Generate journey and recommendations for the aggregated Remaining SKUs group. "
                            "Return remaining_skus_journey_summary, remaining_skus_recommendation, "
                            "remaining_skus_ads_recommendation, and remaining_skus_inventory_recommendation."
                        ),
                    } if product_action_context.get("remaining_skus") else {},
                }

                strategy_raw = run_prompt_2_strategy(**strategy_debug_payload, chatbot_client=live_ai_client)

                if strategy_raw:
                    strategy_parsed = json.loads(strategy_raw)
                else:
                    strategy_parsed = {}

            except Exception as e:
                strategy_raw = None
                strategy_parsed = {}

            except Exception as e:


                strategy_parsed = {}

                if strategy_raw:
                    strategy_parsed = json.loads(strategy_raw)
                else:
                    strategy_parsed = {}

            except Exception as e:


                strategy_parsed = {}



        if (manual_ai_refresh or not cached_ai) and not data_only_refresh and not _live_free_ai_failed(live_ai_client):
            try:
                ai_cache_record = save_live_ai_cache(
                    user_id=user_id,
                    country=country,
                    start_date=curr_start,
                    end_date=ai_refresh_slot,
                    objective_hash=objective_hash,
                    analysis=analysis or {},
                    summary=summary_out or {"summary_text": "", "metric_bullets": []},
                    strategy=strategy_parsed or {},
                )

                ai_last_refreshed_at = format_ai_last_refreshed_at(
                    ai_cache_record.created_at,
                    country,
                )

             

                # Optional DB re-read confirmation
                verify_record = LiveAISummary.query.filter_by(
                    user_id=user_id,
                    country=country,
                    start_date=curr_start,
                    end_date=ai_refresh_slot,
                ).first()

                verify_summary = safe_json_load(verify_record.summary) if verify_record else {}

      
            except Exception as e:
                ai_last_refreshed_at = format_ai_last_refreshed_at(
                    datetime.utcnow(),
                    country,
                )
        # Safe extraction (always executes)
        portfolio_recommendation = strategy_parsed.get("portfolio_recommendation")

        if not portfolio_recommendation:
            portfolio_recommendation = _live_portfolio_fallback(_live_fallback_payload(payload_ai, prev_totals, curr_totals), live_ai_client)

        raw_sku_strategy_actions = strategy_parsed.get("sku_actions", {}) or {}

        # ====================================================
        # ✅ FORCE STRATEGY OUTPUT FOR EVERY ACTION SKU
        # Prompt-2 may return only 5 SKUs, but route must return all.
        # ====================================================
        sku_strategy_actions = {}

        for sku in all_action_skus:
            ai_action = raw_sku_strategy_actions.get(sku, {}) or {}

            sku_strategy_actions[sku] = {
                "journey_summary": ai_action.get("journey_summary", []),
                "recommendation": ai_action.get("recommendation", ""),
                "ads_recommendation": ai_action.get("ads_recommendation", ""),
                "inventory_recommendation": ai_action.get("inventory_recommendation", ""),
            }

        # -------------------------------------------------
        # Override AI recommendation with Excel logic
        # -------------------------------------------------
        for sku, action in sku_strategy_actions.items():
            if sku in excel_live_recommendations:
                action["recommendation"] = excel_live_recommendations.get(sku, "")

        # -------------------------------------------------
        # ✅ Inventory recommendation must come ONLY from
        # generate_sku_inventory_flags()
        # Route should not create inventory alert logic.
        # -------------------------------------------------
        for sku, action in sku_strategy_actions.items():
            sku_key = str(sku or "").strip().upper()

            inv_flag = sku_inventory_flags.get(sku_key)

            if not inv_flag:
                # No deterministic inventory flag found for this SKU.
                # Clear AI/cache inventory text so wrong "stable" does not show.
                action["inventory_recommendation"] = ""
                action["inventory_alert"] = "No alert"
                action["inventory_alert_type"] = "none"
                action["inventory_coverage_ratio"] = None
                action["coverage_ratio_months"] = None
                action["long_term_aged_units"] = 0
                action["estimated_storage_cost"] = 0
                continue

            action["inventory_recommendation"] = inv_flag.get("inventory_recommendation", "")
            action["inventory_alert"] = inv_flag.get("inventory_alert", "No alert")
            action["inventory_alert_type"] = inv_flag.get("inventory_alert_type", "none")
            action["inventory_coverage_ratio"] = inv_flag.get("inventory_coverage_ratio")
            action["coverage_ratio_months"] = inv_flag.get("coverage_ratio_months")
            action["long_term_aged_units"] = inv_flag.get("long_term_aged_units", 0)
            action["estimated_storage_cost"] = inv_flag.get("estimated_storage_cost", 0)

        # -------------------------------------------------
        # Keep every response surface aligned with deterministic actions.
        # The dashboard reads recommendations from multiple payload areas:
        # rendered action blocks, card rows, and sometimes SKU insight rows.
        # -------------------------------------------------
        def _sku_lookup(mapping, sku_value):
            sku_text = str(sku_value or "").strip()
            if not sku_text or not isinstance(mapping, dict):
                return None

            return (
                mapping.get(sku_text)
                or mapping.get(sku_text.upper())
                or mapping.get(sku_text.lower())
            )

        def _sync_action_fields_to_rows(rows):
            if not isinstance(rows, list):
                return rows

            for row in rows:
                if not isinstance(row, dict):
                    continue

                sku = row.get("sku")
                rec = _sku_lookup(excel_live_recommendations, sku)
                action = _sku_lookup(sku_strategy_actions, sku) or {}

                if rec:
                    row["recommendation"] = rec
                    row["amazon_recommendation"] = rec
                    row["action_recommendation"] = rec

                if isinstance(action, dict):
                    if action.get("ads_recommendation"):
                        row["ads_recommendation"] = action.get("ads_recommendation")
                    if action.get("inventory_recommendation"):
                        row["inventory_recommendation"] = action.get("inventory_recommendation")

            return rows

        _sync_action_fields_to_rows(all_action_rows)
        _sync_action_fields_to_rows(frontend_all_action_rows)
        _sync_action_fields_to_rows(frontend_focus_sku_rows)
        _sync_action_fields_to_rows(top_80_skus)
        _sync_action_fields_to_rows(new_skus)
        _sync_action_fields_to_rows(reviving_skus)
        _sync_action_fields_to_rows(other_skus)

        remaining_skus_reco = strategy_parsed.get("remaining_skus_recommendation")
        remaining_skus_journey = strategy_parsed.get("remaining_skus_journey_summary")

        remaining_skus_ads_reco = strategy_parsed.get("remaining_skus_ads_recommendation")
        remaining_skus_inventory_reco = strategy_parsed.get("remaining_skus_inventory_recommendation")


        # -------------------------------------------------
        # ✅ FIX: Other SKUs / Remaining SKUs inventory recommendation
        # Do not trust AI/cache inventory text for aggregated Other SKUs.
        # Use deterministic coverage_ratio_months from frontend_remaining_skus_aggregate.
        # -------------------------------------------------
        def _build_remaining_skus_inventory_reco(row):
            if not isinstance(row, dict):
                return ""

            try:
                coverage_ratio = float(row.get("coverage_ratio_months") or 0.0)
            except Exception:
                coverage_ratio = 0.0

            try:
                current_inventory = float(row.get("current_inventory") or 0.0)
            except Exception:
                current_inventory = 0.0

            if coverage_ratio <= 0:
                return ""

            # Low coverage / stock-out risk
            if coverage_ratio <= 2:
                return (
                    f"Current stock cover is {coverage_ratio:.1f} months "
                    f"across Other SKUs. Please immediately send stock to avoid stock-out risk."
                )

            if coverage_ratio <= 5:
                return (
                    f"Current stock cover is {coverage_ratio:.1f} months "
                    f"across Other SKUs. Monitor replenishment and avoid delayed dispatch."
                )

            return (
                f"Current stock cover is {coverage_ratio:.1f} months "
                f"with {current_inventory:,.0f} units across Other SKUs. This is high inventory coverage. "
                f"Improve sell-through or reduce replenishment to avoid excess inventory and storage cost."
            )


        remaining_inventory_reco_fixed = _build_remaining_skus_inventory_reco(
            frontend_remaining_skus_aggregate or remaining_growth_row
        )

        if remaining_inventory_reco_fixed:
            remaining_skus_inventory_reco = remaining_inventory_reco_fixed

            if isinstance(frontend_remaining_skus_aggregate, dict):
                frontend_remaining_skus_aggregate["inventory_recommendation"] = remaining_inventory_reco_fixed
                frontend_remaining_skus_aggregate["inventory_alert"] = "High inventory coverage"
                frontend_remaining_skus_aggregate["inventory_alert_type"] = "excess"

            if isinstance(remaining_growth_row, dict):
                remaining_growth_row["inventory_recommendation"] = remaining_inventory_reco_fixed
                remaining_growth_row["inventory_alert"] = "High inventory coverage"
                remaining_growth_row["inventory_alert_type"] = "excess"

            if isinstance(other_total_row, dict):
                other_total_row["inventory_recommendation"] = remaining_inventory_reco_fixed
                other_total_row["inventory_alert"] = "High inventory coverage"
                other_total_row["inventory_alert_type"] = "excess"


        # ===========================
        # BUILD RECOMMENDED ACTIONS
        # ===========================

        recommended_actions_mtd = {}

        for row in all_action_rows:
            sku = row.get("sku")
            if not sku:
                continue

            growth_row = next(
                (g for g in growth_data if g.get("sku") == sku),
                None
            )
            if not growth_row:
                continue

            sku_strategy = sku_strategy_actions.get(sku, {})

            # NEW: Excel recommendation becomes source of truth for main recommendation
            recommendation_text = excel_live_recommendations.get(
                sku,
                sku_strategy.get("recommendation", "Monitor performance"),
            )

            recommended_actions_mtd[sku] = render_live_recommended_action(
                growth_row=growth_row,
                recommendation=recommendation_text,
                ads_recommendation=sku_strategy.get("ads_recommendation"),
                inventory_recommendation=sku_strategy.get("inventory_recommendation"),
                journey_summary=sku_strategy.get("journey_summary"),
                currency_symbol=currency["symbol"],
            )


        # =========================================================
        # ✅ ADD THIS BLOCK RIGHT HERE (AFTER LOOP)
        # =========================================================

        remaining_skus_block = None

        if remaining_growth_row and remaining_skus_reco:
            remaining_skus_block = render_live_recommended_action(
                growth_row=remaining_growth_row,
                recommendation=remaining_skus_reco,
                ads_recommendation=remaining_skus_ads_reco,
                inventory_recommendation=remaining_skus_inventory_reco,
                journey_summary=remaining_skus_journey,
                currency_symbol=currency["symbol"],
            )  


        # ===========================
        # FINAL FIELDS USED BY RESPONSE / EMAIL
        # ===========================

        overall_summary = {
            "summary_text": overall_summary_text,
            "metric_bullets": overall_summary_bullets,
        }

        overall_actions = sku_strategy_actions


      
        # ---------------------------
        # AI INSIGHTS (SKU LEVEL)
        # ---------------------------
        insights = {}

        if generate_ai_insights:
            skus_for_ai = top_80_skus + new_skus + reviving_skus + other_skus

            # month2 = current MTD month in YYYY-MM format
            month2 = f"{curr_start.year}-{curr_start.month:02d}"

            app = current_app._get_current_object()

            with ThreadPoolExecutor(max_workers=10) as executor:
                futures = [
                    executor.submit(
                        generate_live_insight_with_app_context,
                        app,
                        item,
                        country,
                        prev_label,
                        curr_label,
                        user_id,
                        month2,
                        chatbot_client=live_ai_client,
                    )
                    for item in skus_for_ai
                ]

                for future in as_completed(futures):
                    try:
                        key, res = future.result()
                        insights[key] = res
                    except Exception as e:
                        pass

            for key, res in insights.items():
                if not isinstance(res, dict):
                    continue

                rec = (
                    _sku_lookup(excel_live_recommendations, res.get("sku"))
                    or _sku_lookup(excel_live_recommendations, key)
                )

                if rec:
                    res["recommendation"] = rec
            

        # ---------------------------
        # TOTALS (ALIGNED)
        # ---------------------------
        prev_aligned_totals = totals_from_daily_series(prev_daily_aligned)
        curr_aligned_totals = totals_from_daily_series(curr_daily)

        # ✅ If current month has no sales, force current aligned totals to 0
        if current_has_no_sales:
            curr_aligned_totals = {
                "quantity": 0.0,
                "net_sales": 0.0,
                "product_sales": 0.0,
                "gross_sales": 0.0,
                "profit": 0.0,
                "platform_fee": 0.0,
                "advertising": 0.0,
                "rembursement_fee": 0.0,
            }

        # ✅ NEW: reimbursement (net) from settlement df
        # curr_daily and prev_daily_aligned are the dataframes you already have
        total_current_rembursement_fee = float(sum((r.get("rembursement_fee", 0) or 0) for r in (curr_daily or [])))
        total_previous_rembursement_fee = float(sum((r.get("rembursement_fee", 0) or 0) for r in (prev_daily_aligned or [])))
        # safely cast everything to float to avoid None / Decimal issues
        total_current_profit = float(curr_aligned_totals.get("profit", 0) or 0)
        total_previous_profit = float(prev_aligned_totals.get("profit", 0) or 0)

        total_current_platform_fees = float(curr_aligned_totals.get("platform_fee", 0) or 0)
        total_previous_platform_fees = float(prev_aligned_totals.get("platform_fee", 0) or 0)

        total_current_advertising = float(curr_aligned_totals.get("advertising", 0) or 0)
        total_previous_advertising = float(prev_aligned_totals.get("advertising", 0) or 0)
        

        # ✅ NEW CM2 totals (portfolio-level)
        total_current_profit_cm2 = total_current_profit - total_current_advertising - total_current_platform_fees
        total_previous_profit_cm2 = total_previous_profit - total_previous_advertising - total_previous_platform_fees
        
        total_current_quantity = float(curr_aligned_totals.get("quantity", 0) or 0)
        total_previous_quantity = float(prev_aligned_totals.get("quantity", 0) or 0)

        total_current_cost_of_ads_per_unit = (
            total_current_advertising / total_current_quantity
            if total_current_quantity
            else 0.0
        )
        total_previous_cost_of_ads_per_unit = (
            total_previous_advertising / total_previous_quantity
            if total_previous_quantity
            else 0.0
        )

        total_current_cm2_profit_per_unit = (
            total_current_profit_cm2 / total_current_quantity
            if total_current_quantity
            else 0.0
        )

        total_previous_cm2_profit_per_unit = (
            total_previous_profit_cm2 / total_previous_quantity
            if total_previous_quantity
            else 0.0
        )
        # ---------------------------
        # PROFIT % (CM2 Margin %)
        # ---------------------------

        total_current_net_sales = float(curr_aligned_totals.get("net_sales", 0) or 0)
        total_previous_net_sales = float(prev_aligned_totals.get("net_sales", 0) or 0)

        if total_current_net_sales != 0:
            total_current_profit_percentage = (
                total_current_profit_cm2 / total_current_net_sales
            ) * 100.0
        else:
            total_current_profit_percentage = 0.0

        if total_previous_net_sales != 0:
            total_previous_profit_percentage = (
                total_previous_profit_cm2 / total_previous_net_sales
            ) * 100.0
        else:
            total_previous_profit_percentage = 0.0

        def card_delta(current_value, previous_value):
            if not previous_value:
                return 0.0
            return ((current_value - previous_value) / abs(previous_value)) * 100.0

        # product_sales is net of refunds in the previous-period daily series.
        # Use the explicit shipment sales total for the Gross Sales card.
        total_current_gross_sales = float(curr_aligned_totals.get("gross_sales", 0) or 0)
        total_previous_gross_sales = float(prev_aligned_totals.get("gross_sales", 0) or 0)
        total_current_gross_sales_per_unit = (
            total_current_gross_sales / total_current_quantity
            if total_current_quantity
            else 0.0
        )
        total_previous_gross_sales_per_unit = (
            total_previous_gross_sales / total_previous_quantity
            if total_previous_quantity
            else 0.0
        )
        total_current_net_sales_per_unit = (
            total_current_net_sales / total_current_quantity
            if total_current_quantity
            else 0.0
        )
        total_previous_net_sales_per_unit = (
            total_previous_net_sales / total_previous_quantity
            if total_previous_quantity
            else 0.0
        )
        total_current_promotions = float(curr_aligned_totals.get("promotional_rebates", 0) or 0)
        total_previous_promotions = float(prev_aligned_totals.get("promotional_rebates", 0) or 0)
        total_current_tacos = (
            total_current_advertising / total_current_net_sales * 100.0
            if total_current_net_sales else 0.0
        )
        total_previous_tacos = (
            total_previous_advertising / total_previous_net_sales * 100.0
            if total_previous_net_sales else 0.0
        )
        total_current_asp = total_current_net_sales / total_current_quantity if total_current_quantity else 0.0
        total_previous_asp = total_previous_net_sales / total_previous_quantity if total_previous_quantity else 0.0

        aligned_totals_payload = {
            "total_current_profit": round(total_current_profit, 2),
            "total_previous_profit": round(total_previous_profit, 2),
            "total_current_profit_percentage": round(total_current_profit_percentage, 2),
            "total_previous_profit_percentage": round(total_previous_profit_percentage, 2),

            "total_current_platform_fees": round(total_current_platform_fees, 2),
            "total_previous_platform_fees": round(total_previous_platform_fees, 2),

            "total_current_advertising": round(total_current_advertising, 2),
            "total_previous_advertising": round(total_previous_advertising, 2),
            "total_current_cost_of_ads_per_unit": round(total_current_cost_of_ads_per_unit, 2),
            "total_previous_cost_of_ads_per_unit": round(total_previous_cost_of_ads_per_unit, 2),

            "total_current_net_sales": round(total_current_net_sales, 2),
            "total_previous_net_sales": round(total_previous_net_sales, 2),
            "total_current_net_sales_per_unit": round(total_current_net_sales_per_unit, 2),
            "total_previous_net_sales_per_unit": round(total_previous_net_sales_per_unit, 2),

            "total_previous_net_sales_full_month": float(total_previous_net_sales_full_month or 0),

            # ✅ NEW FIELDS
            "total_current_profit_cm2": round(total_current_profit_cm2, 2),
            "total_previous_profit_cm2": round(total_previous_profit_cm2, 2),
            "total_current_rembursement_fee": round(total_current_rembursement_fee, 2),
            "total_previous_rembursement_fee": round(total_previous_rembursement_fee, 2),
            "total_current_cm2_profit_per_unit": round(total_current_cm2_profit_per_unit, 2),
            "total_previous_cm2_profit_per_unit": round(total_previous_cm2_profit_per_unit, 2),

            # Complete backend card derivatives for custom ranges.
            "total_current_quantity": round(total_current_quantity, 2),
            "total_previous_quantity": round(total_previous_quantity, 2),
            "total_current_asp": round(total_current_asp, 2),
            "total_previous_asp": round(total_previous_asp, 2),
            "total_current_gross_sales": round(total_current_gross_sales, 2),
            "total_previous_gross_sales": round(total_previous_gross_sales, 2),
            "total_current_gross_sales_per_unit": round(total_current_gross_sales_per_unit, 2),
            "total_previous_gross_sales_per_unit": round(total_previous_gross_sales_per_unit, 2),
            "total_current_promotional_rebates": round(total_current_promotions, 2),
            "total_previous_promotional_rebates": round(total_previous_promotions, 2),
            "total_current_promotional_rebates_percentage": round(
                total_current_promotions / total_current_net_sales * 100.0
                if total_current_net_sales else 0.0,
                2,
            ),
            "total_previous_promotional_rebates_percentage": round(
                total_previous_promotions / total_previous_net_sales * 100.0
                if total_previous_net_sales else 0.0,
                2,
            ),
            "total_current_tacos": round(total_current_tacos, 2),
            "total_previous_tacos": round(total_previous_tacos, 2),
            "units_change_percentage": round(card_delta(total_current_quantity, total_previous_quantity), 2),
            "asp_change_percentage": round(card_delta(total_current_asp, total_previous_asp), 2),
            "gross_sales_change_percentage": round(card_delta(total_current_gross_sales, total_previous_gross_sales), 2),
            "net_sales_change_percentage": round(card_delta(total_current_net_sales, total_previous_net_sales), 2),
            "advertising_change_percentage": round(card_delta(total_current_advertising, total_previous_advertising), 2),
            "tacos_change_percentage": round(card_delta(total_current_tacos, total_previous_tacos), 2),
            "cm2_profit_change_percentage": round(card_delta(total_current_profit_cm2, total_previous_profit_cm2), 2),
            "cm2_margin_change_percentage": round(card_delta(total_current_profit_percentage, total_previous_profit_percentage), 2),
            "promotions_change_percentage": round(card_delta(total_current_promotions, total_previous_promotions), 2),
        }
        # --- build inventory block ---
        portfolio_inventory_block = render_portfolio_inventory_block(
            inventory_alerts=portfolio_inventory_alerts,
            currency_symbol=currency["symbol"],
        )    



        # =========================================================
        # ✅ Attach frontend-only inventory + Ads/CM2 fields to categorized_growth
        # Source: frontend_all_action_rows from build_ai_summary()
        # This does NOT call AI and does NOT change AI payload.
        # =========================================================

        frontend_inventory_by_sku = {}
        frontend_enriched_by_sku = {}

        for row in (frontend_all_action_rows or []):
            sku = str(row.get("sku") or "").strip()
            if not sku:
                continue

            # ✅ Normalize SKU key so UK/US SKU case/spacing mismatch does not break CM2 lookup
            sku_key = sku.upper()

            # Used only for inventory fields
            frontend_inventory_by_sku[sku_key] = {
                "current_inventory": row.get("current_inventory", 0.0),
                "coverage_ratio_months": row.get("coverage_ratio_months", 0.0),
            }

            # Used for Ads / CM2 fields
            frontend_enriched_by_sku[sku_key] = row

        def _attach_inventory_to_categorized_row(row):
            if not isinstance(row, dict):
                return row

            row = dict(row)

            sku = str(row.get("sku") or "").strip()

            # ✅ Use same normalized key used while creating frontend_enriched_by_sku
            sku_key = sku.upper()

            inv = frontend_inventory_by_sku.get(sku_key, {})
            enriched = frontend_enriched_by_sku.get(sku_key, {})

            # Inventory fields
            row["current_inventory"] = inv.get(
                "current_inventory",
                row.get("current_inventory", 0.0),
            )
            row["coverage_ratio_months"] = inv.get(
                "coverage_ratio_months",
                row.get("coverage_ratio_months", 0.0),
            )

            # Ads / CM2 fields
            row["ads_spend_prev"] = enriched.get(
                "ads_spend_prev",
                row.get("ads_spend_prev", 0.0),
            )
            row["ads_spend_curr"] = enriched.get(
                "ads_spend_curr",
                row.get("ads_spend_curr", 0.0),
            )

            row["acos_prev"] = enriched.get(
                "acos_prev",
                row.get("acos_prev", 0.0),
            )
            row["acos_curr"] = enriched.get(
                "acos_curr",
                row.get("acos_curr", 0.0),
            )

            row["cm2_profit_prev"] = enriched.get(
                "cm2_profit_prev",
                row.get("cm2_profit_prev", 0.0),
            )
            row["cm2_profit_curr"] = enriched.get(
                "cm2_profit_curr",
                row.get("cm2_profit_curr", 0.0),
            )

            # ✅ NEW: CM2 profit per unit
            row["cm2_profit_per_unit_prev"] = enriched.get(
                "cm2_profit_per_unit_prev",
                row.get("cm2_profit_per_unit_prev", 0.0),
            )
            row["cm2_profit_per_unit_curr"] = enriched.get(
                "cm2_profit_per_unit_curr",
                row.get("cm2_profit_per_unit_curr", 0.0),
            )

            row["cm2_margin_prev"] = enriched.get(
                "cm2_margin_prev",
                row.get("cm2_margin_prev", 0.0),
            )
            row["cm2_margin_curr"] = enriched.get(
                "cm2_margin_curr",
                row.get("cm2_margin_curr", 0.0),
            )

            row["cm2_profit_growth_pct"] = enriched.get(
                "cm2_profit_growth_pct",
                row.get("cm2_profit_growth_pct", 0.0),
            )

            # Canonical table metrics consumed by the live SKU Analysis UI.
            # Keep the flat fields above for recommendation-card compatibility.
            ads_growth_metric = row.get("Ads Spend Growth (%)") or {}
            cm2_growth_metric = row.get("CM2 Profit Growth (%)") or {}
            ads_change_pct = float(
                row.get("ads_spend_growth_pct", ads_growth_metric.get("value", 0.0)) or 0.0
            )
            cm2_profit_impact_pct = float(
                row.get("cm2_profit_growth_pct", cm2_growth_metric.get("value", 0.0)) or 0.0
            )

            row["Ads Change (%)"] = {
                "category": "",
                "value": round(ads_change_pct, 2),
            }
            row["CM2 Profit Impact (%)"] = {
                "category": "",
                "value": round(cm2_profit_impact_pct, 2),
            }

            return row

        categorized_top_80_skus = [
            _attach_inventory_to_categorized_row(row)
            for row in (top_80_skus or [])
        ]

        categorized_new_skus = [
            _attach_inventory_to_categorized_row(row)
            for row in (new_skus or [])
        ]

        categorized_reviving_skus = [
            _attach_inventory_to_categorized_row(row)
            for row in (reviving_skus or [])
        ]

        categorized_other_skus = [
            _attach_inventory_to_categorized_row(row)
            for row in (other_skus or [])
        ]

        # ✅ High alert summary for weekly email
        # Source: same inventory_current high-alert logic
        high_alert_coverage_summary = build_live_email_high_alert_summary_from_inventory_current(
            user_id=user_id,
            country=country,
            current_month=ranges["meta"]["current_month"],
            current_year=ranges["meta"]["current_year"],
        )


        from app.utils.live_bi_email_metrics import (
            build_email_metric_rows, build_email_dashboard_recap,
        )
        email_metric_rows = build_email_metric_rows(
            frontend_all_action_rows,
            # Use current P&L rows captured BEFORE previous/current alignment.
            # Aligned rows also contain zero-filled SKUs sold only last month.
            curr_ai_data_for_net_sales_pie,
            previous_card_payload_for_summary.get("sku_metrics") or prev_data_aligned,
        )
        email_dashboard_recap = build_email_dashboard_recap(
            curr_ai_totals, previous_card_totals_for_summary,
        )

        # ✅ Weekly email-only short JSON for UK/US
        weekly_email_summary_json = build_weekly_email_summary_json(
            country=country,
            prev_label=prev_label,
            curr_label=curr_label,
            currency=currency,
            overall_summary=overall_summary,
            portfolio_recommendation=portfolio_recommendation,
            recommended_actions_mtd=recommended_actions_mtd,
            sku_strategy_actions=sku_strategy_actions,
            all_action_rows=email_metric_rows,
            high_alert_coverage_summary=high_alert_coverage_summary,
            max_skus=3,
        )

        save_weekly_email_summary_json(
            user_id=user_id,
            country=country,
            weekly_email_summary_json=weekly_email_summary_json,
        )

        # ---------------------------
        # FINAL RESPONSE PAYLOAD
        # ---------------------------
        response_payload = {
           
            "message": "Live MTD vs previous-month-same-period comparison",
            "country": country,
            "currency": currency,
            "weekly_email_summary_json": weekly_email_summary_json,
            "email_metric_rows": email_metric_rows,
            "email_dashboard_recap": email_dashboard_recap,
            "high_alert_coverage_summary": high_alert_coverage_summary,
            "ai_last_refreshed_at": ai_last_refreshed_at,
            "ads_monthly": payload_ai.get("ads_monthly", {}),
            "ads_mtd": payload_ai.get("ads_mtd", {}),
            
            "objective_context": {
                "growth_intent": user_objective.get("growth_intent"),
                "profit_priority": user_objective.get("profit_priority"),
                "inventory_clearance_priority": user_objective.get("inventory_clearance_priority"),
                "time_horizon": user_objective.get("time_horizon"),
            },
            "portfolio_inventory_block": portfolio_inventory_block,
            "target_context": target_context,

            "periods": {
                "previous": {"label": prev_label},
                "previous_full": {"label": prev_label_full},
                "current_mtd": {"label": curr_label},
            },
            "aligned_totals": aligned_totals_payload,
            "categorized_growth": {
                "top_80_skus": categorized_top_80_skus,
                "new_skus": categorized_new_skus,
                "reviving_skus": categorized_reviving_skus,
                "other_skus": categorized_other_skus,

                "top_80_total": top_80_total_row,
                "new_skus_total": new_skus_total_row,
                "reviving_skus_total": reviving_skus_total_row,
                "other_total": other_total_row,
            },
            "cm1_profit_pie": cm1_profit_pie,
            "net_sales_pie": net_sales_pie,
            "compare_top5_net_sales": compare_top5_net_sales,

            "daily_series": {
                "current_mtd_global": current_mtd_global,
                "current_mtd_uk": current_mtd_uk,
                "current_mtd_us": current_mtd_us,

                "previous_global": previous_global,
                "previous_uk": previous_uk,
                "previous_us": previous_us,

                # old keys keep frontend compatibility
                "previous": prev_daily_full,
                "current_mtd": curr_daily_selected,
            },

            "daily_series_aligned": {
                "current_mtd_global": current_mtd_global,
                "current_mtd_uk": current_mtd_uk,
                "current_mtd_us": current_mtd_us,

                "previous_global": previous_aligned_global,
                "previous_uk": previous_aligned_uk,
                "previous_us": previous_aligned_us,

                # old keys keep frontend compatibility
                "previous": prev_daily_aligned_selected,
                "current_mtd": curr_daily_selected,
            },

            
            "ai_insights": insights,
            "overall_summary": overall_summary,
            "overall_summary_source": "dashboard_metrics" if period_mode != "last_30_days" else "ai",
           "overall_actions": overall_actions,
            "portfolio_recommendation": portfolio_recommendation,

            # ✅ All raw SKU actions from Prompt-2
            # Contains journey_summary, recommendation, ads_recommendation, inventory_recommendation
            "sku_strategy_actions": sku_strategy_actions,

            # ✅ SKU rendered cards
            "recommended_actions_mtd": recommended_actions_mtd,

            # ✅ Focus/Action metadata for frontend
            "focus_skus": focus_skus_for_cards,
            "all_action_skus": all_action_skus,

            # -------------------------------------------------
            # ✅ Frontend recommendation card data
            # Use this for the cards shown under Recommendations.
            # Each SKU row includes:
            # current_inventory + coverage_ratio_months
            # -------------------------------------------------
            "recommendation_card_rows": {
                "focus_skus": frontend_focus_sku_rows,
                "remaining_skus": frontend_remaining_skus_aggregate,
                "all_skus": frontend_all_action_rows,
            },

            # Optional direct aliases if frontend wants simpler access
            "focus_sku_rows": frontend_focus_sku_rows,
            "all_action_rows": frontend_all_action_rows,
            "remaining_skus_aggregate": frontend_remaining_skus_aggregate,

            # 🔥 Remaining SKUs
            "remaining_skus_recommendation": remaining_skus_reco,
            "remaining_skus_ads_recommendation": remaining_skus_ads_reco,
            "remaining_skus_inventory_recommendation": remaining_skus_inventory_reco,
            "remaining_skus_journey_summary": remaining_skus_journey,
            "remaining_skus_block": remaining_skus_block,
        }

        if period_mode == "last_30_days":
            response_payload["periods"]["current_mtd"].update(
                start_date=curr_start.isoformat(), end_date=curr_end.isoformat()
            )
            response_payload["periods"]["previous"].update(
                start_date=prev_start.isoformat(), end_date=prev_end.isoformat()
            )
            _complete_rolling_chart_payload(response_payload, curr_start, curr_end, prev_start, prev_end)
            currency_code = {
                "uk": "GBP",
                "us": "USD",
                "ca": "CAD",
            }.get(country, "USD")
            response_payload["skuwise_items"] = _build_skuwise_period_payload(
                last_30_current_sku_items,
                country,
                currency_code,
                ads_by_sku=curr_ads_sku_map,
                user_id=user_id,
                period_end=curr_end,
            )
            if last30_brand_spend_total is not None:
                last30_period_totals["brand_spend"] = last30_brand_spend_total
            current_total_row = next(
                (
                    row for row in response_payload["skuwise_items"]
                    if str(row.get("sku") or "").upper() == "TOTAL"
                ),
                {},
            )
            if current_total_row:
                last30_period_totals["advertising_fees"] = float(
                    current_total_row.get("ads_spend", 0) or 0
                )
                if last30_brand_spend_total is None:
                    last30_period_totals["brand_spend"] = float(
                        current_total_row.get("brand_spend", 0) or 0
                    )
                last30_period_totals["advertising_total"] = (
                    last30_period_totals["advertising_fees"]
                    + last30_period_totals["brand_spend"]
                    + float(last30_period_totals.get("dealsvouchar_ads", 0) or 0)
                )
                last30_period_totals["cm2_profit"] = float(
                    current_total_row.get("cm2_profit", 0) or 0
                )
                total_fields = (
                    "advertising_fees", "amazon_fees", "brand_spend", "cogs",
                    "customs_fee", "dealsvouchar_ads", "debt_payment",
                    "disbursement", "fba_disposal", "lost_total",
                    "misc_transaction", "net_credits", "net_sales", "net_taxes",
                    "other_adjustment", "other_transactions", "placement_fee",
                    "platform_fee", "platform_fee_inventory_storage",
                    "platform_management_fees", "platformfeenew",
                    "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee",
                    "shipment_fees", "shipping_charges", "storage_fee",
                    "tax_and_credits",
                )
                for field in total_fields:
                    if field in last30_period_totals:
                        current_total_row[field] = last30_period_totals[field]

                current_total_row["dealsvouchar_ads"] = last30_period_totals.get(
                    "dealsvouchar_ads", current_total_row.get("dealsvouchar_ads", 0)
                )
                current_total_row["brand_spend"] = last30_period_totals["brand_spend"]
                current_total_row["ads_spend"] = last30_period_totals.get(
                    "advertising_fees", current_total_row.get("ads_spend", 0)
                )
                current_total_row["total_ads"] = last30_period_totals["advertising_total"]
                current_total_row["cm2_profit"] = last30_period_totals.get(
                    "cm2_profit", current_total_row.get("cm2_profit", 0)
                )
                total_cm2_profit = _calculate_total_cm2_profit(
                    current_total_row["cm2_profit"],
                    {**current_total_row, **last30_period_totals},
                )
                last30_period_totals["total_cm2_profit"] = total_cm2_profit
                current_total_row["total_cm2_profit"] = total_cm2_profit
                total_net_sales = float(current_total_row.get("net_sales", 0) or 0)
                current_total_row["cm2_profit_per"] = (
                    current_total_row["cm2_profit"] / total_net_sales * 100
                    if total_net_sales else 0
                )
                total_cm2_margin = (
                    total_cm2_profit / total_net_sales * 100
                    if total_net_sales else 0
                )
                last30_period_totals["total_cm2_margins"] = total_cm2_margin
                current_total_row["total_cm2_margins"] = total_cm2_margin
                if "net_reimbursement" in last30_period_totals:
                    current_total_row["current_net_reimbursement"] = (
                        last30_period_totals["net_reimbursement"]
                    )
                reimbursement = float(
                    current_total_row.get("current_net_reimbursement", 0) or 0
                )
                reimbursement_vs_cm2 = (
                    reimbursement / total_cm2_profit * 100
                    if total_cm2_profit else 0
                )
                last30_period_totals["reimbursement_vs_cm2_margins"] = (
                    reimbursement_vs_cm2
                )
                current_total_row["reimbursement_vs_cm2_margins"] = (
                    reimbursement_vs_cm2
                )
                set_amazon_fee_percentage(current_total_row)
                _apply_last30_account_totals(response_payload["skuwise_items"], last30_period_totals)
            response_payload["skuwise_items"] = [
                row
                for row in response_payload["skuwise_items"]
                if str(row.get("sku") or "").strip().upper()
                in {"TOTAL", "GRAND_TOTAL"}
                or str(row.get("product_name") or "").strip().lower()
                in {"total", "grand total"}
                or _has_period_units(row)
            ]
            response_payload["previous_skuwise_items"] = _build_skuwise_period_payload(
                last_30_previous_sku_items,
                country,
                currency_code,
                ads_by_sku=prev_ads_sku_map,
                user_id=user_id,
                period_end=prev_end,
            )
            response_payload["last30_totals"] = last30_period_totals
            previous_total = _get_total_row(response_payload["previous_skuwise_items"])
            previous_last30_totals["brand_spend"] = float(previous_total.get("brand_spend", 0) or 0)
            previous_last30_totals["advertising_fees"] = float(previous_total.get("ads_spend", 0) or 0)
            previous_last30_totals["advertising_total"] = (
                previous_last30_totals["advertising_fees"]
                + previous_last30_totals["brand_spend"]
                + float(previous_last30_totals.get("dealsvouchar_ads", 0) or 0)
            )
            previous_last30_totals["cm2_profit"] = float(previous_total.get("cm2_profit", 0) or 0)
            if not previous_last30_totals.get("monthly_cm2_authoritative"):
                previous_last30_totals["total_cm2_profit"] = _calculate_total_cm2_profit(
                    previous_last30_totals["cm2_profit"], previous_last30_totals
                )
            previous_last30_totals["net_reimbursement"] = float(
                previous_last30_totals.get("previous_net_reimbursement", 0) or 0
            )
            _apply_last30_account_totals(response_payload["previous_skuwise_items"], previous_last30_totals)
            response_payload["previous_last30_totals"] = previous_last30_totals

            apply_pnl_column_placements_to_payload(
                response_payload,
                {
                    "skuwise_items": ("last30_totals",),
                    "previous_skuwise_items": ("previous_last30_totals",),
                },
                promotions_placement,
                amazon_fees_placement,
            )
            # Recalculate after placement/account-total updates. A stored zero
            # percentage can otherwise survive the final response unchanged.
            for row in response_payload.get("skuwise_items", []):
                set_amazon_fee_percentage(row)
            for row in response_payload.get("previous_skuwise_items", []):
                set_amazon_fee_percentage(row)
            set_amazon_fee_percentage(last30_period_totals)
            set_amazon_fee_percentage(previous_last30_totals)
            add_per_unit_fields(response_payload.get("skuwise_items"))
            add_per_unit_fields(response_payload.get("previous_skuwise_items"))
            _align_last30_card_totals(response_payload)

        # ---------------------------
        # SEND EMAIL
        # ---------------------------
        user_email = payload.get("email") or request.args.get("email")
        stored_email, user_name = get_user_email_and_name_by_id(user_id)
        if not user_email:
            user_email = stored_email

        if isinstance(user_email, tuple):
            user_email = user_email[0]

        user_email = str(user_email).strip() if user_email else None

        if user_email and should_send_bi_email(data_only_refresh, request.args.get("send_email")):
            cache_key = (user_id, country)

            manual_email_trigger = (
                request.args.get("send_email", "false").strip().lower()
                in ("true", "1", "yes")
            )

            already_in_cache = cache_key in _SENT_EMAIL_CACHE

            recently_sent = (
                False
                if manual_email_trigger
                else has_recent_bi_email(user_id, country, hours=24 * 6)
            )

            if manual_email_trigger or (not already_in_cache and not recently_sent):
                try:
                    email_token_payload = {
                        "user_id": user_id,
                        "email": user_email,
                        "scope": "live_mtd_bi",
                        "exp": datetime.utcnow() + timedelta(hours=24),
                    }

                    email_token = jwt.encode(
                        email_token_payload,
                        SECRET_KEY,
                        algorithm="HS256",
                    )

                    weekly_email_summary_json = response_payload.get("weekly_email_summary_json")

                    dashboard_recap = None
                    try:
                        dashboard_recap_arg = request.args.get("dashboard_recap")
                        if dashboard_recap_arg:
                            parsed_dashboard_recap = json.loads(dashboard_recap_arg)
                            if isinstance(parsed_dashboard_recap, dict):
                                dashboard_recap = parsed_dashboard_recap
                    except (TypeError, ValueError):
                        pass

                    


                    if not weekly_email_summary_json:
                        pass

                    sent = send_live_bi_email(
                        to_email=user_email,
                        country=country,
                        prev_label=prev_label,
                        curr_label=curr_label,
                        deep_link_token=email_token,
                        weekly_email_summary_json=weekly_email_summary_json,
                        brand_name=get_user_brand_name_by_id(user_id),
                        live_bi_data=response_payload,
                        user_name=user_name,
                        dashboard_recap=dashboard_recap,
                    )

                    if sent:
                        if not manual_email_trigger:
                            mark_bi_email_sent(user_id, country)
                            _SENT_EMAIL_CACHE.add(cache_key)

                    else:
                        pass

                except Exception as e:
                    pass
            else:
                pass
        elif not user_email:
            pass

        try:
            response_payload = round_numeric_values(response_payload, ndigits=2)
        except Exception as e:
            pass

        _attach_unit_economics_comparison(
            response_payload,
            country=country,
            period_mode=period_mode,
            selected_sku=request.args.get("unit_economics_sku"),
            selected_product=request.args.get("unit_economics_product"),
            current_rows=curr_data,
            previous_rows=prev_data_aligned,
            current_ads_by_sku=curr_ads_sku_map,
            previous_ads_by_sku=prev_ads_sku_map,
            user_id=user_id,
            current_period_end=curr_end,
            previous_period_end=prev_end,
            promotions_placement=promotions_placement,
        )
        try:
            if period_mode == "last_30_days":
                comparison_current_rows = (
                    response_payload.get("skuwise_items_global") or []
                    if country == "global" else response_payload.get("skuwise_items") or []
                )
                comparison_previous_rows = (
                    response_payload.get("previous_skuwise_items_global") or []
                    if country == "global" else response_payload.get("previous_skuwise_items") or []
                )
                comparison_labels = ("Last 30 Days", "Previous 30 Days")
            else:
                comparison_current_rows = curr_data
                comparison_previous_rows = prev_data_aligned
                labels = response_payload.get("periods") or {}
                comparison_labels = (
                    (labels.get("current_mtd") or {}).get("label") or "Current MTD",
                    (labels.get("previous") or {}).get("label") or "Previous MTD",
                )
            response_payload["unit_economics_comparisons"] = _build_unit_economics_comparisons(
                comparison_current_rows,
                comparison_previous_rows,
                country=country,
                currency=response_payload.get("currency") or "USD",
                label_a=comparison_labels[0],
                label_b=comparison_labels[1],
                current_ads_by_sku=curr_ads_sku_map,
                previous_ads_by_sku=prev_ads_sku_map,
                user_id=user_id,
                current_period_end=curr_end,
                previous_period_end=prev_end,
                promotions_placement=promotions_placement,
            )
        except Exception:
            current_app.logger.exception("Could not cache SKU Unit Economics comparisons")
            response_payload["unit_economics_comparisons"] = {}
        return jsonify(response_payload), 200

    except Exception as e:
        return jsonify({"error": "Server error", "details": str(e)}), 500




def fetch_conversion_rate(
    country: str,
    year: int,
    month_name: str,
    user_currency: str,
    selected_currency: str
) -> float:
    sql = text("""
        SELECT conversion_rate
        FROM public.currency_conversion
        WHERE lower(country) = lower(:country)
          AND year = :year
          AND lower(month) = lower(:month)
          AND lower(user_currency) = lower(:user_currency)
          AND lower(selected_currency) = lower(:selected_currency)
        ORDER BY id DESC
        LIMIT 1
    """)

    params = {
        "country": (country or "").strip(),
        "year": int(year),
        "month": (month_name or "").strip(),
        "user_currency": (user_currency or "").strip(),
        "selected_currency": (selected_currency or "").strip(),
    }

    try:
        with ADMIN_ENGINE.connect() as conn:
            rate = conn.execute(sql, params).scalar_one_or_none()
    except SQLAlchemyError as exc:
        # Conversion rate should not make the complete Live BI endpoint fail.
        return 1.0

    if rate is None:
        return 1.0

    return float(rate)


def _safe_float(v):
    try:
        return float(v or 0)
    except Exception:
        return 0.0
    
def _convert_daily_series_to_usd(rows, rate):
    out = []

    for r in rows or []:
        nr = convert_uk_financial_values_to_usd(r, {"rate": rate})

        nr["country"] = "uk"
        nr["source_country"] = "uk"
        nr["currency"] = "USD"

        out.append(nr)

    return out


def _tag_daily_series(rows, country):
    out = []
    currency = {
        "uk": "GBP",
        "us": "USD",
        "ca": "CAD",
    }.get(str(country or "").lower(), "USD")

    for r in rows or []:
        nr = dict(r)
        nr["country"] = country
        nr["source_country"] = country
        nr["currency"] = currency
        out.append(nr)

    return out


def _complete_rolling_daily_series(rows, start, end):
    """Represent completed no-transaction dates as zero, not missing points."""
    # A completely unavailable series stays empty; do not invent a whole
    # marketplace's sales when its data could not be fetched.
    if not rows:
        return []
    dates = {row["date"]: dict(row) for row in rows
             if start.isoformat() <= row.get("date", "") <= end.isoformat()}
    if not dates:
        return []
    sample = next(iter(dates.values()))
    tags = {key: sample[key] for key in ("country", "source_country", "currency") if key in sample}
    result = []
    for offset in range((end - start).days + 1):
        day = (start + timedelta(days=offset)).isoformat()
        row = dates.get(day, {**tags, "date": day, "quantity": 0.0,
                              "net_quantity": 0.0, "net_sales": 0.0})
        # Historical query rows may report shipment quantity; chart the same
        # refund-adjusted units as the rolling account totals.
        if row.get("net_quantity") is not None:
            row["quantity"] = row["net_quantity"]
        result.append(row)
    return result


def _complete_rolling_chart_payload(payload, curr_start, curr_end, prev_start, prev_end):
    for series_key in ("daily_series", "daily_series_aligned"):
        series = payload.get(series_key) or {}
        for key, rows in series.items():
            if key.startswith("current_mtd"):
                series[key] = _complete_rolling_daily_series(rows, curr_start, curr_end)
            elif key.startswith("previous"):
                series[key] = _complete_rolling_daily_series(rows, prev_start, prev_end)
    payload["last30_window_version"] = 2


def _build_global_daily_series(us_rows, uk_rows_usd):
    by_date = {}

    for r in (us_rows or []) + (uk_rows_usd or []):
        d = r.get("date")
        if not d:
            continue

        if d not in by_date:
            by_date[d] = {
                "date": d,
                "country": "global",
                "currency": "USD",
            }

        for key, val in r.items():
            if key in ("date", "country", "source_country", "currency"):
                continue

            if isinstance(val, (int, float)):
                by_date[d][key] = _safe_float(by_date[d].get(key)) + _safe_float(val)

    return [by_date[d] for d in sorted(by_date.keys())]


def _get_total_row(items):
    for row in items or []:
        if str(row.get("sku", "")).upper() in ("TOTAL", "GRAND_TOTAL"):
            return row
    return {}


def _sum_daily_key(daily_rows, key):
    return sum(_safe_float(row.get(key)) for row in (daily_rows or []))


def _build_extra_totals(uk_daily, us_daily, uk_to_usd_rate):
    rate = float(uk_to_usd_rate or 1.0)

    uk_advertising = _sum_daily_key(uk_daily, "advertising") * rate
    uk_platform_fee = _sum_daily_key(uk_daily, "platform_fee") * rate
    uk_reimbursement = _sum_daily_key(uk_daily, "rembursement_fee") * rate

    us_advertising = _sum_daily_key(us_daily, "advertising")
    us_platform_fee = _sum_daily_key(us_daily, "platform_fee")
    us_reimbursement = _sum_daily_key(us_daily, "rembursement_fee")

    platform_fee_total = uk_platform_fee + us_platform_fee

    uk_amazon_fees = (
        abs(_sum_daily_key(uk_daily, "selling_fees")) * rate
        + abs(_sum_daily_key(uk_daily, "fba_fees")) * rate
    )

    us_amazon_fees = (
        abs(_sum_daily_key(us_daily, "selling_fees"))
        + abs(_sum_daily_key(us_daily, "fba_fees"))
    )

    return {
        "advertising": uk_advertising + us_advertising,
        "platform_fee": platform_fee_total,
        "rembursement_fee": uk_reimbursement + us_reimbursement,

        # amazon fees = selling fees + FBA fees
        "amazon_fees": uk_amazon_fees + us_amazon_fees,

        # keep 0 until cost_of_unit_sold/cogs is added into fetch_previous_period_data daily_series
        "cogs": (
            _sum_daily_key(uk_daily, "cogs") * rate
            + _sum_daily_key(us_daily, "cogs")
        ),
    }

def _build_extra_totals_single(daily_rows, rate=1.0):
    rate = float(rate or 1.0)

    advertising = _sum_daily_key(daily_rows, "advertising") * rate
    platform_fee = _sum_daily_key(daily_rows, "platform_fee") * rate
    reimbursement = _sum_daily_key(daily_rows, "rembursement_fee") * rate

    amazon_fees = (
        abs(_sum_daily_key(daily_rows, "selling_fees")) * rate
        + abs(_sum_daily_key(daily_rows, "fba_fees")) * rate
    )

    return {
        "advertising": advertising,
        "platform_fee": platform_fee,
        "rembursement_fee": reimbursement,
        "amazon_fees": amazon_fees,
        "cogs": _sum_daily_key(daily_rows, "cogs") * rate,
    }

def _build_aligned_totals(skuwise_items_global,extra_totals,total_previous_net_sales_full_month=None,total_previous_rembursement_fee_full_month=None,):
    total = _get_total_row(skuwise_items_global)

    net_sales = _safe_float(total.get("net_sales"))
    profit = _safe_float(total.get("profit"))
    promotional_rebates = _safe_float(total.get("promotional_rebates"))

    advertising = _safe_float(extra_totals.get("advertising"))
    platform_fee = _safe_float(extra_totals.get("platform_fee"))
    reimbursement = _safe_float(extra_totals.get("rembursement_fee"))

    cm2_profit = profit - advertising - platform_fee
    cm2_percentage = (cm2_profit / net_sales) * 100 if net_sales else 0

    return {
        "total_previous_net_sales": round(net_sales, 2),
        "total_previous_profit": round(profit, 2),
        "total_previous_advertising": round(advertising, 2),
        "total_previous_platform_fees": round(platform_fee, 2),
        "total_previous_profit_cm2": round(cm2_profit, 2),
        "total_previous_profit_percentage": round(cm2_percentage, 2),
        "total_previous_promotional_rebates": round(promotional_rebates, 2),
        "total_previous_promotional_rebates_percentage": round(
            (promotional_rebates / net_sales) * 100 if net_sales else 0,
            2
        ),
        "total_previous_rembursement_fee": round(
            _safe_float(
                total_previous_rembursement_fee_full_month
                if total_previous_rembursement_fee_full_month is not None
                else reimbursement
            ),
            2
        ),
        "total_previous_net_sales_full_month": float(
            total_previous_net_sales_full_month
            if total_previous_net_sales_full_month is not None
            else net_sales
        ),
    }


def _build_derived_totals_from_skuwise(skuwise_items, extra_totals):
    total = _get_total_row(skuwise_items)

    # ✅ GLOBAL UNITS FIX:
    # Prefer total_quantity, fallback to quantity.
    quantity = _safe_float(total.get("total_quantity", total.get("quantity")))
    gross_sales = _safe_float(total.get("gross_sales"))
    net_sales = _safe_float(total.get("net_sales"))
    profit = _safe_float(total.get("profit"))
    tax_and_credits = _safe_float(total.get("tax_and_credits"))
    promotional_rebates = _safe_float(total.get("promotional_rebates"))

    advertising = _safe_float(extra_totals.get("advertising"))
    platform_fee = _safe_float(extra_totals.get("platform_fee"))
    selling_fees = _safe_float(total.get("selling_fees"))
    fba_fees = _safe_float(total.get("fba_fees"))

    amazon_fees_from_skuwise = abs(selling_fees) + abs(fba_fees)

    amazon_fees = (
        amazon_fees_from_skuwise
        if amazon_fees_from_skuwise
        else _safe_float(extra_totals.get("amazon_fees"))
    )
    cogs = _safe_float(extra_totals.get("cogs"))

    cm2_profit = profit - advertising - platform_fee

    return {
        "quantity": round(quantity, 2),
        "shipment_quantity": round(_safe_float(total.get("shipment_quantity", quantity)), 2),
        "refund_quantity": round(_safe_float(total.get("refund_quantity")), 2),
        "net_quantity": round(_safe_float(total.get("net_quantity", quantity)), 2),
        "shipment_sales": round(_safe_float(total.get("shipment_sales", gross_sales)), 2),
        "refund_sales": round(_safe_float(total.get("refund_sales")), 2),
        "gross_sales": round(gross_sales, 2),
        "net_sales": round(net_sales, 2),
        "profit": round(profit, 2),
        "tax_and_credits": round(tax_and_credits, 2),
        "promotional_rebates": round(promotional_rebates, 2),
        "promotional_rebates_percentage": round(
            (promotional_rebates / net_sales) * 100 if net_sales else 0,
            2
        ),

        "cogs": round(cogs, 2),
        "advertising_fees": round(advertising, 2),
        "amazon_fees": round(amazon_fees, 2),
        "platform_fees": round(platform_fee, 2),

        "cm2_profit": round(cm2_profit, 2),

        "asp": round(net_sales / quantity, 2) if quantity else 0,
        "profit_percentage": round((profit / net_sales) * 100, 2) if net_sales else 0,
        "cm2_profit_percentage": round((cm2_profit / net_sales) * 100, 2) if net_sales else 0,
    }


def _items_to_df(items, country):
    df = pd.DataFrame(items or [])
    if df.empty:
        return df
    df["country"] = country
    df["source_country"] = country
    for col in df.columns:
        if col not in ("sku", "product_name", "country", "source_country", "currency"):
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
    return df


def _convert_uk_to_usd(df, rate):
    if df.empty:
        return df
    return pd.DataFrame([
        convert_uk_financial_values_to_usd(row, {"rate": rate})
        for row in df.replace({np.nan: None}).to_dict(orient="records")
    ])

def _clean_product_name_value(value):
    if value is None:
        return None

    value = str(value).strip()

    if value.lower() in ("", "0", "nan", "none", "null"):
        return None

    return value.lower()


def _build_global_skuwise(us_df, uk_df):
    combined_df = pd.concat([us_df, uk_df], ignore_index=True)
    if combined_df.empty:
        return []
    if "product_name" not in combined_df.columns:
        combined_df["product_name"] = None
    if "sku" not in combined_df.columns:
        combined_df["sku"] = ""
    combined_df["product_name"] = combined_df["product_name"].apply(_clean_product_name_value)
    combined_df["sku"] = combined_df["sku"].fillna("").astype(str).str.strip()
    combined_df["product_name_group"] = combined_df.apply(
        lambda r: r["product_name"] if r["product_name"] else r["sku"],
        axis=1,
    )
    combined_df = combined_df[
        combined_df["product_name_group"].notna()
        & (combined_df["product_name_group"].astype(str).str.strip() != "")
    ].copy()
    if combined_df.empty:
        return []
    sum_cols = combined_df.select_dtypes(include=["number"]).columns.tolist()
    for remove_col in ["user_id", "year"]:
        if remove_col in sum_cols:
            sum_cols.remove(remove_col)
    global_df = combined_df.groupby("product_name_group", as_index=False)[sum_cols].sum()
    global_df.rename(columns={"product_name_group": "product_name"}, inplace=True)
    global_df["sku"] = ""
    global_df["country"] = "global"
    global_df["currency"] = "USD"
    if "quantity" in global_df.columns and "net_sales" in global_df.columns:
        units_col = "total_quantity" if "total_quantity" in global_df.columns else "quantity"
        global_df["asp"] = global_df.apply(
            lambda r: float(r["net_sales"]) / float(r[units_col])
            if float(r.get(units_col, 0) or 0) else 0,
            axis=1,
        )
    if "quantity" in global_df.columns and "profit" in global_df.columns:
        global_df["unit_wise_profitability"] = global_df.apply(
            lambda r: float(r["profit"]) / float(r["quantity"])
            if float(r.get("quantity", 0) or 0) else 0,
            axis=1,
        )
    if "net_sales" in global_df.columns:
        total_net_sales = float(global_df["net_sales"].sum() or 0)
        global_df["sales_mix"] = (
            (global_df["net_sales"] / total_net_sales) * 100
            if total_net_sales else 0
        )
    return global_df.replace({np.nan: None}).to_dict(orient="records")

def _append_total_row(items, country):
    if not items:
        return items

    df = pd.DataFrame(items)

    # ✅ GLOBAL UNITS FIX:
    # Global/productwise data should use total_quantity.
    # Countrywise data can still fall back to quantity.
    if "total_quantity" in df.columns:
        df["quantity"] = pd.to_numeric(df["total_quantity"], errors="coerce").fillna(0)
    elif "quantity" in df.columns:
        df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").fillna(0)
    else:
        df["quantity"] = 0

    numeric_cols = df.select_dtypes(include=["number"]).columns.tolist()

    total = {}
    for col in numeric_cols:
        total[col] = float(pd.to_numeric(df[col], errors="coerce").fillna(0).sum())

    # ✅ Always use corrected quantity
    qty = total.get("quantity", 0) or 0
    net_sales = total.get("net_sales", 0) or 0
    profit = total.get("profit", 0) or 0

    # ✅ Keep both keys for compatibility
    total["quantity"] = qty
    total["total_quantity"] = qty

    total["asp"] = net_sales / qty if qty else 0
    total["unit_wise_profitability"] = profit / qty if qty else 0
    total["sales_mix"] = 100.0
    total["promotional_rebates_percentage"] = (
        total.get("promotional_rebates", 0) / net_sales * 100
    ) if net_sales else 0
    total["sku"] = "TOTAL"
    total["product_name"] = "Total"
    total["country"] = country
    total["currency"] = "USD"

    if country in ("uk", "us"):
        total["source_country"] = country

    return items + [total]



def combine_previous_dashboard_totals(uk_totals, us_totals, uk_to_usd_rate):
    """Convert additive UK finance totals once, then derive global ratios."""
    money_fields = (
        "gross_sales", "refund_sales", "net_sales", "profit", "platform_fee", "advertising_fees",
        "cm2_profit", "promotional_rebates", "previous_net_reimbursement", "cogs",
        "amazon_fees", "tax_and_credits", "misc_transaction", "lost_total",
        "platform_fee_inventory_storage", "platformfeenew", "platform_fee_new",
        "storage_fee", "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee",
        "shipping_charges", "platform_management_fees", "fba_disposal", "other_adjustment",
    )
    quantity_fields = ("quantity", "return_quantity", "total_quantity")

    def totals(source, rate, currency):
        out = {key: float(source.get(key, 0) or 0) * rate for key in money_fields}
        out.update({key: float(source.get(key, 0) or 0) for key in quantity_fields})
        out["total_quantity"] = (out["quantity"] - out["return_quantity"]
                                 if "quantity" in source else float(source.get("total_quantity") or 0))
        return ratios(out, currency)

    def ratios(out, currency):
        units = out["total_quantity"]
        net_sales = out["net_sales"]
        out["asp"] = out["net_sales"] / units if units else 0.0
        out["profit_percentage"] = out["cm2_profit"] / net_sales * 100 if net_sales else 0.0
        out["promotional_rebates_percentage"] = out["promotional_rebates"] / net_sales * 100 if net_sales else 0.0
        out["currency"] = currency
        out["refund_units_version"] = 3
        return out

    uk = totals(uk_totals or {}, float(uk_to_usd_rate), "USD")
    us = totals(us_totals or {}, 1.0, "USD")
    combined = {key: uk[key] + us[key] for key in money_fields + quantity_fields}
    return {"uk": uk, "us": us, "global": ratios(combined, "USD")}


def get_previous_global_data_for_live_bi(
    user_id,
    as_of=None,
    start_day=None,
    end_day=None,
    end_day_uk=None,
    end_day_us=None,
    period_mode=None,
):
    ranges = (
        get_last_30_days_ranges(as_of=as_of)
        if period_mode == "last_30_days"
        else get_mtd_and_prev_ranges(
            as_of=as_of,
            start_day=start_day,
            end_day=end_day,
        )
    )

    prev_start = ranges["previous"]["start"]
    prev_end = ranges["previous"]["end"]

    def country_previous_end(country):
        requested = end_day_uk if country == "uk" else end_day_us
        if requested is None or period_mode == "last_30_days":
            return prev_end
        last_day = monthrange(prev_start.year, prev_start.month)[1]
        day = max(prev_start.day, min(int(requested), last_day))
        return date(prev_start.year, prev_start.month, day)

    prev_end_uk = country_previous_end("uk")
    prev_end_us = country_previous_end("us")

    prev_month_name = month_name[prev_start.month].lower()
    prev_year = prev_start.year

    if period_mode == "last_30_days":
        prev_full_start = prev_start
        prev_full_end = prev_end
    else:
        prev_full_start = date(prev_start.year, prev_start.month, 1)
        prev_full_end = date(
            prev_start.year,
            prev_start.month,
            monthrange(prev_start.year, prev_start.month)[1]
        )

    # -------------------------------------------------------------------------
    # SAFE FETCH HELPERS
    # -------------------------------------------------------------------------
    dashboard_totals_by_period = {}

    def safe_fetch_previous_period_data(user_id, country, start_date, end_date):
        try:
            items, daily, dashboard_totals = fetch_previous_period_data(
                user_id,
                country,
                start_date,
                end_date,
                include_dashboard_totals=True,
            )

            dashboard_totals_by_period[(country, start_date, end_date)] = dashboard_totals

            return items or [], daily or []

        except Exception as e:
           return [], []

    def safe_items_to_df(items, country):
        try:
            return _items_to_df(items or [], country)
        except Exception as e:
            return pd.DataFrame()

    def safe_append_total_row(items, country):
        try:
            return _append_total_row(items or [], country)
        except Exception as e:
            return items or []

    def empty_aligned_totals():
        return {
            "total_previous_net_sales": 0,
            "total_previous_profit": 0,
            "total_previous_advertising": 0,
            "total_previous_platform_fees": 0,
            "total_previous_profit_cm2": 0,
            "total_previous_profit_percentage": 0,
            "total_previous_promotional_rebates": 0,
            "total_previous_promotional_rebates_percentage": 0,
            "total_previous_rembursement_fee": 0,
            "total_previous_net_sales_full_month": 0,
        }

    def empty_derived_totals():
        return {
            "quantity": 0,
            "gross_sales": 0,
            "net_sales": 0,
            "profit": 0,
            "tax_and_credits": 0,
            "cogs": 0,
            "advertising_fees": 0,
            "amazon_fees": 0,
            "platform_fees": 0,
            "cm2_profit": 0,
            "promotional_rebates": 0,
            "promotional_rebates_percentage": 0,
            "asp": 0,
            "profit_percentage": 0,
            "cm2_profit_percentage": 0,
        }

    def safe_build_aligned_totals(
        skuwise_items,
        extra_totals,
        total_previous_net_sales_full_month=0,
        total_previous_rembursement_fee_full_month=0,
    ):
        if not skuwise_items:
            return empty_aligned_totals()

        try:
            return _build_aligned_totals(
                skuwise_items,
                extra_totals,
                total_previous_net_sales_full_month=total_previous_net_sales_full_month,
                total_previous_rembursement_fee_full_month=total_previous_rembursement_fee_full_month,
            )
        except Exception as e:
            return empty_aligned_totals()

    def safe_build_derived_totals(skuwise_items, extra_totals):
        if not skuwise_items:
            return empty_derived_totals()

        try:
            return _build_derived_totals_from_skuwise(
                skuwise_items,
                extra_totals,
            )
        except Exception as e:
            return empty_derived_totals()

    # -------------------------------------------------------------------------
    # FETCH PREVIOUS ALIGNED PERIOD SAFELY
    # -------------------------------------------------------------------------
    skuwise_items_uk_raw, uk_daily = safe_fetch_previous_period_data(
        user_id,
        "uk",
        prev_start,
        prev_end_uk,
    )

    skuwise_items_us_raw, us_daily = safe_fetch_previous_period_data(
        user_id,
        "us",
        prev_start,
        prev_end_us,
    )

    # -------------------------------------------------------------------------
    # FETCH PREVIOUS FULL MONTH SAFELY
    # -------------------------------------------------------------------------
    _, uk_daily_full = safe_fetch_previous_period_data(
        user_id,
        "uk",
        prev_full_start,
        prev_full_end,
    )

    _, us_daily_full = safe_fetch_previous_period_data(
        user_id,
        "us",
        prev_full_start,
        prev_full_end,
    )

    uk_df = safe_items_to_df(skuwise_items_uk_raw, "uk")
    us_df = safe_items_to_df(skuwise_items_us_raw, "us")

    available_countries = []
    if not uk_df.empty:
        available_countries.append("uk")
    if not us_df.empty:
        available_countries.append("us")

    conversion_date = prev_end if period_mode == "last_30_days" else prev_start
    uk_to_usd_rate = fetch_conversion_rate(
        country="us",
        year=conversion_date.year,
        month_name=month_name[conversion_date.month].lower(),
        user_currency="gbp",
        selected_currency="usd",
    ) or 1.0

    dashboard_totals = combine_previous_dashboard_totals(
        dashboard_totals_by_period.get(("uk", prev_start, prev_end_uk)),
        dashboard_totals_by_period.get(("us", prev_start, prev_end_us)),
        uk_to_usd_rate,
    )
    dashboard_full_totals = combine_previous_dashboard_totals(
        dashboard_totals_by_period.get(("uk", prev_full_start, prev_full_end)),
        dashboard_totals_by_period.get(("us", prev_full_start, prev_full_end)),
        uk_to_usd_rate,
    )
    for country, totals in dashboard_totals.items():
        totals["total_previous_net_sales_full_month"] = dashboard_full_totals[country]["net_sales"]
        totals["previous_net_reimbursement"] = dashboard_full_totals[country]["previous_net_reimbursement"]

    # -------------------------------------------------------------------------
    # CONVERT UK TO USD SAFELY
    # -------------------------------------------------------------------------
    if not uk_df.empty:
        try:
            uk_df = _convert_uk_to_usd(uk_df, uk_to_usd_rate)
        except Exception as e:
            pass

    if not us_df.empty:
        us_df["currency"] = "USD"

    skuwise_items_uk = (
        uk_df.replace({np.nan: None}).to_dict(orient="records")
        if not uk_df.empty
        else []
    )

    skuwise_items_us = (
        us_df.replace({np.nan: None}).to_dict(orient="records")
        if not us_df.empty
        else []
    )

    # Build global from whichever country exists.
    try:
        skuwise_items_global = _build_global_skuwise(us_df, uk_df)
    except Exception as e:
        skuwise_items_global = []

    skuwise_items_uk = safe_append_total_row(skuwise_items_uk, "uk")
    skuwise_items_us = safe_append_total_row(skuwise_items_us, "us")
    skuwise_items_global = safe_append_total_row(skuwise_items_global, "global")

    # The marketplace drawer compares previous-period profit and ad spend for the same SKU.
    for country, rows, end, usd_rate in (
        ("uk", skuwise_items_uk, prev_end_uk, uk_to_usd_rate),
        ("us", skuwise_items_us, prev_end_us, 1.0),
    ):
        if not rows:
            continue
        ads_by_sku, _ = fetch_adsdaily_sku_mtd_ads(int(user_id), country, prev_start, end)
        for row in rows:
            sku = str(row.get("sku") or "").strip()
            units = _safe_float(row.get("total_quantity", row.get("net_quantity", row.get("quantity"))))
            if not sku or sku.upper() in {"TOTAL", "GRAND_TOTAL"} or not units or row.get("profit") is None:
                continue
            rate = usd_rate if row.get("currency") == "USD" else 1.0
            ads_spend = _safe_float(ads_by_sku.get(sku, {}).get("ads_spend")) * rate
            row["cm2_profit_per_unit"] = round((_safe_float(row["profit"]) - ads_spend) / units, 2)

    # -------------------------------------------------------------------------
    # EXTRA TOTALS SAFELY
    # -------------------------------------------------------------------------
    try:
        uk_extra = _build_extra_totals_single(uk_daily, uk_to_usd_rate)
    except Exception as e:
        uk_extra = {}

    try:
        us_extra = _build_extra_totals_single(us_daily, 1.0)
    except Exception as e:
        us_extra = {}

    try:
        global_extra = _build_extra_totals(uk_daily, us_daily, uk_to_usd_rate)
    except Exception as e:
        global_extra = {}

    try:
        uk_full_totals = totals_from_daily_series(uk_daily_full)
    except Exception as e:
        uk_full_totals = {}

    try:
        us_full_totals = totals_from_daily_series(us_daily_full)
    except Exception as e:
        us_full_totals = {}

    uk_total_previous_net_sales_full_month = (
        float(uk_full_totals.get("net_sales", 0) or 0)
        * float(uk_to_usd_rate)
    )

    us_total_previous_net_sales_full_month = float(
        us_full_totals.get("net_sales", 0) or 0
    )

    global_total_previous_net_sales_full_month = (
        uk_total_previous_net_sales_full_month
        + us_total_previous_net_sales_full_month
    )

    uk_total_previous_rembursement_fee_full_month = (
        sum(_safe_float(r.get("rembursement_fee")) for r in (uk_daily_full or []))
        * float(uk_to_usd_rate)
    )

    us_total_previous_rembursement_fee_full_month = sum(
        _safe_float(r.get("rembursement_fee")) for r in (us_daily_full or [])
    )

    global_total_previous_rembursement_fee_full_month = (
        uk_total_previous_rembursement_fee_full_month
        + us_total_previous_rembursement_fee_full_month
    )

    # -------------------------------------------------------------------------
    # ALIGNED TOTALS
    # -------------------------------------------------------------------------
    aligned_totals_uk = safe_build_aligned_totals(
        skuwise_items_uk,
        uk_extra,
        total_previous_net_sales_full_month=uk_total_previous_net_sales_full_month,
        total_previous_rembursement_fee_full_month=uk_total_previous_rembursement_fee_full_month,
    )

    aligned_totals_us = safe_build_aligned_totals(
        skuwise_items_us,
        us_extra,
        total_previous_net_sales_full_month=us_total_previous_net_sales_full_month,
        total_previous_rembursement_fee_full_month=us_total_previous_rembursement_fee_full_month,
    )

    aligned_totals_global = safe_build_aligned_totals(
        skuwise_items_global,
        global_extra,
        total_previous_net_sales_full_month=global_total_previous_net_sales_full_month,
        total_previous_rembursement_fee_full_month=global_total_previous_rembursement_fee_full_month,
    )

    # -------------------------------------------------------------------------
    # DERIVED TOTALS
    # -------------------------------------------------------------------------
    derived_totals_uk = safe_build_derived_totals(
        skuwise_items_uk,
        uk_extra,
    )

    derived_totals_us = safe_build_derived_totals(
        skuwise_items_us,
        us_extra,
    )

    derived_totals_global = safe_build_derived_totals(
        skuwise_items_global,
        global_extra,
    )

    payload_country = "global" if len(available_countries) > 1 else (
        available_countries[0] if available_countries else "global"
    )

    return {
        "success": True,
        "country": payload_country,
        "requested_country": "global",
        "available_countries": available_countries,
        "message": (
            "Previous GLOBAL data built from UK and US"
            if len(available_countries) > 1
            else (
                f"Previous GLOBAL fallback data built from {available_countries[0].upper()} only"
                if available_countries
                else "No previous UK or US data available"
            )
        ),
        "previous_period": {
            "prev_start": prev_start.isoformat(),
            "prev_end": prev_end.isoformat(),
            "prev_end_uk": prev_end_uk.isoformat(),
            "prev_end_us": prev_end_us.isoformat(),
            "month": prev_month_name,
            "year": prev_year,
        },
        "conversion": {
            "pair": "GBP->USD",
            "rate": float(uk_to_usd_rate),
        },

        "aligned_totals_global": aligned_totals_global,
        "aligned_totals_uk": aligned_totals_uk,
        "aligned_totals_us": aligned_totals_us,

        "derived_totals_global": derived_totals_global,
        "derived_totals_uk": derived_totals_uk,
        "derived_totals_us": derived_totals_us,

        "dashboard_totals_global": dashboard_totals["global"],
        "dashboard_totals_uk": dashboard_totals["uk"],
        "dashboard_totals_us": dashboard_totals["us"],

        "skuwise_items_uk": skuwise_items_uk,
        "skuwise_items_us": skuwise_items_us,
        "skuwise_items_global": skuwise_items_global,

        "uk_daily": uk_daily,
        "us_daily": us_daily,
    }



@live_data_bi_bp.route("/live_mtd_bi/previous_skuwise_global", methods=["GET"])
def previous_skuwise_global():
    import math

    def _json_safe(obj):
        if obj is None:
            return None
        if isinstance(obj, float):
            return obj if math.isfinite(obj) else None
        if isinstance(obj, dict):
            return {k: _json_safe(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [_json_safe(x) for x in obj]
        return obj

    # ---------------- Auth ----------------
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({
            "success": False,
            "error": "Authorization token is missing or invalid"
        }), 401

    token = auth_header.split(" ")[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = int(payload.get("user_id"))
    except jwt.ExpiredSignatureError:
        return jsonify({"success": False, "error": "Token has expired"}), 401
    except jwt.InvalidTokenError:
        return jsonify({"success": False, "error": "Invalid token"}), 401
    except Exception:
        return jsonify({"success": False, "error": "Invalid token payload"}), 401

    # ---------------- Params ----------------
    as_of = request.args.get("as_of")
    start_day = request.args.get("start_day")
    end_day = request.args.get("end_day")
    end_day_uk = request.args.get("end_day_uk")
    end_day_us = request.args.get("end_day_us")

    try:
        start_day = int(start_day) if start_day else None
        end_day = int(end_day) if end_day else None
        end_day_uk = int(end_day_uk) if end_day_uk else None
        end_day_us = int(end_day_us) if end_day_us else None
    except ValueError:
        start_day = None
        end_day = None
        end_day_uk = None
        end_day_us = None

    # ---------------- Shared previous-global builder ----------------
    try:
        payload_out = get_previous_global_data_for_live_bi(
            user_id=user_id,
            as_of=as_of,
            start_day=start_day,
            end_day=end_day,
            end_day_uk=end_day_uk,
            end_day_us=end_day_us,
        )

        payload_out["success"] = True
        payload_out["message"] = "Previous-period global SKU-wise data"

        payload_out["count"] = {
            "uk": len(payload_out.get("skuwise_items_uk", [])),
            "us": len(payload_out.get("skuwise_items_us", [])),
            "global": len(payload_out.get("skuwise_items_global", [])),
        }

        return jsonify(_json_safe(payload_out)), 200

    except Exception as e:
        return jsonify({
            "success": False,
            "error": "Failed to read previous period UK/US data",
            "details": str(e),
        }), 500
