"""Currency conversion for UK financial rows in the global Live BI response."""

import math
from calendar import month_name


UK_SKU_MONEY_COLUMNS = (
    "product_sales",
    "shipment_sales",
    "refund_sales",
    "gross_sales",
    "net_sales",
    "profit",
    "cogs",
    "ads_spend",
    "ads_spend_raw",
    "ads_sale_amount",
    "sp_ads_sales",
    "sd_ads_sales",
    "sb_ads_sales",
    "product_spend",
    "display_spend",
    "brand_spend",
    "total_ads",
    "advertising",
    "platform_fee",
    "cm2_profit",
    "unit_wise_profitability",
    "cm1_profit_per_unit",
    "cm2_profit_per_unit",
    "total_cm2_profit",
    "marketplace_fees",
    "amazon_fees",
    "tax",
    "credits",
    "net_taxes",
    "net_credits",
    "other_transactions",
    "customs_fee",
    "advertising_fees",
    "dealsvouchar_ads",
    "fba_disposal",
    "gift_wrap_credits",
    "giftwrap_credits_tax",
    "lost_total",
    "marketplace_facilitator_tax",
    "misc_transaction",
    "other",
    "other_adjustment",
    "placement_fee",
    "platform_fee_inventory_storage",
    "platform_management_fees",
    "platformfeenew",
    "postage_credits",
    "product_sales_tax",
    "promotional_rebates_tax",
    "shipment_fees",
    "shipping_charges",
    "shipping_credits_tax",
    "short_term_storage_fee",
    "long_term_storage_fee",
    "awd_storage_fee",
    "storage_fee",
    "selling_fees",
    "fba_fees",
    "promotional_rebates",
    "promotional_rebates_tax",
    "tax_and_credits",
    "asp",
)


UK_FINANCIAL_MONEY_FIELDS = set(UK_SKU_MONEY_COLUMNS) | {
    "gross_sales_per_unit", "net_sales_per_unit", "marketplace_fees_per_unit",
    "cost_of_ads_per_unit", "others_per_unit", "cash_generated_per_unit",
    "net_reimbursement_per_unit", "net_sales_delta", "previous_net_sales",
    "advertising_total", "advertising_total_final", "cost_of_advertisement",
    "total_advertising_cost", "cm1_profit", "other_transaction_fees",
    "misc_transactions", "current_net_reimbursement", "net_reimbursement",
    "previous_net_reimbursement", "debt_payment", "disbursement",
    "placement_fees", "customs_fees", "storage_fees", "platform_fee_new",
    "platform_fees", "cash_generated", "others",
    "cost_of_unit_sold", "amazon_fee", "tex_and_credits", "taxncredit",
    "cm2_profit_total", "visible_ads", "rembursement_fee",
    "net_reimbursement_total", "inventory_charges_and_reimbursement",
    "platform_managment_fees", "dealsvoucher_ads", "dealvouchars_ads",
    "ASP", "average_selling_price", "avg_selling_price",
    "net_sales_tax_and_credits",
}


def convert_uk_financial_values_to_usd(values, conversion):
    """Convert money once; retain identifiers, units, percentages and ratios."""
    result = dict(values)
    try:
        rate = float((conversion or {}).get("rate") or 0)
    except (TypeError, ValueError):
        return result
    if result.get("currency") == "USD" or not math.isfinite(rate) or rate <= 0:
        return result
    for field in UK_FINANCIAL_MONEY_FIELDS:
        if result.get(field) is not None:
            result[field] = float(result[field] or 0) * rate
    result["currency"] = "USD"
    return result


def uk_period_conversion(month, year, engine):
    """Use the same stored monthly GBP/USD rate as the Live BI response."""
    from sqlalchemy import text

    token = str(month).strip().lower()
    name = next(
        (name.lower() for index, name in enumerate(month_name)
         if index and token in {str(index), name.lower(), name[:3].lower()}),
        None,
    )
    if name is None:
        raise ValueError(f"Invalid conversion month: {month}")
    with engine.connect() as connection:
        rate = connection.execute(text("""
            SELECT conversion_rate FROM public.currency_conversion
            WHERE lower(country) = 'us'
              AND lower(user_currency) = 'gbp'
              AND lower(selected_currency) = 'usd'
              AND lower(month) = :month AND year = :year
            ORDER BY id DESC LIMIT 1
        """), {"month": name, "year": int(year)}).scalar()
    return {
        "from": "GBP", "to": "USD", "month": name, "year": int(year),
        "rate": float(rate or 1.0),
    }


def convert_uk_last30_response_to_usd(payload):
    """Convert UK current/comparison display rows using their response rates."""
    for period, rows_key, totals_key in (
        ("current", "skuwise_items_uk", "last30_totals_uk"),
        ("previous", "previous_skuwise_items_uk", "previous_last30_totals_uk"),
    ):
        conversion = (payload.get("conversion") or {}).get(period) or {}
        try:
            rate = float(conversion.get("rate") or 0)
        except (TypeError, ValueError):
            continue
        if not math.isfinite(rate) or rate <= 0:
            # Retain native GBP values when no usable rate was supplied.
            continue
        payload[rows_key] = [convert_uk_financial_values_to_usd(row, conversion) for row in payload.get(rows_key, [])]
        if totals_key in payload:
            payload[totals_key] = convert_uk_financial_values_to_usd(payload[totals_key], conversion)

