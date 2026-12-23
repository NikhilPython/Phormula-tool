"""Backend-owned calculations for the financial dashboard KPI cards.

The React clients should only format these values.  Keeping the calculations
here also gives monthly, quarterly, and yearly responses one stable contract.
"""

from __future__ import annotations

import math
import re
from typing import Any, Iterable, Mapping, MutableMapping

from sqlalchemy import inspect, text


PER_UNIT_COLUMNS = (
    "marketplace_fees_per_unit",
    "cost_of_ads_per_unit",
    "gross_sales_per_unit",
    "net_sales_per_unit",
    "others_per_unit",
    "cash_generated_per_unit",
    "net_reimbursement_per_unit",
)

PNL_WHOLE_VALUE_DELTA_KEYS = frozenset({
    "units",
    "gross_sales",
    "net_sales",
    "marketplace_fees",
    "cost_of_ads",
    "cm2_profit",
    "promotions",
})

CASHFLOW_WHOLE_VALUE_DELTA_KEYS = frozenset({
    "units",
    "gross_sales",
    "net_sales",
    "promotions",
    "marketplace_fees",
    "others",
    "cash_generated",
    "net_reimbursement",
})


def dashboard_number(value: Any) -> float:
    """Return a finite number rounded to the precision used by the cards."""
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    return round(number, 2) if math.isfinite(number) else 0.0


def dashboard_delta(current: Any, previous: Any) -> float:
    current_value = dashboard_number(current)
    previous_value = dashboard_number(previous)
    if previous_value == 0:
        return 0.0
    return dashboard_number(
        ((current_value - previous_value) / abs(previous_value)) * 100
    )


def calculate_card_delta(
    current: Any,
    previous: Any,
    mode: str = "percentage_change",
    basis: Any = None,
    completion_percentage: Any = None,
    round_inputs: bool = False,
) -> float | None:
    """Calculate a UI card delta without requiring React-side arithmetic.

    ``percentage_change`` preserves the dashboard's historical behavior of
    returning no delta when the comparison value is zero. ``difference`` is
    used by percentage-point cards. ``basis_percentage`` expresses the
    current/previous gap as a percentage of an explicit target or other basis.
    ``target_trend`` compares target achievement with period completion.
    ``round_inputs`` keeps a delta aligned with whole-number card amounts.
    """
    current_value = _number(current)
    previous_value = _number(previous)
    if round_inputs:
        # Match JavaScript Math.round, which is used by the card formatter.
        current_value = float(math.floor(current_value + 0.5))
        previous_value = float(math.floor(previous_value + 0.5))

    if mode == "difference":
        return dashboard_number(current_value - previous_value)

    if mode == "basis_percentage":
        basis_value = abs(_number(basis))
        if basis_value == 0:
            return 0.0
        return dashboard_number(
            ((current_value - previous_value) / basis_value) * 100
        )

    if mode == "target_trend":
        basis_value = abs(_number(basis))
        if basis_value == 0:
            return 0.0
        return dashboard_number(
            (current_value / basis_value * 100) - _number(completion_percentage)
        )

    if mode != "percentage_change":
        raise ValueError(f"Unsupported card delta mode: {mode}")

    if previous_value == 0:
        return None

    return dashboard_number(
        ((current_value - previous_value) / abs(previous_value)) * 100
    )


def _display_card_delta(
    current: Any,
    previous: Any,
    *,
    round_inputs: bool = False,
) -> float:
    """Return a delta that matches the values rendered on a metric card."""
    delta = calculate_card_delta(
        current,
        previous,
        round_inputs=round_inputs,
    )
    # Keep the existing API contract for periods without comparison data.
    return 0.0 if delta is None else delta


def _number(value: Any) -> float:
    try:
        number = float(value or 0)
    except (TypeError, ValueError):
        return 0.0
    return number if math.isfinite(number) else 0.0


def _first(source: Mapping[str, Any], *keys: str) -> float:
    for key in keys:
        value = source.get(key)
        if value not in (None, ""):
            return _number(value)
    return 0.0


def _first_non_zero(source: Mapping[str, Any], *keys: str) -> float:
    fallback = 0.0
    for key in keys:
        value = source.get(key)
        if value in (None, ""):
            continue
        number = _number(value)
        fallback = number
        if number != 0:
            return number
    return fallback


def calculate_amazon_fees_total(
    source: Mapping[str, Any], *, absolute_inventory: bool = False,
) -> float:
    """Combine fee components, preserving signs and rounding only the result.

    Live MTD uses amazon_fees and exposes inventory costs as disposal/loss
    components; stored SKU reports expose the combined inventory field.
    MTD's displayed-fee total adds the inventory magnitude, even when net
    reimbursements exceed disposal costs. Other report totals retain signs.
    """
    inventory = source.get("inventory_charges_and_reimbursement")
    if inventory in (None, ""):
        inventory = abs(_number(source.get("fba_disposal"))) - abs(
            _number(source.get("lost_total"))
        )
    inventory = _number(inventory)
    if absolute_inventory:
        inventory = abs(inventory)
    return dashboard_number(
        _first(source, "amazon_fee", "amazon_fees")
        + _first(source, "shipping_charges")
        + _first(source, "storage_fee")
        + _number(inventory)
        + _first(source, "platform_management_fees", "platform_managment_fees")
        - _first(source, "other_adjustment")
    )


def _units(source: Mapping[str, Any]) -> float:
    return _first(source, "total_quantity", "quantity_total", "quantity", "net_quantity")


def _ads(source: Mapping[str, Any]) -> float:
    return abs(_first_non_zero(
        source,
        "total_advertising_cost",
        "advertising_total_final",
        "total_ads",
        "advertising_fees",
        "advertising_total",
        "ads_spend",
    ))


def _tacos_ad_cost(source: Mapping[str, Any]) -> float:
    """Total advertising cost for TACoS: Ads Spend + Cost of Advertisement bucket."""
    explicit_total = abs(_first(source, "total_advertising_cost"))
    if explicit_total:
        return explicit_total

    composed = calculate_pnl_total_advertising_cost(source)
    if composed != 0:
        return abs(composed)

    return abs(_first_non_zero(
        source,
        "advertising_total_final",
        "advertising_total",
        "total_ads",
        "total_current_advertising",
        "total_previous_advertising",
        "ads_spend",
    ))


def calculate_pnl_cost_of_advertisement(source: Mapping[str, Any]) -> float:
    """Return the separate visibility ads and deals cost bucket."""
    visible_ads = abs(_first_non_zero(source, "brand_spend", "visible_ads"))
    deals = abs(_first(source, "dealsvouchar_ads", "dealsvoucher_ads", "dealvouchars_ads"))
    return visible_ads + deals


def calculate_pnl_total_advertising_cost(source: Mapping[str, Any]) -> float:
    """Return Ads Spend plus the separate Cost of Advertisement bucket."""
    explicit_total = abs(_first(source, "total_advertising_cost"))
    if explicit_total:
        return explicit_total

    # Older reports explicitly have zero SKU ad spend: their advertising_total
    # already represents the separate visibility/deals bucket. Falling back to
    # it when ads_spend is zero charges that same expense a second time.
    ads_spend = abs(
        _first(source, "ads_spend")
        if source.get("ads_spend") not in (None, "")
        else _first_non_zero(source, "advertising_total")
    )
    visibility_cost = calculate_pnl_cost_of_advertisement(source)
    has_campaign_spend = any(
        abs(_first(source, key)) > 0
        for key in ("product_spend", "display_spend", "brand_spend")
    )
    # Legacy monthly reports put the entire visibility/deals expense in
    # ads_spend as well. Recognize that duplicate by amounts, not month names.
    if (
        not has_campaign_spend
        and abs(_first(source, "visible_ads")) > 0
        and math.isclose(ads_spend, visibility_cost, rel_tol=0, abs_tol=0.01)
    ):
        return visibility_cost
    combined = ads_spend + visibility_cost
    if combined:
        return combined

    return abs(_first_non_zero(
        source,
        "advertising_total_final",
        "advertising_total",
        "total_ads",
        "total_current_advertising",
        "total_previous_advertising",
        "ads_spend",
    ))


def calculate_pnl_tacos(source: Mapping[str, Any]) -> float:
    """Calculate period TACoS from full-precision ad costs and net sales."""
    net_sales = _first(source, "net_sales", "total_sales")
    return _tacos_ad_cost(source) / net_sales * 100 if net_sales else 0.0


def find_total_row(rows: Iterable[Mapping[str, Any]] | None) -> MutableMapping[str, Any]:
    materialized = list(rows or [])
    for row in reversed(materialized):
        sku = str(row.get("sku") or "").strip().lower()
        name = str(row.get("product_name") or "").strip().lower()
        if sku in {"total", "totals", "grand_total"} or name in {
            "total", "totals", "grand total"
        }:
            return row  # type: ignore[return-value]
    return materialized[-1] if materialized else {}


def add_per_unit_fields(rows: Iterable[MutableMapping[str, Any]] | None):
    """Add the persisted/displayed per-unit values to each response row."""
    materialized = list(rows or [])
    for row in materialized:
        row["Amazon_fees_total"] = calculate_amazon_fees_total(row)
        if row.get("amazon_fee_percentage") is None:
            set_amazon_fee_percentage(row)
        units = _units(row)
        marketplace_fees = abs(_first_non_zero(row, "amazon_fee", "amazon_fees"))
        cost_of_ads = _ads(row)
        gross_sales = _first(row, "gross_sales", "product_sales")
        net_sales = _first(row, "net_sales")
        others = abs(_first_non_zero(row, "platform_fee", "otherwplatform"))
        cash_generated = _first(row, "cashflow", "cash_generated")
        if cash_generated == 0:
            cash_generated = _first(row, "cost_of_unit_sold", "cogs") + _first(
                row, "cm2_profit"
            )
        reimbursement = abs(_first_non_zero(
            row, "rembursement_fee", "reimbursement_fee", "current_net_reimbursement"
        ))

        row["marketplace_fees_per_unit"] = dashboard_number(
            marketplace_fees / units if units else 0
        )
        row["cost_of_ads_per_unit"] = dashboard_number(
            cost_of_ads / units if units else 0
        )
        row["gross_sales_per_unit"] = dashboard_number(
            gross_sales / units if units else 0
        )
        row["net_sales_per_unit"] = dashboard_number(
            net_sales / units if units else 0
        )
        row["others_per_unit"] = dashboard_number(others / units if units else 0)
        row["cash_generated_per_unit"] = dashboard_number(
            cash_generated / units if units else 0
        )
        row["net_reimbursement_per_unit"] = dashboard_number(
            reimbursement / units if units else 0
        )
    return materialized


def _period_values(source: Mapping[str, Any]) -> dict[str, float]:
    units = _units(source)
    gross_sales = _first(source, "gross_sales", "product_sales")
    net_sales = _first(source, "net_sales", "total_sales")
    marketplace_fees = abs(_first_non_zero(source, "amazon_fee", "amazon_fees"))
    cost_of_ads = _ads(source)
    cm2_profit = _first(
        source, "total_cm2_profit", "cm2_profit_total", "cm2_profit"
    )
    promotions = abs(_first(source, "promotional_rebates", "promotions"))

    # These two percentages are intentionally read from the data source.  They
    # are already produced by the financial processing pipeline and must not be
    # re-derived from rounded card amounts.
    cm2_margin_pct = _first(
        source, "total_cm2_margins", "cm2_margins", "cm2_profit_percentage"
    )
    promotions_pct = abs(_first(
        source, "promotional_rebates_percentage", "promotions_pct"
    ))

    asp = _first(source, "asp")
    if asp == 0 and units:
        asp = net_sales / units

    # Stored monthly percentages may have been summed by older yearly rollups.
    # Always use the same period ad costs and net sales as the adjacent cards.
    tacos_pct = calculate_pnl_tacos(source)

    return {
        "units": dashboard_number(units),
        "asp": dashboard_number(asp),
        "gross_sales": dashboard_number(gross_sales),
        "gross_sales_per_unit": dashboard_number(
            _first(source, "gross_sales_per_unit") or (gross_sales / units if units else 0)
        ),
        "net_sales": dashboard_number(net_sales),
        "net_sales_per_unit": dashboard_number(
            _first(source, "net_sales_per_unit") or (net_sales / units if units else 0)
        ),
        "marketplace_fees": dashboard_number(marketplace_fees),
        "Amazon_fees_total": calculate_amazon_fees_total(source),
        "marketplace_fees_per_unit": dashboard_number(
            _first(source, "marketplace_fees_per_unit")
            or (marketplace_fees / units if units else 0)
        ),
        "cost_of_ads": dashboard_number(cost_of_ads),
        "cost_of_ads_per_unit": dashboard_number(
            _first(source, "cost_of_ads_per_unit") or (cost_of_ads / units if units else 0)
        ),
        "tacos_pct": dashboard_number(tacos_pct),
        "cm2_profit": dashboard_number(cm2_profit),
        "cm2_margin_pct": dashboard_number(cm2_margin_pct),
        "promotions": dashboard_number(promotions),
        "promotions_pct": dashboard_number(promotions_pct),
    }


def build_pnl_card_metrics(
    current_rows: Iterable[Mapping[str, Any]] | None,
    previous_rows: Iterable[Mapping[str, Any]] | None = None,
):
    current = _period_values(find_total_row(current_rows))
    previous = _period_values(find_total_row(previous_rows))
    return {
        "current": current,
        "previous": previous,
        "deltas": {
            key: _display_card_delta(
                current[key],
                previous[key],
                round_inputs=key in PNL_WHOLE_VALUE_DELTA_KEYS,
            )
            for key in current
        },
    }


def _cashflow_values(source: Mapping[str, Any]) -> dict[str, float]:
    units = _units(source)
    gross_sales = _first(source, "gross_sales")
    net_sales = _first(source, "net_sales")
    promotions = abs(_first(source, "promotional_rebates", "promotions"))
    marketplace_fees = abs(_first(source, "amazon_fee", "marketplace_fees"))
    others = abs(_first(source, "otherwplatform", "platform_fee", "others"))
    cash_generated = _first(source, "cashflow", "cash_generated")
    reimbursement = abs(_first(
        source, "rembursement_fee", "net_reimbursement", "current_net_reimbursement"
    ))
    promotions_pct = abs(_first(
        source,
        "promotional_rebates_percentage",
        "promotions_percentage",
        "promotions_pct",
    ))
    if promotions_pct == 0 and net_sales:
        promotions_pct = promotions / abs(net_sales) * 100

    def per_unit(field: str, amount: float) -> float:
        return dashboard_number(
            _first(source, field) or (amount / units if units else 0)
        )

    return {
        "units": dashboard_number(units),
        "gross_sales": dashboard_number(gross_sales),
        "gross_sales_per_unit": per_unit("gross_sales_per_unit", gross_sales),
        "net_sales": dashboard_number(net_sales),
        "net_sales_per_unit": per_unit("net_sales_per_unit", net_sales),
        "promotions": dashboard_number(promotions),
        "promotions_pct": dashboard_number(promotions_pct),
        "marketplace_fees": dashboard_number(marketplace_fees),
        "marketplace_fees_per_unit": per_unit(
            "marketplace_fees_per_unit", marketplace_fees
        ),
        "others": dashboard_number(others),
        "others_per_unit": per_unit("others_per_unit", others),
        "cash_generated": dashboard_number(cash_generated),
        "cash_generated_per_unit": per_unit(
            "cash_generated_per_unit", cash_generated
        ),
        "net_reimbursement": dashboard_number(reimbursement),
        "net_reimbursement_per_unit": per_unit(
            "net_reimbursement_per_unit", reimbursement
        ),
    }


def add_cashflow_summary_fields(summary: MutableMapping[str, Any] | None):
    if summary is None:
        return summary
    values = _cashflow_values(summary)
    summary.update({
        key: value
        for key, value in values.items()
        if key.endswith("_per_unit") or key == "promotions_pct"
    })
    return summary


def build_cashflow_card_metrics(
    current_summary: Mapping[str, Any] | None,
    previous_summary: Mapping[str, Any] | None = None,
):
    current = _cashflow_values(current_summary or {})
    previous = _cashflow_values(previous_summary or {})
    return {
        "current": current,
        "previous": previous,
        "deltas": {
            key: _display_card_delta(
                current[key],
                previous[key],
                round_inputs=key in CASHFLOW_WHOLE_VALUE_DELTA_KEYS,
            )
            for key in current
        },
    }


def persist_per_unit_fields(engine, table_name: str, rows: Iterable[Mapping[str, Any]] | None):
    """Add/update decimal per-unit columns on a generated metric table.

    Generated table names are internal, but validate them before interpolating
    because PostgreSQL cannot bind identifiers.
    """
    if not table_name or not re.fullmatch(r"[A-Za-z0-9_]+", table_name):
        raise ValueError("Unsafe dashboard table name")

    materialized = list(rows or [])
    if not materialized:
        return

    existing_columns = {
        column["name"]
        for column in inspect(engine).get_columns(table_name, schema="public")
    }

    quoted_table = f'public."{table_name}"'
    with engine.begin() as conn:
        for column in PER_UNIT_COLUMNS:
            if column in existing_columns:
                continue
            conn.execute(text(
                f'ALTER TABLE {quoted_table} '
                f'ADD COLUMN IF NOT EXISTS "{column}" NUMERIC(18, 2)'
            ))

        key_columns = (
            ["id"]
            if "id" in existing_columns
            else [column for column in ("sku", "product_name") if column in existing_columns]
        )
        if not key_columns:
            return

        update_sql = text(
            f'UPDATE {quoted_table} SET '
            + ", ".join(f'"{column}" = :{column}' for column in PER_UNIT_COLUMNS)
            + " WHERE "
            + " AND ".join(
                f'"{column}" IS NOT DISTINCT FROM :key_{column}'
                for column in key_columns
            )
        )
        params = []
        for row in materialized:
            if not any(row.get(column) is not None for column in key_columns):
                continue
            params.append({
                **{f"key_{column}": row.get(column) for column in key_columns},
                **{column: dashboard_number(row.get(column)) for column in PER_UNIT_COLUMNS},
            })
        if params:
            conn.execute(update_sql, params)


# Amazon Fees percentage for persisted SKU reports and Formula Update.

def _finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def amazon_fee_amount(row):
    """Prefer the actual report amazon_fee; live reports have fee aliases."""
    fees = _finite(row.get("amazon_fee"))
    if fees not in (None, 0):
        return abs(fees)

    for key in ("amazon_fees", "marketplace_fees"):
        fees = _finite(row.get(key))
        if fees not in (None, 0):
            return abs(fees)

    return abs(_finite(row.get("selling_fees")) or 0) + abs(
        _finite(row.get("fba_fees")) or 0
    )


def amazon_fee_percentage(row):
    fees = amazon_fee_amount(row)
    sales = _finite(row.get("net_sales"))
    if sales is None:
        sales = _finite(row.get("Net Sales"))
    result = fees / sales * 100 if sales else 0.0
    return result if math.isfinite(result) else 0.0


def set_amazon_fee_percentage(row):
    row["amazon_fee_percentage"] = amazon_fee_percentage(row)
    return row


def with_amazon_fee_percentage(frame):
    """Calculate on final amounts, after any grouping or totals."""
    import pandas as pd

    frame["amazon_fee_percentage"] = pd.Series(
        [amazon_fee_percentage(row) for row in frame.to_dict("records")],
        index=frame.index, dtype="float64",
    )
    return frame


_MONTHS = (
    "january", "february", "march", "april", "may", "june",
    "july", "august", "september", "october", "november", "december",
)
_PERIOD_TABLE = re.compile(
    r"^(?P<kind>skuwisemonthly|nse|skuwiseyearly|quarter[1-4])_"
    r"(?P<user_id>\d+)_(?P<country>[a-z][a-z0-9_]*?)_"
    r"(?P<month>" + "|".join(_MONTHS) + r")?(?P<year>\d{4})(?:_table)?$",
    re.IGNORECASE,
)
_ROLLING_TABLE = re.compile(
    r"^skuwisemonthly(?P<currency>ind|can|gbp)?_(?P<user_id>\d+)"
    r"(?:_(?P<country>[a-z][a-z0-9_]*))?$", re.IGNORECASE,
)


def _fee_backfill_scope(table, columns, user_ids, country, year, month):
    """Select report tables and scope shared monthly tables to requested periods."""
    match = _PERIOD_TABLE.fullmatch(table)
    rolling = match is None
    match = match or _ROLLING_TABLE.fullmatch(table)
    if not match or int(match["user_id"]) not in user_ids:
        return None
    table_country = (match["country"] or "").lower()
    country = (country or "").lower()
    if country:
        # Preserve existing Global dependencies and per-country currency variants.
        matches_country = table_country == country or table_country.startswith(country + "_")
        if country in ("uk", "us") and table_country.startswith("global"):
            matches_country = True
        if not matches_country:
            return None

    filters, params = [], {}
    if rolling:
        if year is not None:
            if "year" not in columns:
                return None
            filters.append('CAST("year" AS text) = :year')
            params["year"] = str(year)
        if month is not None:
            if "month" not in columns:
                return None
            filters.append('lower(CAST("month" AS text)) IN (:month_name, :month_number, :month_padded)')
            params.update(month_name=_MONTHS[month - 1], month_number=str(month), month_padded=f"{month:02d}")
    else:
        if year is not None and int(match["year"]) != year:
            return None
        if month is not None:
            if match["month"] and match["month"].lower() != _MONTHS[month - 1]:
                return None
            kind = match["kind"].lower()
            if kind.startswith("quarter") and int(kind[-1]) != (month - 1) // 3 + 1:
                return None
    return filters, params


def backfill_amazon_fee_percentages(engine, user_ids, country=None, year=None, month=None):
    """Add/update the persisted ratio in existing reports; each table is atomic."""
    from sqlalchemy import text

    with engine.connect() as conn:
        metadata = conn.execute(text("""
            SELECT c.table_name, c.column_name
            FROM information_schema.columns c
            JOIN information_schema.tables t
              ON c.table_schema = t.table_schema AND c.table_name = t.table_name
            WHERE c.table_schema = 'public' AND t.table_type = 'BASE TABLE'
              AND c.table_name ~* '^(skuwisemonthly|skuwiseyearly_|quarter[1-4]_|nse_)'
        """))
        tables = {}
        for table, column in metadata:
            tables.setdefault(table, set()).add(column)

    fee_columns = {"amazon_fee", "amazon_fees", "marketplace_fees", "selling_fees", "fba_fees"}
    user_ids = set(user_ids)
    results = []
    quote = engine.dialect.identifier_preparer.quote_identifier
    for table, columns in sorted(tables.items()):
        if not {"sku", "net_sales"}.issubset(columns) or not fee_columns.intersection(columns):
            continue
        scope = _fee_backfill_scope(table, columns, user_ids, country, year, month)
        if scope is None:
            continue
        filters, params = scope
        qualified_table = f'{quote("public")}.{quote(table)}'

        def numeric(column):
            if column not in columns:
                return "NULL::double precision"
            identifier = quote(column)
            return (f"CASE WHEN {identifier}::text IN ('NaN', 'Infinity', '-Infinity') "
                    f"THEN NULL ELSE {identifier}::double precision END")

        fees = [f"abs({numeric('amazon_fee')})"]
        for alias in ("amazon_fees", "marketplace_fees"):
            fees.append(f"NULLIF(abs({numeric(alias)}), 0)")
        fees.append(f"(COALESCE(abs({numeric('selling_fees')}), 0) + COALESCE(abs({numeric('fba_fees')}), 0))")
        ratio = f"COALESCE(COALESCE({', '.join(fees)}) / NULLIF(({numeric('net_sales')}), 0) * 100, 0)"
        conditions = [*filters, f'"amazon_fee_percentage" IS DISTINCT FROM ({ratio})']
        try:
            with engine.begin() as conn:
                if "amazon_fee_percentage" not in columns:
                    conn.execute(text(f'ALTER TABLE {qualified_table} ADD COLUMN IF NOT EXISTS "amazon_fee_percentage" DOUBLE PRECISION'))
                updated = conn.execute(text(
                    f'UPDATE {qualified_table} SET "amazon_fee_percentage" = {ratio} '
                    f'WHERE {" AND ".join(conditions)}'
                ), params)
                row_count = updated.rowcount
            results.append({"table": table, "success": True, "rows_updated": row_count})
        except Exception as exc:
            results.append({"table": table, "success": False, "error": str(exc)})

    return {
        "attempted": len(results),
        "success_count": sum(item["success"] for item in results),
        "failed_count": sum(not item["success"] for item in results),
        "results": results,
    }
