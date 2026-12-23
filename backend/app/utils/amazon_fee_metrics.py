"""Canonical Amazon Fees / Net Sales percentage for persisted SKU reports."""

import math
import re
import pandas as pd


def _finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (TypeError, ValueError):
        return None


def amazon_fee_amount(row):
    """Prefer the actual report amazon_fee; live reports have fee aliases."""
    fees = _finite(row.get("amazon_fee"))
    if fees is None:
        for key in ("amazon_fees", "marketplace_fees"):
            fees = _finite(row.get(key))
            if fees:
                return abs(fees)
        fees = abs(_finite(row.get("selling_fees")) or 0) + abs(_finite(row.get("fba_fees")) or 0)
    return abs(fees)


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
