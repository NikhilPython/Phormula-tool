"""Read-only period comparison for the SKU table. No database dependencies."""
from calendar import month_abbr, month_name
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import re

PERIOD_TYPES = {
    "month": "Month", "last6": "Last 6 Months", "last12": "Last 12 Months",
    "quarter": "Quarter", "year": "Yearly",
    "avg6": "Last 6 Months Avg.", "avg12": "Last 12 Months Avg.",
}
METRICS = (
    ("units", "Units", "units"), ("asp", "ASP", "decimal"),
    ("sales", "Sales", "money"), ("promotions_pct", "Promotions %", "percent"),
    ("cogs", "COGS", "money"), ("fees", "Amazon Fees", "money"),
    ("other", "Other Transactions", "money"), ("cm1", "CM1 Profit", "money"),
    ("ads", "Ads Spend", "money"), ("acos", "ACoS %", "percent"),
    ("cm2", "CM2 Profit", "money"),
)
_EXCLUDED = {"", "-", "total", "grand total", "grand_total", "others", "nan", "none"}
_MONTH_NAMES = {name.lower(): i for i, name in enumerate(month_name) if i}
_SIGNED = {"cm1", "cm2", "other"}
_NORMALIZE_TO_NET_SALES_100 = {
    "units_sold", "returns", "units", "sales", "gross_sales", "refund_sales",
    "promotions", "tax_and_credits", "cogs", "fees", "other", "cm1", "ads", "cm2",
    "selling_fees", "fba_fees", "net_taxes", "net_credits", "misc_transaction",
    "product_spend", "display_spend",
}


def shift_month(key, offset):
    year, month = map(int, key.split("-"))
    absolute = year * 12 + month - 1 + offset
    y, m = divmod(absolute, 12)
    return f"{y:04d}-{m + 1:02d}"


def short_month(key):
    y, m = map(int, key.split("-"))
    return f"{month_abbr[m]}'{str(y)[-2:]}"


def latest_completed_month(today=None):
    today = today or date.today()
    return shift_month(f"{today.year:04d}-{today.month:02d}", -1)


def default_anchor(month, year, maximum):
    m = _MONTH_NAMES.get(str(month or "").lower())
    if m is not None and re.fullmatch(r"\d{4}", str(year or "")):
        key = f"{int(year):04d}-{m:02d}"
        if key >= "1901-01":
            return min(key, maximum)
    return maximum


def make_period(kind, anchor, maximum):
    if kind not in PERIOD_TYPES:
        raise ValueError("Invalid period type")

    if kind in {"last6", "last12", "avg6", "avg12"}:
        anchor = maximum

    if (
        not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", anchor or "")
        or not "1901-01" <= anchor <= maximum
    ):
        raise ValueError("Select a valid completed month")

    year, month = map(int, anchor.split("-"))
    max_year, max_month = map(int, maximum.split("-"))

    if kind == "quarter":
        start = (month - 1) // 3 * 3 + 1
        end = start + 2

        # Exclude future months from the current incomplete quarter.
        if year == max_year:
            end = min(end, max_month)

        months = [
            f"{year:04d}-{m:02d}"
            for m in range(start, end + 1)
        ]

        label = f"Q{(month - 1) // 3 + 1} {year}"
        hint = "Calendar quarter containing selected month"

    elif kind == "year":
        # Include only completed months in the current year.
        end = max_month if year == max_year else 12

        months = [
            f"{year:04d}-{m:02d}"
            for m in range(1, end + 1)
        ]

        label = str(year)
        hint = "Calendar year containing selected month"

    else:
        count = (
            6 if kind in {"last6", "avg6"}
            else 12 if kind in {"last12", "avg12"}
            else 1
        )

        months = [
            shift_month(anchor, i - count + 1)
            for i in range(count)
        ]

        label = (
            short_month(anchor)
            if count == 1
            else f"{'Avg. ' if kind.startswith('avg') else ''}"
                 f"{short_month(months[0])} – {short_month(months[-1])}"
        )

        hint = (
            "Selected month" if count == 1
            else "Latest completed months"
            if kind in {"last6", "last12", "avg6", "avg12"}
            else "Ending in selected month"
        )

    return {
        "type": kind,
        "anchor": anchor,
        "label": label,
        "hint": hint,
        "months": months,
    }

def sku_identity(row, global_market):
    product = str(row.get("product_name") or "").strip()
    sku = str(row.get("sku") or "").strip()
    if product and product.lower() in _EXCLUDED:
        return ""
    if global_market:
        return "" if product.lower() in _EXCLUDED else f"product:{product}"
    return "" if sku.lower() in _EXCLUDED else f"sku:{sku}"


def number(*values):
    for value in values:
        if value is None or isinstance(value, bool) or value == "":
            continue
        try:
            n = Decimal(str(value).replace(",", ""))
            if n.is_finite():
                return n
        except (InvalidOperation, ValueError, TypeError):
            continue
    return None


def first_nonzero(*values):
    nums = [n for n in map(number, values) if n is not None]
    return next((n for n in nums if n != 0), nums[0] if nums else None)


def ratio(numerator, denominator, multiplier=1):
    if numerator is None or denominator is None:
        return None
    return numerator / denominator * multiplier if denominator else Decimal(0)


def field(row, *keys):
    return number(*(row.get(k) for k in keys))


def extract(row):
    units = field(row, "total_quantity", "net_quantity", "net_units_sold")
    sales = field(row, "net_sales")
    promotions = field(row, "promotional_rebates")
    promotions = abs(promotions) if promotions is not None else None
    ads = number(*(row.get(k) for k in (
        "ads_spend", "advertising_fees", "total_ads", "total_advertising_cost", "advertising_total_final",
        "advertising_total")))
    asp = field(row, "asp", "ASP")
    promotions_pct = field(row, "promotional_rebates_percentage")
    acos = field(row, "acos")
    fees = field(row, "amazon_fee", "amazon_fees", "marketplace_fees")
    cm1 = field(row, "profit", "cm1_profit")
    cm2 = field(row, "cm2_profit")
    other = first_nonzero(
        row.get("other_transaction_fees"), row.get("other_transactions"), row.get("other")
    )
    return {
        "units": units, "sales": sales, "promotions": promotions, "ads": ads,
        "asp": asp if asp is not None else ratio(sales, units),
        "promotions_pct": promotions_pct if promotions_pct is not None else ratio(promotions, sales, 100),
        "cogs": field(row, "cost_of_unit_sold", "cogs"), "fees": fees, "other": other,
        "cm1": cm1, "acos": acos if acos is not None else ratio(ads, sales, 100), "cm2": cm2,
        "units_sold": field(row, "quantity", "units_sold"),
        "returns": field(row, "return_quantity", "refund_quantity"),
        "gross_sales": field(row, "gross_sales"),
        "refund_sales": field(row, "refund_sales", "sales_refunds"),
        "tax_and_credits": field(row, "net_sales_tax_and_credits", "tax_and_credits", "tex_and_credits"),
        "selling_fees": field(row, "selling_fees"), "fba_fees": field(row, "fba_fees"),
        "net_taxes": field(row, "net_taxes", "net_tax", "tax"),
        "net_credits": field(row, "net_credits", "net_credit", "credits"),
        "misc_transaction": field(row, "misc_transaction"),
        "product_spend": field(row, "product_spend", "sponsored_product"),
        "display_spend": field(row, "display_spend", "sponsored_display"),
        "fees_pct": field(row, "amazon_fee_percentage") or ratio(fees, sales, 100),
        "cm1_per_unit": field(row, "cm1_profit_per_unit", "unit_wise_profitability") or ratio(cm1, units),
        "cm1_pct": field(row, "cm1_profit_per", "profit_percentage") or ratio(cm1, sales, 100),
        "cm2_per_unit": field(row, "cm2_profit_per_unit") or ratio(cm2, units),
        "cm2_pct": field(row, "cm2_profit_per", "cm2_profit_percentage") or ratio(cm2, sales, 100),
    }


def compare_period(period, snapshot, identity, global_market):
    keys = period["months"]
    missing = [key for key in keys if not snapshot.get(key, {}).get("available")]
    matches = [[r for r in snapshot.get(key, {}).get("rows", [])
                if sku_identity(r, global_market) == identity] for key in keys]
    active = sum(bool(rows) for rows in matches)
    info = {"missing_months": missing, "active_months": active, "month_count": len(keys)}
    if missing:
        info["coverage"] = "Data unavailable: " + ", ".join(map(short_month, missing))
        return None, info
    info["coverage"] = f"{active} of {len(keys)} months with SKU records"
    if not active:
        return None, info
    rows = [extract(row) for match in matches for row in match]
    def total(key):
        values = [r[key] for r in rows]
        return None if any(v is None for v in values) else sum(values, Decimal(0))

    divisor = len(keys) if period["type"].startswith("avg") else 1

    def scaled(key):
        value = total(key)
        return value / divisor if value is not None else None

    sales, units = total("sales"), total("units")
    values = {
        "units": scaled("units"), "sales": scaled("sales"), "asp": ratio(sales, units),
        "promotions_pct": ratio(total("promotions"), sales, 100),
        "cogs": scaled("cogs"), "fees": scaled("fees"), "other": scaled("other"),
        "cm1": scaled("cm1"), "ads": scaled("ads"), "acos": ratio(total("ads"), sales, 100),
        "cm2": scaled("cm2"),
    }
    values.update({key: scaled(key) for key in (
        "units_sold", "returns", "gross_sales", "refund_sales", "promotions", "tax_and_credits", "selling_fees", "fba_fees",
        "net_taxes", "net_credits", "misc_transaction", "product_spend", "display_spend",
    )})
    values.update({
        "fees_pct": ratio(total("fees"), sales, 100),
        "cm1_per_unit": ratio(total("cm1"), units), "cm1_pct": ratio(total("cm1"), sales, 100),
        "cm2_per_unit": ratio(total("cm2"), units), "cm2_pct": ratio(total("cm2"), sales, 100),
    })
    if len(keys) == 1 and len(rows) == 1:
        source = matches[0][0]
        for target, source_keys in (
            ("fees_pct", ("amazon_fee_percentage",)),
            ("cm1_per_unit", ("cm1_profit_per_unit", "unit_wise_profitability")),
            ("cm1_pct", ("cm1_profit_per", "profit_percentage")),
            ("cm2_per_unit", ("cm2_profit_per_unit",)),
            ("cm2_pct", ("cm2_profit_per", "cm2_profit_percentage")),
        ):
            source_value = field(source, *source_keys)
            if source_value is not None:
                values[target] = source_value
    normalized_values = dict(values)
    # Present the second table subcolumn on a common 100 Net Sales basis.
    # Keep the original values above for the Value subcolumn.
    net_sales = values.get("sales")
    if net_sales is not None and net_sales > 0:
        scale_to_100 = Decimal(100) / net_sales
        for key in _NORMALIZE_TO_NET_SALES_100:
            value = normalized_values.get(key)
            if value is not None:
                normalized_values[key] = value * scale_to_100
        normalized_values["sales"] = Decimal(100)
        asp = normalized_values.get("asp")
        if asp is not None and asp > 0:
            normalized_values["units"] = Decimal(100) / asp

    return values, normalized_values, info


def format_value(value, kind, metric, averaged, normalized=False):
    if value is None:
        return "—"
    if metric not in _SIGNED:
        value = abs(value)
    decimals = 2 if kind in {"decimal", "percent"} else 0
    # Match SKUtable's rounded amount display, preserve signed CM1/CM2/other.
    value = value.quantize(Decimal(1).scaleb(-decimals), rounding=ROUND_HALF_UP)
    if not value:
        value = abs(value)
    return f"{value:,.{decimals}f}" + ("%" if kind == "percent" else "")


def format_delta(current, previous):
    """Return the percentage change from Period B to Period A."""
    if current is None or previous is None:
        return None
    if previous == 0:
        if current == 0:
            return {"value": "0.00%", "direction": "flat"}
        return None
    change = (current - previous) / abs(previous) * Decimal(100)
    rounded = change.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    direction = "up" if rounded > 0 else "down" if rounded < 0 else "flat"
    return {"value": f"{abs(rounded):.2f}%", "direction": direction}


def period_has_sku_ads_metrics(period, snapshot, global_market):
    """Check whether a monthly period contains SKU Ads/ACoS/CM2 metrics."""

    if period.get("type") != "month":
        return False

    for month_key in period["months"]:
        if not snapshot.get(month_key, {}).get("available"):
            return False

        for row in snapshot[month_key].get("rows", []):
            if not sku_identity(row, global_market):
                continue

            values = extract(row)

            ads = values.get("ads") or Decimal(0)
            acos = values.get("acos") or Decimal(0)
            cm1 = values.get("cm1") or Decimal(0)
            cm2 = values.get("cm2") or Decimal(0)

            if (
                ads != 0
                or acos != 0
                or abs(cm2 - cm1) > Decimal("0.01")
            ):
                return True

    return False

def build_comparison(period_a, period_b, snapshot, selected_sku, country, currency, maximum, promotions_placement="in_net_sales"):
    global_market = country == "global"
    choices = {}
    for key in sorted(snapshot):
        for row in snapshot[key]["rows"]:
            identity = sku_identity(row, global_market)
            if identity:
                product = str(row.get("product_name") or row.get("sku") or "")
                choices[identity] = product if global_market else f"{product} · {row.get('sku')}"
    products = [{"id": k, "label": v} for k, v in sorted(choices.items(), key=lambda item: item[1].casefold())]
    selected = selected_sku if selected_sku in choices else products[0]["id"] if products else ""
    a, normalized_a, coverage_a = compare_period(period_a, snapshot, selected, global_market)
    b, normalized_b, coverage_b = compare_period(period_b, snapshot, selected, global_market)
    show_ads_metrics = (
        period_has_sku_ads_metrics(period_a, snapshot, global_market)
        and period_has_sku_ads_metrics(period_b, snapshot, global_market)
    )
    labels = {"units": "Net Units Sold", "sales": "Net Sales", "fees": "Marketplace Fees"} if country not in {"us", "uk", "global"} else {}
    detail_definitions = {
        "units": [("units_sold", "Units Sold", "units"), ("returns", "Return", "units"), ("units", "Net Units Sold", "units")],
        "sales": [("gross_sales", "Gross Sales", "money"), ("refund_sales", "Sales - Refund", "money"),
                  ("promotions", "Promotions", "money"), ("sales", "Net Sales", "money")],
        "fees": [("selling_fees", "Selling Fees", "money"), ("fba_fees", "FBA Fees", "money"), ("fees", "Total Fees", "money"), ("fees_pct", "Fees %", "percent")],
        "other": [("net_taxes", "Net Taxes", "money"), ("net_credits", "Net Credits", "money"), ("misc_transaction", "Misc. Transactions", "money"), ("other", "Total", "money")],
        "cm1": [("cm1_per_unit", "Per Unit", "decimal"), ("cm1_pct", "%", "percent"), ("cm1", "Total", "money")],
        "ads": [("product_spend", "Sponsored Product", "money"), ("display_spend", "Sponsored Display", "money"),
                *(([("promotions", "Promotions", "money")] if promotions_placement == "in_ads_spend" else [])),
                ("ads", "Total", "money")],
        "cm2": [("cm2_per_unit", "Per Unit", "decimal"), ("cm2_pct", "%", "percent"), ("cm2", "Total", "money")],
    }
    rows = []
    visible_metrics = METRICS if show_ads_metrics else tuple(
        metric for metric in METRICS if metric[0] not in {"ads", "acos", "cm2"}
    )
    for key, label, kind in visible_metrics:
        va = a.get(key) if a else None
        vb = b.get(key) if b else None
        item = {
            "key": key, "label": labels.get(key, label),
            "a": format_value(va, kind, key, period_a["type"].startswith("avg")),
            "b": format_value(vb, kind, key, period_b["type"].startswith("avg")),
            "normalized_a": format_value(normalized_a.get(key) if normalized_a else None, kind, key, period_a["type"].startswith("avg"), normalized=True),
            "normalized_b": format_value(normalized_b.get(key) if normalized_b else None, kind, key, period_b["type"].startswith("avg"), normalized=True),
            "delta": format_delta(va, vb),
        }
        if key in detail_definitions:
            item["breakdown"] = []
            for detail_key, detail_label, detail_kind in detail_definitions[key]:
                detail_a = a.get(detail_key) if a else None
                detail_b = b.get(detail_key) if b else None
                normalized_detail_a = normalized_a.get(detail_key) if normalized_a else None
                normalized_detail_b = normalized_b.get(detail_key) if normalized_b else None
                item["breakdown"].append({
                    "key": detail_key, "label": detail_label,
                    "a": format_value(detail_a, detail_kind, detail_key, period_a["type"].startswith("avg")),
                    "b": format_value(detail_b, detail_kind, detail_key, period_b["type"].startswith("avg")),
                    "normalized_a": format_value(normalized_detail_a, detail_kind, detail_key, period_a["type"].startswith("avg"), normalized=True),
                    "normalized_b": format_value(normalized_detail_b, detail_kind, detail_key, period_b["type"].startswith("avg"), normalized=True),
                    "delta": format_delta(detail_a, detail_b),
                })
        rows.append(item)
    return {
        "period_a": {**period_a, **coverage_a}, "period_b": {**period_b, **coverage_b},
        "period_types": [{"value": k, "label": v} for k, v in PERIOD_TYPES.items()],
        "products": products, "selected_sku": selected, "rows": rows,
        "currency": currency.upper(), "max_month": maximum, "global_market": global_market,
    }


def build_row_pair_comparison(row_a, row_b, country, currency, maximum, label_a, label_b, promotions_placement="in_net_sales"):
    """Format a backend-provided pair of SKU rows using the comparison table schema."""
    if not row_a or not row_b:
        return None
    if isinstance(currency, dict):
        currency = currency.get("code") or "USD"
    key_a, key_b = "period-a", "period-b"
    period_a = {"type": "month", "anchor": maximum, "label": label_a, "hint": label_a, "months": [key_a]}
    period_b = {"type": "month", "anchor": maximum, "label": label_b, "hint": label_b, "months": [key_b]}
    snapshot = {
        key_a: {"available": True, "rows": [row_a]},
        key_b: {"available": True, "rows": [row_b]},
    }
    return build_comparison(period_a, period_b, snapshot, None, country, currency, maximum, promotions_placement)
