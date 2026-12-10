"""Independent US/UK non-apparel FBA fulfillment estimates.

Rates: Amazon 2026 US FBA fulfillment fee changes, checked 2026-10-05:
https://sellercentral.amazon.com/help/hub/reference/external/GABBX6GZPA8MSZGW
Size tiers / dimensional weight:
https://sellercentral.amazon.com/help/hub/reference/external/G53Z9EKF8VVZVH29

This is a base fulfillment estimate, not a reimbursement determination. Storage,
inbound placement, low-inventory fees, SIPP discounts and returns are separate.
Unsupported dates, products and missing inputs must remain unavailable (None).
Never use the actual charged fee as an expected fee or use a referral percentage.
"""
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import json
from app.utils.fba_rate_repository import load_fba_rates, lookup_fba_rate

# Rate data lives in admin_db.fba_category; JSON is used only to seed new rows.
# No runtime fallback: missing or overlapping rate rows return unavailable.


D = Decimal
US_MARKETPLACE = "ATVPDKIKX0DER"
UK_MARKETPLACE = "A1F83G8C2ARO7P"
VERIFIED_MEASUREMENTS = None
NON_APPAREL_TYPES = {
    "BEAUTY", "CONDITIONER", "SKIN_CLEANING_AGENT", "SKIN_CLEANING_WIPE",
    "SKIN_MOISTURIZER", "SKIN_TREATMENT_MASK", "TOPICAL_HAIR_REGROWTH_TREATMENT",
}

def number(value):
    try:
        result = D(str(value))
        return result if result.is_finite() else None
    except (InvalidOperation, TypeError, ValueError):
        return None


def json_object(value):
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, dict) else {}
    except (TypeError, ValueError):
        return {}


def _inches(measure):
    measure = json_object(measure)
    value = number(measure.get("value"))
    divisor = {
        "inches": D(1), "inch": D(1), "in": D(1),
        "centimeters": D("2.54"), "cm": D("2.54"),
        "millimeters": D("25.4"), "mm": D("25.4"),
    }.get(str(measure.get("unit", "")).lower())
    return value / divisor if value is not None and value > 0 and divisor else None


def _pounds(value, unit):
    value = number(value)
    divisor = {
        "pounds": D(1), "pound": D(1), "lb": D(1), "lbs": D(1),
        "ounces": D(16), "ounce": D(16), "oz": D(16),
        "grams": D("453.59237"), "gram": D("453.59237"), "g": D("453.59237"),
        "kilograms": D("0.45359237"), "kg": D("0.45359237"),
    }.get(str(unit).lower())
    return value / divisor if value is not None and value > 0 and divisor else None


def has_fba_measurements(product):
    dimensions = json_object(product.get("package_dimensions"))
    return (
        all(_inches(dimensions.get(axis)) is not None for axis in ("length", "width", "height"))
        and _pounds(product.get("package_weight_value"), product.get("package_weight_unit")) is not None
    )


def resolve_fba_measurements(product, fee_preview=None):
    """Resolve packaged measurements for any SKU without reading charged fees.

    Amazon Fee Preview measurements take precedence over listing attributes.
    Their current values remain estimates for historical transactions.
    Complete measurement sets are selected together to avoid mixing snapshots.
    """
    product = dict(product or {})
    candidates = []
    if fee_preview and all(str(fee_preview.get(key)) == str(product.get(key))
                           for key in ("user_id", "marketplace_id", "sku", "asin")):
        candidates.append(({
            "package_dimensions": {
                axis: {"value": fee_preview.get(field), "unit": fee_preview.get("unit_of_dimension")}
                for axis, field in (("length", "longest_side"), ("width", "median_side"), ("height", "shortest_side"))
            },
            "package_weight_value": fee_preview.get("item_package_weight"),
            "package_weight_unit": fee_preview.get("unit_of_weight"),
        }, "amazon_fee_preview_measurements_historical_estimate"))
    candidates.append((product, product.get("fba_measurement_source", "estimated_standard_fulfillment")))
    attributes = json_object(product.get("attributes"))
    def marketplace_attribute(name):
        values = attributes.get(name) or []
        if isinstance(values, dict):
            values = [values]
        return next((v for v in values if isinstance(v, dict)
                     and v.get("marketplace_id") == product.get("marketplace_id")), {})
    package_weight = marketplace_attribute("item_package_weight")
    candidates.append(({
        "package_dimensions": marketplace_attribute("item_package_dimensions"),
        "package_weight_value": package_weight.get("value"),
        "package_weight_unit": package_weight.get("unit"),
    }, "amazon_package_attributes_historical_estimate"))
    for candidate, source in candidates:
        if has_fba_measurements(candidate):
            return {**product, **{key: candidate.get(key) for key in
                    ("package_dimensions", "package_weight_value", "package_weight_unit")},
                    "fba_measurement_source": source}
    return product


def estimate_uk_fba_fee(product, *, quantity, unit_price, shipped_on,
                        fulfillment_channel=None, transaction_type="order", rate_rows=None):
    """UK domestic 2024-2026 non-apparel envelope/parcel rates, in GBP.

    Beauty retains the VAT-inclusive GBP10 Low-Price FBA boundary. Dated
    2023-2025 cards cover historical shipments; each database row records its
    source URL. The old small-envelope tier and dimensional-weight limits
    apply before February 1, 2025. Current rates are from (pages 5-7):
    https://m.media-amazon.com/images/G/02/sell/images/261014-FBA-Rate-Card-EN.pdf
    Current package measurements remain historical estimates; do not reuse a
    single current preview amount for transactions in different price bands.
    January 1-14 uses the preceding festive-peak card (UK columns, pages 5-7):
    https://m.media-amazon.com/images/G/02/sell/images/251015-FBA-Rate-Card-EN_updated.pdf
    """
    if str(transaction_type or "").strip().lower() not in {"order", "shipment", "shipped", "sale"}:
        return 0.0, "not_fulfillment_sale"
    units = number(quantity)
    if units is None or units < 0 or units != units.to_integral_value():
        return None, "invalid_quantity"
    if units == 0:
        return 0.0, "no_shipped_units"
    channel = str(fulfillment_channel or (product or {}).get("fulfillment_channel") or "").strip().upper()
    if channel in {"MERCHANT", "MFN", "FBM", "DEFAULT", "SELLER"}:
        return 0.0, "merchant_fulfilled"
    if channel not in {"AMAZON", "AMAZON_EU", "AFN", "FBA"}:
        return None, "unrecognized_fulfillment_channel"
    if not product or product.get("marketplace_id") != UK_MARKETPLACE:
        return None, "missing_product_for_marketplace"
    if isinstance(shipped_on, datetime):
        shipped_on = shipped_on.date()
    if not isinstance(shipped_on, date) or not date(2024, 1, 1) <= shipped_on <= date(2027, 1, 14):
        return None, "unsupported_rate_date"
    if str(product.get("product_type") or "").upper() not in NON_APPAREL_TYPES:
        return None, "unsupported_product_type"
    regulations = json_object(product.get("attributes")).get("supplier_declared_dg_hz_regulation") or []
    if isinstance(regulations, dict):
        regulations = [regulations]
    if any(str(r.get("value", "")).lower() not in {"", "not_applicable", "none"}
           for r in regulations if isinstance(r, dict)):
        return None, "dangerous_goods_require_separate_rates"
    price = number(unit_price)
    if price is None or price <= 0:
        return None, "missing_transaction_price"
    product = resolve_fba_measurements(product)
    dimensions = json_object(product.get("package_dimensions"))
    inches = [_inches(dimensions.get(axis)) for axis in ("length", "width", "height")]
    pounds = _pounds(product.get("package_weight_value"), product.get("package_weight_unit"))
    if any(side is None for side in inches) or pounds is None:
        return None, "missing_package_dimensions_or_weight"
    longest, median, shortest = sorted((side * D("2.54") for side in inches), reverse=True)
    grams = pounds * D("453.59237")
    low = price <= 10
    legacy_sizes = shipped_on < date(2025, 2, 1)
    tier = None
    shipping_grams = grams
    dim_grams = longest * median * shortest / D(5)
    if legacy_sizes and longest <= 20 and median <= 15 and shortest <= 1 and grams <= 80:
        tier = "small_envelope"
    elif longest <= 33 and median <= 23 and shortest <= D("2.5") and grams <= 460:
        tier = "envelope"
    elif longest <= 33 and median <= 23 and shortest <= 6 and grams <= 960:
        tier = "large_envelope" if shortest <= 4 else "extra_large_envelope"
    elif (longest <= 35 and median <= 25 and shortest <= 12 and grams <= 3900
          and ((low and grams <= 400) or dim_grams <= (3900 if legacy_sizes else 2100))):
        if low and grams <= 400:
            tier = "low_price_small_parcel"
        elif dim_grams <= (3900 if legacy_sizes else 2100):
            tier, shipping_grams = "small_parcel", max(grams, dim_grams)
    elif longest <= 45 and median <= 34 and shortest <= 26 and grams <= 11900:
        if dim_grams <= (11900 if legacy_sizes else 7960):
            tier, shipping_grams = "standard_parcel", max(grams, dim_grams)
    if tier is None:
        return None, "unsupported_uk_size_or_weight"
    base = lookup_fba_rate(
        load_fba_rates(UK_MARKETPLACE) if rate_rows is None else rate_rows,
        size_tier=tier, price=price, weight=shipping_grams, shipped_on=shipped_on,
    )
    if base is None:
        return None, "missing_or_ambiguous_fba_category_rate"
    basis = ("uk_historical_package_rate_card_estimate" if shipped_on < date(2026, 1, 1)
             else "uk_2025_peak_package_rate_card_historical_estimate" if shipped_on < date(2026, 1, 15)
             else "uk_2026_package_rate_card_historical_estimate")
    return float(base.quantize(D("0.01"), rounding=ROUND_HALF_UP) * units), basis


def estimate_delivery_chargeback(row, *, marketplace_id=US_MARKETPLACE):
    """Delivery expense included by our FBA ledger importer, once per source row.

    Prefer a separate chargeback component when supplied. US item promotions
    do not reduce delivery charges: deduct only an explicit shipping rebate.
    Legacy UK reports retain their existing net-delivery estimate.
    Shipping taxes are separate ledger components, not fulfilment charges.
    """
    for key in ("shipping_chargeback", "shipping_chargebacks"):
        if key in row and number(row.get(key)) is not None:
            return float(abs(number(row[key]))), "delivery_chargeback_component"
    shipping = number(row.get("shipping_credits")) or D(0)
    shipping_rebate = number(row.get("shipping_promotional_rebates"))
    if shipping_rebate is not None:
        return float(max(shipping - abs(shipping_rebate), D(0))), "confirmed_net_delivery_chargeback"
    if marketplace_id == US_MARKETPLACE:
        return float(max(shipping, D(0))), "shipping_credit_delivery_chargeback"
    promotions = number(row.get("promotional_rebates")) or D(0)
    return float(max(shipping + min(promotions, D(0)), D(0))), "estimated_net_delivery_chargeback"


def estimate_fba_fee(product, *, quantity, unit_price, shipped_on, marketplace_id,
                     fulfillment_channel=None, transaction_type="order", rate_rows=None):
    """Return (total currency amount or None, explanation). Quantity is sold units.

    Uses package measurements from public.products, not unpackaged item measures.
    A listing's current measurements produce an estimate for historical shipments.
    The caller supplies the transaction price/date, never today's listing price.
    """
    txn = str(transaction_type or "").strip().lower()
    if txn and txn not in {"order", "shipment", "shipped", "sale"}:
        return 0.0, "not_fulfillment_sale"
    units = number(quantity)
    if units is None or units < 0 or units != units.to_integral_value():
        return None, "invalid_quantity"
    if units == 0:
        return 0.0, "no_shipped_units"
    channel = str(fulfillment_channel or "").strip().upper()
    if channel in {"MERCHANT", "MFN", "FBM", "DEFAULT", "SELLER"}:
        return 0.0, "merchant_fulfilled"
    if not product or product.get("marketplace_id") != marketplace_id:
        return None, "missing_product_for_marketplace"
    if not channel or channel in {"NAN", "NONE", "NULL", "0", "0.0"}:
        channel = str(product.get("fulfillment_channel") or "").strip().upper()
    if channel in {"MERCHANT", "MFN", "FBM", "DEFAULT", "SELLER"}:
        return 0.0, "merchant_fulfilled"
    if channel not in {"AMAZON", "AMAZON_NA", "AFN", "FBA"}:
        return None, "unrecognized_fulfillment_channel"
    if marketplace_id != US_MARKETPLACE:
        return None, "unsupported_marketplace_rate_card"
    if isinstance(shipped_on, datetime):
        shipped_on = shipped_on.date()
    if not isinstance(shipped_on, date):
        return None, "missing_shipment_date"
    if not date(2024, 1, 1) <= shipped_on <= date(2027, 1, 14):
        return None, "unsupported_rate_date"
    if str(product.get("product_type") or "").upper() not in NON_APPAREL_TYPES:
        return None, "unsupported_product_type"
    attributes = json_object(product.get("attributes"))
    regulations = attributes.get("supplier_declared_dg_hz_regulation") or []
    if isinstance(regulations, dict):
        regulations = [regulations]
    if any(str(r.get("value", "")).lower() not in {"", "not_applicable", "none"}
           for r in regulations if isinstance(r, dict)):
        return None, "dangerous_goods_require_separate_rates"
    price = number(unit_price)
    if price is None or price <= 0:
        return None, "missing_transaction_price"
    # Verified Amazon shipping measurements take precedence over current catalog
    # inputs only for the configured seller, SKU/ASIN, marketplace and period.
    # Rates still come from the normal price/date/size/weight rate-card lookup.
    verified = next((m for m in (VERIFIED_MEASUREMENTS or ())
                     if str(product.get("user_id")) == str(m["user_id"])
                     and product.get("sku") == m["sku"]
                     and product.get("asin") == m["asin"]
                     and marketplace_id == m["marketplace_id"]
                     and date.fromisoformat(m["effective_from"]) <= shipped_on
                     <= date.fromisoformat(m["effective_to"])), None)
    if verified:
        product = {**product, **{key: verified[key] for key in
                   ("package_dimensions", "package_weight_value", "package_weight_unit")}}
    else:
        product = resolve_fba_measurements(product)
    dimensions = json_object(product.get("package_dimensions"))
    sides = [_inches(dimensions.get(axis)) for axis in ("length", "width", "height")]
    weight = _pounds(product.get("package_weight_value"), product.get("package_weight_unit"))
    if any(side is None for side in sides) or weight is None:
        return None, "missing_package_dimensions_or_weight"
    longest, median, shortest = sorted(sides, reverse=True)
    small = weight <= 1 and longest <= 15 and median <= 12 and shortest <= D("0.75")
    # Standard-size dimensional weight uses measured package volume in inches.
    shipping_weight = weight if small else max(weight, longest * median * shortest / D(139))
    if verified:
        shipping_weight = _pounds(verified["shipping_weight_value"], verified["shipping_weight_unit"])
        if shipping_weight is None:
            return None, "invalid_verified_shipping_weight"
    if not small and not (longest <= 18 and median <= 14 and shortest <= 8 and shipping_weight <= 20):
        return None, "unsupported_oversize_rate_card"
    base = lookup_fba_rate(
        load_fba_rates(US_MARKETPLACE) if rate_rows is None else rate_rows,
        size_tier="small_standard" if small else "large_standard",
        price=price, weight=shipping_weight * 16, shipped_on=shipped_on,
    )
    if base is None:
        return None, "missing_or_ambiguous_fba_category_rate"
    per_unit = base.quantize(D("0.01"), rounding=ROUND_HALF_UP)
    return float(per_unit * units), (
        "amazon_measurements_2026_09_01_assumed_for_september"
        if verified else product.get("fba_measurement_source", "estimated_standard_fulfillment")
    )
