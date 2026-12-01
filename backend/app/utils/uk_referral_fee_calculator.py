"""UK referral estimates from transaction amounts, never from charged fees.

Sources:
https://sell.amazon.co.uk/pricing (Beauty: <= GBP10 8%, > GBP10 15%, GBP0.25 minimum)
https://m.media-amazon.com/images/G/08/rainier/help/Amazon_Services_Europe_Business_Solutions_Agreement_May_29_2024.pdf
S-4 excludes Amazon-set shipping charges on FBA orders. Free-shipping rebates
must consequently be separated from item discounts before excluding shipping.
"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP


PENNY = Decimal("0.01")
BEAUTY_CATEGORIES = {
    "beauty", "health and personal care", "health & personal care",
    "beauty, health and personal care", "beauty, health, and personal care",
}
FBA_CHANNELS = {"AMAZON", "AMAZON_EU", "AMAZON_NA", "AFN", "FBA"}
MERCHANT_CHANNELS = {"MERCHANT", "MFN", "FBM", "DEFAULT", "SELLER"}


def _number(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() else Decimal(0)
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(0)


def resolve_channel(row, catalog_channel=None):
    # Financial-events imports can contain numeric zero instead of a channel.
    # An explicit transaction channel takes priority over today's listing.
    for value in (row.get("fulfillment"), row.get("fulfilment"),
                  row.get("fulfillment_channel"), catalog_channel):
        channel = str(value or "").strip().upper()
        if channel in FBA_CHANNELS | MERCHANT_CHANNELS:
            return channel
    return ""


def calculate_uk_referral_fee(row, catalog_channel=None):
    """Return (unit fee base, percentage, expected fee) for one source line.

    Source amounts are signed and exclude VAT, which has separate columns.
    Aggregated promotions include free delivery; offset that part against
    delivery before excluding Amazon's delivery charge for FBA. Unknown channels
    retain delivery rather than silently treating a merchant order as FBA.
    Other categories retain their configured percentage.
    """
    number = lambda key: _number(row.get(key))
    units = number("quantity")
    units = units if units > 0 else Decimal(1)
    item = number("product_sales") + number("product_sales_tax")
    gift = number("gift_wrap_credits") + number("giftwrap_credits_tax")
    shipping = number("shipping_credits") + number("shipping_credits_tax")
    promotions = number("promotional_rebates") + number("promotional_rebates_tax")
    if resolve_channel(row, catalog_channel) in FBA_CHANNELS:
        shipping_rebate = min(max(shipping, Decimal(0)), max(-promotions, Decimal(0)))
        base = item + gift + promotions + shipping_rebate
    else:
        base = item + gift + shipping + promotions
    unit_base = (max(base, Decimal(0)) / units).quantize(PENNY, rounding=ROUND_HALF_UP)
    category = " ".join(str(row.get("product_group") or "").strip().lower().split())
    rate = (Decimal(8) if unit_base <= 10 else Decimal(15)) if category in BEAUTY_CATEGORIES else number("referral_fee")
    transaction = str(row.get("type") or "order").strip().lower()
    tax_row = str(row.get("description") or "").strip().lower() == "tax"
    if (transaction not in {"order", "shipment", "shipped", "sale"}
            or tax_row or number("product_sales") <= 0 or unit_base <= 0 or rate <= 0):
        return float(unit_base), float(rate), 0.0
    per_unit = max((unit_base * rate / 100).quantize(PENNY, rounding=ROUND_HALF_UP), Decimal("0.25"))
    return float(unit_base), float(rate), float(per_unit * units)
