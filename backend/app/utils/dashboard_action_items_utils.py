from __future__ import annotations

from calendar import month_name, monthrange
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from hashlib import sha256
from io import BytesIO
import json
from math import isfinite
from typing import Any, Iterable

import pandas as pd
from sqlalchemy import bindparam, func, text
from sqlalchemy.exc import SQLAlchemyError

from app import db
from app.utils.action_item_thresholds import (
    ActionItemThresholds, DEFAULT_ACTION_ITEM_THRESHOLDS, get_action_item_thresholds,
)
from app.models.user_models import StoredFile
from app.services.amazon_sku_discovery import detect_stocked_amazon_skus
from app.routes.inventory_current_routes import (
    GLOBAL_COUNTRIES,
    build_high_alert_coverage_summary,
    build_inventory_categories,
    attach_current_month_units_sold,
    attach_historical_storage_cost,
    attach_inventory_monthly_qty,
    attach_zero_to_180_days,
    fetch_current_month_units_sold_map,
    fetch_previous_platform_fee_as_storage_cost,
    get_age_summary_for_single_country,
    get_previous_month_name_year,
    resolve_inventory_current_source,
)
from app.utils.currency_utils import _get_gbp_to_usd_rate
from app.utils.live_bi_utils import (
    engine_hist,
    fetch_current_ai_values_from_skuwisemonthly,
    fetch_current_mtd_data,
    totals_from_daily_series,
)


ACTION_THRESHOLDS = {
    "inventory_coverage_months": 2.0,
    "charge_increase_percent": 50.0,
}

PRIORITY_ORDER = {"Critical": 0, "High": 1, "Medium": 2, "Opportunity": 3}
AGED_INVENTORY_BUCKETS = ("inv-age-181-to-270-days", "inv-age-271-to-365-days", "inv-age-365-plus-days")

MONTHLY_CHARGES = {
    "shipping-charges": ("Shipping charges", ("shipping_charges", "shipment_charges", "shipment_fees")),
    "storage-fees": ("Storage fees", ("storage_fee", "storage_fees")),
    "inventory-charges": ("Inventory charges", ("inventory_charges_and_reimbursement",)),
    "disbursement": ("Disbursement", ("disbursement",)),
}


def _number(value: Any) -> float:
    if value is None or value == "":
        return 0.0
    try:
        if isinstance(value, str):
            value = value.replace(",", "").replace("%", "").strip()
        number = float(value)
        return number if number == number and number not in (float("inf"), float("-inf")) else 0.0
    except (TypeError, ValueError):
        return 0.0


def _first_number(row: dict[str, Any], *keys: str) -> float:
    zero = 0.0
    for key in keys:
        if key not in row or row.get(key) in (None, ""):
            continue
        value = _number(row.get(key))
        if value != 0:
            return value
        zero = value
    return zero


def _reported_number(row, *keys):
    for key in keys:
        try:
            value = float(str(row.get(key)).replace(",", "").replace("%", ""))
        except (TypeError, ValueError):
            continue
        if isfinite(value):
            return value
    return None


def _has_reported_metric(rows, *keys):
    return any(_reported_number(row, *keys) is not None for row in rows)


def _cm2_margin(row):
    margin = _reported_number(
        row, "cm2_profit_per", "cm2_profit_percentage", "cm2_margins", "cm2_profit_percent", "cm2_margin_curr",
    )
    if margin is not None:
        return margin
    profit = _reported_number(row, "cm2_profit", "total_cm2_profit")
    net_sales = _reported_number(row, "net_sales")
    if profit is not None and net_sales:
        rate = profit / net_sales * 100
        return rate if isfinite(rate) else None
    return None


def _money(value: float, symbol: str) -> str:
    sign = "-" if value < 0 else ""
    return f"{sign}{symbol}{abs(value):,.0f}"


def _month_number(month: str) -> int:
    normalized = str(month or "").strip().lower()
    for index in range(1, 13):
        if month_name[index].lower() == normalized:
            return index
    raise ValueError(f"Invalid month_name: {month}")


def _period_end(month: str, year: int) -> date:
    month_number = _month_number(month)
    today = date.today()
    if year == today.year and month_number == today.month:
        day = today.day
    else:
        day = monthrange(year, month_number)[1]
    return date(year, month_number, day)


def _period_bounds(
    month: str,
    year: int,
    start_day: int | None = None,
    end_day: int | None = None,
) -> tuple[date, date]:
    maximum_end = _period_end(month, year)
    resolved_start_day = max(1, min(int(start_day or 1), maximum_end.day))
    resolved_end_day = max(
        resolved_start_day,
        min(int(end_day or maximum_end.day), maximum_end.day),
    )
    return (
        maximum_end.replace(day=resolved_start_day),
        maximum_end.replace(day=resolved_end_day),
    )


def _is_total_row(row: dict[str, Any]) -> bool:
    sku = str(row.get("sku") or row.get("SKU") or "").strip().lower()
    product = str(row.get("product_name") or row.get("Product Name") or "").strip().lower()
    return sku in {"total", "totals", "grand_total", "grand total"} or product in {
        "total",
        "totals",
        "grand_total",
        "grand total",
    }


def _inventory_current_fba(row: dict[str, Any]) -> float:
    return _first_number(
        row,
        "Sellable Units",
        "available",
        "Current Inventory FBA",
        "current_inventory_fba",
        "current-fba",
        "fulfillable_quantity",
        "available_quantity",
    )


def _inventory_current_awd(row: dict[str, Any]) -> float:
    return _first_number(
        row,
        "total_onhand_quantity",
        "Current Inventory AWD",
        "current_inventory_awd",
        "current-awd",
        "available_awd",
        "awd_available",
    )


def _inventory_transit_fba(row: dict[str, Any]) -> float:
    return _first_number(
        row,
        "inbound-shipped\r",
        "inbound-shipped",
        "In Transit FBA",
        "in_transit_fba",
        "in-transit-fba",
        "fc-transfer",
        "fc_transfer",
        "reserved_fc_transfer",
        "inbound-working",
    )


def _inventory_transit_awd(row: dict[str, Any]) -> float:
    return _first_number(
        row,
        "total_inbound_quantity",
        "In Transit AWD",
        "in_transit_awd",
        "in-transit-awd",
        "inbound_quantity",
        "inbound-quantity",
        "Inbound Units",
        "inbound_units",
        "inbound-shipped",
    )


def _inventory_total_in_transit(row: dict[str, Any]) -> float:
    for key in (
        "total_transit",
        "Total Sellable Inventory In Transit",
        "Total Sellable In Transit",
    ):
        if key in row and row.get(key) not in (None, ""):
            return max(0.0, _number(row.get(key)))

    return max(0.0, _inventory_transit_fba(row)) + max(
        0.0, _inventory_transit_awd(row)
    )


def _inventory_storage_cost(rows: list[dict[str, Any]]) -> float:
    total_row = next((row for row in rows if _is_total_row(row)), None)
    if total_row and "estimated-storage-cost-next-month" in total_row:
        return abs(_number(total_row.get("estimated-storage-cost-next-month")))

    return sum(
        abs(_number(row.get("estimated-storage-cost-next-month")))
        for row in rows
        if not _is_total_row(row)
    )


def _load_inventory_facts(
    *, user_id: str, country: str, month: str, year: int, include_age_history: bool = True
) -> dict[str, Any]:
    countries = GLOBAL_COUNTRIES if country == "global" else [country]
    high_alert_items: list[dict[str, Any]] = []
    high_alert_coverage_weighted_sum = 0.0
    high_alert_sku_count = 0
    high_alert_thresholds: list[float] = []
    liquidate_items: list[dict[str, Any]] = []
    age_totals: dict[str, float] = {}
    # Total inventory represented by the ageing summary. This includes both
    # sellable and unsellable inventory so "% of Total" matches the ageing table.
    age_inventory_total = 0.0

    current_fba_units = 0.0
    current_awd_units = 0.0
    transit_fba_units = 0.0
    transit_awd_units = 0.0
    in_transit_units = 0.0
    healthy_units = 0.0
    ageing_inventory_units = 0.0
    current_month_units_sold = 0.0
    gross_units = 0.0
    returned_units = 0.0
    returned_sku_count = 0
    estimated_storage_cost = 0.0
    previous_storage_cost = 0.0
    storage_components: list[dict[str, Any]] = []
    total_sku_count = 0
    healthy_sku_count = 0
    in_transit_sku_count = 0
    loaded_countries: list[str] = []
    age_loaded_countries: list[str] = []
    reported_age_countries = set()
    previous_age_by_country: dict[str, float] = {}
    previous_period = date(year, _month_number(month), 1) - timedelta(days=1)
    current_countries: list[str] = []
    stock_checked_countries: list[str] = []
    errors: list[str] = []

    for child_country in countries:
        try:
            source = resolve_inventory_current_source(
                user_id=user_id,
                country_key=child_country,
                range_type="monthly",
                month_name=month,
                year=str(year),
                quarter=None,
            )
            if not source.get("found"):
                errors.append(f"{child_country}: inventory source unavailable")
                continue

            rows = source.get("rows") or []

            selected_month = source.get("selected_month") or month
            units_result = attach_current_month_units_sold(
                rows=rows,
                columns=source.get("columns") or [],
                user_id=user_id,
                country_key=child_country,
                month_name=selected_month,
                year=str(year),
            )
            rows = units_result.get("rows") or rows
            columns = units_result.get("columns") or source.get("columns") or []

            monthly_result = attach_inventory_monthly_qty(
                rows=rows,
                columns=columns,
                user_id=user_id,
                country_key=child_country,
                month_name=selected_month,
                year=str(year),
                use_currentinventory_sellable=(
                    source.get("source_type") == "currentinventory_table"
                ),
            )
            rows = monthly_result.get("rows") or rows
            columns = monthly_result.get("columns") or columns

            zero_to_180_result = attach_zero_to_180_days(
                rows=rows,
                columns=columns,
                use_currentinventory_split=(
                    source.get("source_type") == "currentinventory_table"
                ),
            )
            rows = zero_to_180_result.get("rows") or rows
            rows = attach_historical_storage_cost(
                rows,
                user_id,
                child_country,
                selected_month,
                str(year),
            )

            sales_metrics = fetch_current_month_units_sold_map(
                user_id=user_id,
                country_key=child_country,
                month_name=selected_month,
                year=str(year),
            )
            current_month_units_sold += max(
                0.0,
                _number(sales_metrics.get("total_units")),
            )
            gross_units += max(0.0, _number(sales_metrics.get("gross_units")))
            returned_units += max(
                0.0,
                _number(sales_metrics.get("returned_units")),
            )
            returned_sku_count += int(
                max(0.0, _number(sales_metrics.get("returned_sku_count")))
            )

            current_storage_cost_native = _inventory_storage_cost(rows)
            previous_result = fetch_previous_platform_fee_as_storage_cost(
                user_id=user_id,
                country_key=child_country,
                month_number=_month_number(selected_month),
                year_int=int(year),
            )
            previous_storage_cost_native = abs(
                _number(previous_result.get("value"))
            )

            current_rate = 1.0
            previous_rate = 1.0

            if country == "global" and child_country == "uk":
                try:
                    current_rate = _get_gbp_to_usd_rate(selected_month, int(year))
                    previous_month, _previous_month_number, previous_year = (
                        get_previous_month_name_year(selected_month, int(year))
                    )
                    previous_rate = _get_gbp_to_usd_rate(
                        previous_month or selected_month,
                        previous_year or int(year),
                    )
                except Exception as exc:
                    errors.append(f"uk storage currency conversion: {exc}")

            current_storage_cost = current_storage_cost_native * current_rate
            child_previous_storage_cost = (
                previous_storage_cost_native * previous_rate
            )

            estimated_storage_cost += current_storage_cost
            previous_storage_cost += child_previous_storage_cost
            storage_components.append(
                {
                    "country": child_country,
                    "native_currency": "GBP" if child_country == "uk" else "USD",
                    "current_native": round(current_storage_cost_native, 2),
                    "previous_native": round(previous_storage_cost_native, 2),
                    "current_to_display_rate": round(current_rate, 8),
                    "previous_to_display_rate": round(previous_rate, 8),
                    "current_display": round(current_storage_cost, 2),
                    "previous_display": round(child_previous_storage_cost, 2),
                }
            )

            # Match the donut chart EXACTLY. The donut does NOT use
            # \`Sellable Units\` as its first-choice denominator. It sums the
            # displayed ageing buckets plus Unsellable.
            #
            # Split source: 0-90 + 91-180 + 181-270 + 271-365 + 365+ + Unsellable
            # Combined source: 0-180 + 181-270 + 271-365 + 365+ + Unsellable
            data_rows = [row for row in rows if not _is_total_row(row)]

            country_current_fba = sum(_inventory_current_fba(row) for row in data_rows)
            country_current_awd = sum(_inventory_current_awd(row) for row in data_rows)
            country_transit_fba = sum(_inventory_transit_fba(row) for row in data_rows)
            country_transit_awd = sum(_inventory_transit_awd(row) for row in data_rows)
            total_row = next((row for row in rows if _is_total_row(row)), None)
            country_in_transit = (
                _inventory_total_in_transit(total_row)
                if total_row is not None
                else sum(_inventory_total_in_transit(row) for row in data_rows)
            )

            current_fba_units += country_current_fba
            current_awd_units += country_current_awd
            transit_fba_units += country_transit_fba
            transit_awd_units += country_transit_awd
            in_transit_units += country_in_transit

            total_sku_count += sum(
                1
                for row in data_rows
                if _inventory_current_fba(row) + _inventory_current_awd(row) > 0
            )
            in_transit_sku_count += sum(
                1
                for row in data_rows
                if _inventory_total_in_transit(row) > 0
                and _inventory_current_fba(row) + _inventory_current_awd(row) > 0
            )

            split_first_180 = sum(
                _number(row.get("inv-age-0-to-90-days"))
                + _number(row.get("inv-age-91-to-180-days"))
                for row in data_rows
            )
            combined_first_180 = sum(
                _number(row.get("inv-age-0-to-180-days"))
                for row in data_rows
            )

            first_180_units = (
                split_first_180
                if split_first_180 > 0
                else combined_first_180
            )

            older_units = sum(
                _number(row.get("inv-age-181-to-270-days"))
                + _number(row.get("inv-age-271-to-365-days"))
                + _number(row.get("inv-age-365-plus-days"))
                for row in data_rows
            )

            use_split_first_180 = split_first_180 > 0
            healthy_column = (
                "inv-age-0-to-90-days"
                if use_split_first_180
                else "inv-age-0-to-180-days"
            )
            healthy_units += sum(
                _number(row.get(healthy_column))
                for row in data_rows
            )
            healthy_sku_count += sum(
                1
                for row in data_rows
                if _number(row.get(healthy_column)) > 0
            )
            ageing_inventory_units += older_units

            unfulfillable_units = sum(
                _number(row.get("unfulfillable-quantity"))
                for row in data_rows
            )

            country_age_inventory_total = (
                first_180_units + older_units + unfulfillable_units
            )

            age_inventory_total += country_age_inventory_total

            # Reuse the inventory API's coverage-summary logic with the Action
            # Items policy threshold supplied explicitly.
            high_alert = build_high_alert_coverage_summary(
                rows,
                user_id,
                child_country,
            )
            summary_items = high_alert.get("items") or []
            summary_count = (
                int(_number(high_alert.get("high_alert_sku_count")))
                or len(summary_items)
            )
            summary_average = _number(high_alert.get("average_coverage_ratio"))
            if summary_count > 0:
                high_alert_coverage_weighted_sum += summary_average * summary_count
                high_alert_sku_count += summary_count

            for item in summary_items:
                enriched = dict(item)
                enriched["country"] = child_country
                high_alert_items.append(enriched)

            threshold = _number(high_alert.get("high_alert_threshold"))
            if threshold:
                high_alert_thresholds.append(threshold)

            categories = build_inventory_categories(rows)

            # Build a lookup of monthly/30-day units sold from the original
            # inventory rows before they are reduced to category items.
            units_sold_by_sku: dict[str, float] = {}

            for row in rows:
                sku = str(
                    row.get("SKU")
                    or row.get("sku")
                    or ""
                ).strip()

                if not sku:
                    continue

                units_sold = 0.0

                # The inventory API uses a dynamic column such as:
                # "Current Month Units Sold (August)"
                for key, value in row.items():
                    if str(key).startswith("Current Month Units Sold"):
                        units_sold = _number(value)
                        break

                units_sold_by_sku[sku] = units_sold


            for item in (categories.get("liquidate") or {}).get("items") or []:
                enriched = dict(item)
                enriched["country"] = child_country

                sku = str(
                    item.get("sku")
                    or item.get("SKU")
                    or ""
                ).strip()

                enriched["current_month_units_sold"] = units_sold_by_sku.get(
                    sku,
                    0.0,
                )

                liquidate_items.append(enriched)

            loaded_countries.append(child_country)
            if selected_month == month:
                current_countries.append(child_country)
                if source.get("source_type") == "currentinventory_table" and any(
                    str(column).lower() == "total_stock" for column in source.get("columns") or []
                ):
                    stock_checked_countries.append(child_country)

            if not include_age_history:
                continue
            # Reuse the same service function that powers
            # /inventory_current_age_summary, then retain only selected totals.
            try:
                age_summary = get_age_summary_for_single_country(
                    user_id=user_id,
                    country_key=child_country,
                    month_name=month,
                    year=str(year),
                )
                for key, value in (age_summary.get("selected_month_totals") or {}).items():
                    age_totals[key] = age_totals.get(key, 0.0) + _number(value)

                age_loaded_countries.append(child_country)
                month_rows = {entry["month_number"]: entry for entry in age_summary.get("month_summary", [])}
                if month_rows.get(_month_number(month), {}).get("source"):
                    reported_age_countries.add(child_country)
                if previous_period.year != year:
                    try:
                        prior_age = get_age_summary_for_single_country(
                            user_id=user_id, country_key=child_country,
                            month_name=month_name[previous_period.month].lower(), year=str(previous_period.year),
                        )
                        month_rows = {entry["month_number"]: entry for entry in prior_age.get("month_summary", [])}
                    except Exception:
                        month_rows = {}
                prior_row = month_rows.get(previous_period.month) or {}
                if prior_row.get("source"):
                    previous_age_by_country[child_country] = sum(
                        _number(prior_row["totals"].get(key)) for key in AGED_INVENTORY_BUCKETS
                    )
            except Exception as exc:
                errors.append(f"{child_country} age summary: {exc}")
        except Exception as exc:
            errors.append(f"{child_country}: {exc}")

    return {
        "loaded": bool(loaded_countries),
        "age_loaded": bool(age_loaded_countries),
        "countries": loaded_countries,
        "current_countries": current_countries,
        "stock_checked_countries": stock_checked_countries,
        "errors": errors,
        "high_alert_items": high_alert_items,
        "high_alert_sku_count": high_alert_sku_count,
        "average_coverage_ratio": (
            high_alert_coverage_weighted_sum / high_alert_sku_count
            if high_alert_sku_count
            else 0.0
        ),
        "high_alert_threshold": max(high_alert_thresholds, default=0.0),
        "liquidate_items": liquidate_items,
        "age_totals": age_totals,
        "reported_aged_units": sum(_number(age_totals.get(key)) for key in AGED_INVENTORY_BUCKETS)
        if len(reported_age_countries) == len(countries) else None,
        "previous_aged_units": sum(previous_age_by_country.values())
        if len(previous_age_by_country) == len(countries) else None,
        "age_inventory_total": age_inventory_total,

        "current_fba_units": current_fba_units,
        "current_awd_units": current_awd_units,
        "transit_fba_units": transit_fba_units,
        "transit_awd_units": transit_awd_units,
        "in_transit_units": in_transit_units,
        "healthy_units": healthy_units,
        "healthy_sku_count": healthy_sku_count,
        "ageing_inventory_units": ageing_inventory_units,
        "current_month_units_sold": current_month_units_sold,
        "gross_units": gross_units,
        "returned_units": returned_units,
        "returned_sku_count": returned_sku_count,
        "estimated_storage_cost": estimated_storage_cost,
        "previous_storage_cost": previous_storage_cost,
        "storage_components": storage_components,
        "total_sku_count": total_sku_count,
        "in_transit_sku_count": in_transit_sku_count,
        "storage_currency": (
            {"code": "USD", "symbol": "$"}
            if country in {"global", "us"}
            else {"code": "GBP", "symbol": "£"}
            if country == "uk"
            else {"code": "CAD", "symbol": "$"}
        ),
    }


def _load_live_rows(
    *,
    user_id: int,
    country: str,
    month: str,
    year: int,
    start_day: int | None = None,
    end_day: int | None = None,
) -> dict[str, Any]:
    period_start, period_end = _period_bounds(
        month,
        year,
        start_day=start_day,
        end_day=end_day,
    )
    errors: list[str] = []

    if country == "global":
        try:
            # This helper produces the same GBP->USD-normalized global rows used
            # by /live_mtd_bi, avoiding incorrect cross-currency aggregation.
            from app.routes.amazon_api_routes import get_current_global_data_for_live_bi

            payload = get_current_global_data_for_live_bi(user_id)
            rows = payload.get("skuwise_items_global") or []
            totals = payload.get("derived_totals_global") or {}
            return {
                "loaded": bool(rows or totals),
                "rows": [row for row in rows if not _is_total_row(row)],
                "totals": totals,
                "aligned_totals": {},
                "fee_totals": {},
                "currency": {"code": "USD", "symbol": "$"},
                "errors": errors,
            }
        except Exception as exc:
            errors.append(str(exc))
            return {
                "loaded": False,
                "rows": [],
                "totals": {},
                "aligned_totals": {},
                "fee_totals": {},
                "currency": {"code": "USD", "symbol": "$"},
                "errors": errors,
            }

    rows, totals, fee_totals = fetch_current_ai_values_from_skuwisemonthly(
        user_id=user_id,
        country=country,
        curr_end=period_end,
        preserve_cm2_margin=True,
    )

    # Use the same aligned current-period facts that /live_mtd_bi uses for
    # portfolio totals. The monthly table remains the productwise source for
    # CM2, returns and promotional-rebate SKU attribution.
    current_mtd_rows: list[dict[str, Any]] = []
    aligned_totals: dict[str, float] = {}
    try:
        current_mtd_rows, current_mtd_daily = fetch_current_mtd_data(
            user_id=user_id,
            country=country,
            curr_start=period_start,
            curr_end=period_end,
        )
        if current_mtd_daily:
            aligned_totals = totals_from_daily_series(current_mtd_daily)
    except Exception as exc:
        errors.append(str(exc))

    # The current-month monthly table may still be warming up. Live rows are a
    # data-only productwise fallback and do not invoke either AI prompt.
    if (
        not rows
        and period_end.year == date.today().year
        and period_end.month == date.today().month
    ):
        rows = current_mtd_rows

    if country == "uk":
        currency = {"code": "GBP", "symbol": "£"}
    elif country == "ca":
        currency = {"code": "CAD", "symbol": "$"}
    else:
        currency = {"code": "USD", "symbol": "$"}
    return {
        "loaded": bool(rows or totals or aligned_totals),
        "rows": [row for row in rows if not _is_total_row(row)],
        "totals": totals or {},
        "aligned_totals": aligned_totals,
        "fee_totals": fee_totals or {},
        "currency": currency,
        "errors": errors,
    }


def _latest_dispatch_file(
    *, user_id: int, country: str, month: str, year: int
) -> StoredFile | None:
    return (
        StoredFile.query
        .filter(
            StoredFile.user_id == int(user_id),
            func.lower(StoredFile.country) == country.lower(),
            StoredFile.kind == "dispatch",
            func.lower(StoredFile.month) == month.lower(),
            StoredFile.year == str(year),
        )
        .order_by(StoredFile.id.desc())
        .first()
    )


def _load_dispatch_facts(
    *, user_id: int, country: str, month: str, year: int
) -> dict[str, Any]:
    errors: list[str] = []
    files: list[StoredFile] = []

    if country == "global":
        global_file = _latest_dispatch_file(
            user_id=user_id,
            country="global",
            month=month,
            year=year,
        )
        if global_file:
            files.append(global_file)
        else:
            for child_country in GLOBAL_COUNTRIES:
                child_file = _latest_dispatch_file(
                    user_id=user_id,
                    country=child_country,
                    month=month,
                    year=year,
                )
                if child_file:
                    files.append(child_file)
    else:
        dispatch_file = _latest_dispatch_file(
            user_id=user_id,
            country=country,
            month=month,
            year=year,
        )
        if dispatch_file:
            files.append(dispatch_file)

    air_dispatch = 0.0
    sea_dispatch = 0.0
    affected_product_keys: set[str] = set()
    affected_skus: set[str] = set()

    air_dispatch_skus: set[str] = set()

    sea_dispatch_skus: set[str] = set()
    loaded_files: list[str] = []

    for stored_file in files:
        try:
            file_bytes = stored_file.data
            if isinstance(file_bytes, memoryview):
                file_bytes = file_bytes.tobytes()
            if not file_bytes:
                raise ValueError("stored dispatch file is empty")

            workbook = pd.ExcelFile(BytesIO(file_bytes))
            dispatch_sheet = next(
                (
                    sheet
                    for sheet in workbook.sheet_names
                    if str(sheet).strip().lower() == "dispatch"
                ),
                workbook.sheet_names[0] if workbook.sheet_names else None,
            )
            if not dispatch_sheet:
                raise ValueError("dispatch worksheet is missing")

            frame = pd.read_excel(workbook, sheet_name=dispatch_sheet)
            frame.columns = [str(column).strip() for column in frame.columns]

            if "AIR" not in frame.columns or "SEA" not in frame.columns:
                raise ValueError("AIR or SEA column is missing")

            for row_index, row in frame.iterrows():
                record = row.to_dict()
                if _is_total_row(record):
                    continue

                air_units = max(0.0, _number(record.get("AIR")))
                sea_units = max(0.0, _number(record.get("SEA")))
                if air_units + sea_units <= 0:
                    continue

                air_dispatch += air_units
                sea_dispatch += sea_units

                sku = str(record.get("sku") or record.get("SKU") or "").strip()
                product_name = str(
                    record.get("Product Name")
                    or record.get("product_name")
                    or ""
                ).strip()
                product_key = (
                    f"sku:{sku.upper()}"
                    if sku
                    else f"product:{product_name.lower()}"
                    if product_name
                    else f"row:{stored_file.id}:{row_index}"
                )
                affected_product_keys.add(product_key)
                if sku:
                    affected_skus.add(sku)
                    if air_units > 0:
                        air_dispatch_skus.add(sku.upper())
                    if sea_units > 0:
                        sea_dispatch_skus.add(sku.upper())

            loaded_files.append(stored_file.filename)
        except Exception as exc:
            errors.append(f"{stored_file.country}: {exc}")

    return {
        "loaded": bool(loaded_files),
        "complete": bool(loaded_files) and not errors and (
            country != "global" or bool(global_file) or len(loaded_files) == len(GLOBAL_COUNTRIES)
        ),
        "files": loaded_files,
        "air_dispatch": air_dispatch,
        "sea_dispatch": sea_dispatch,
        "product_count": len(affected_product_keys),
        "affected_skus": sorted(affected_skus),
        "air_dispatch_sku_count": len(air_dispatch_skus),
        "sea_dispatch_sku_count": len(sea_dispatch_skus),
        "errors": errors,
    }


def _build_inventory_summary_overview(
    inventory: dict[str, Any],
    dispatch: dict[str, Any],
    action_items: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build the Summary Overview inventory cards entirely on the backend."""
    current_fba = max(0.0, _number(inventory.get("current_fba_units")))
    current_awd = max(0.0, _number(inventory.get("current_awd_units")))
    total_units = current_fba + current_awd
    transit_units = max(0.0, _number(inventory.get("in_transit_units")))
    if "in_transit_units" not in inventory:
        transit_units = max(
            0.0, _number(inventory.get("transit_fba_units"))
        ) + max(0.0, _number(inventory.get("transit_awd_units")))
    units_sold = max(0.0, _number(inventory.get("current_month_units_sold")))
    gross_units = max(0.0, _number(inventory.get("gross_units")))
    returned_units = max(0.0, _number(inventory.get("returned_units")))

    coverage_ratio = (
        (total_units + transit_units) / units_sold if units_sold > 0 else 0.0
    )
    return_rate = returned_units / gross_units * 100.0 if gross_units > 0 else 0.0
    return_rate_skus = int(inventory.get("returned_sku_count") or 0)

    return_action = next(
        (
            item
            for item in action_items or []
            if item.get("id") == "high-return-rate"
        ),
        None,
    )
    if return_action:
        return_rate_metric = next(
            (
                metric
                for metric in return_action.get("metrics") or []
                if str(metric.get("label") or "").strip().lower()
                == "return rate"
            ),
            None,
        )
        if return_rate_metric:
            return_rate = abs(_number(return_rate_metric.get("value")))

        affected_skus = return_action.get("affected_skus") or []
        affected_products = return_action.get("affected_products") or []
        if affected_skus or affected_products:
            return_rate_skus = len(affected_skus or affected_products)

    storage_cost = max(0.0, _number(inventory.get("estimated_storage_cost")))
    previous_storage_cost = max(
        0.0, _number(inventory.get("previous_storage_cost"))
    )
    storage_delta_value = storage_cost - previous_storage_cost
    has_storage_comparison = previous_storage_cost > 0
    storage_delta_percentage = (
        storage_delta_value / previous_storage_cost * 100.0
        if has_storage_comparison
        else None
    )
    storage_currency = inventory.get("storage_currency") or {
        "code": "USD",
        "symbol": "$",
    }
    storage_symbol = str(storage_currency.get("symbol") or "$")

    high_alert_items = inventory.get("high_alert_items") or []
    high_alert_units = sum(
        max(0.0, _number(item.get("unit_count")))
        for item in high_alert_items
        if isinstance(item, dict)
    )

    return {
        "total_units": int(round(total_units)),
        "total_skus": int(inventory.get("total_sku_count") or 0),
        "current_fba_percentage": round(
            current_fba / total_units * 100.0 if total_units > 0 else 0.0, 2
        ),
        "current_awd_percentage": round(
            current_awd / total_units * 100.0 if total_units > 0 else 0.0, 2
        ),
        "inventory_coverage_ratio": round(coverage_ratio, 2),
        "ageing_inventory_units": int(
            round(max(0.0, _number(inventory.get("ageing_inventory_units"))))
        ),
        "healthy_units": int(
            round(max(0.0, _number(inventory.get("healthy_units"))))
        ),
        "healthy_skus": int(inventory.get("healthy_sku_count") or 0),
        "high_alert_units": int(round(high_alert_units)),
        "high_alert_skus": int(inventory.get("high_alert_sku_count") or 0),
        "return_rate": round(return_rate, 2),
        "return_rate_skus": return_rate_skus,
        "in_transit_units": int(round(transit_units)),
        "in_transit_skus": int(inventory.get("in_transit_sku_count") or 0),
        "sea_dispatch_units": int(
            round(max(0.0, _number(dispatch.get("sea_dispatch"))))
        ),
        "sea_dispatch_skus": int(dispatch.get("sea_dispatch_sku_count") or 0),
        "air_dispatch_units": int(
            round(max(0.0, _number(dispatch.get("air_dispatch"))))
        ),
        "air_dispatch_skus": int(dispatch.get("air_dispatch_sku_count") or 0),
        "estimated_storage_cost": round(storage_cost, 2),
        "estimated_storage_cost_display": f"{storage_symbol}{storage_cost:,.0f}",
        "estimated_storage_cost_delta_value": (
            round(storage_delta_value, 2) if has_storage_comparison else None
        ),
        "estimated_storage_cost_delta_display": (
            f"{storage_symbol}{storage_delta_value:,.0f}"
            if has_storage_comparison
            else None
        ),
        "estimated_storage_cost_delta_percentage": (
            round(storage_delta_percentage, 2)
            if storage_delta_percentage is not None
            else None
        ),
        "storage_currency": storage_currency,
        "storage_components": inventory.get("storage_components") or [],
        "calculation_basis": {
            "coverage": "(current FBA + current AWD + in-transit FBA + in-transit AWD) / current-month units sold",
            "return_rate": "returned units / gross units",
            "global_storage": "US USD + (UK GBP × period GBP-to-USD rate)",
        },
    }


def _sum(rows: Iterable[dict[str, Any]], *keys: str) -> float:
    return sum(_first_number(row, *keys) for row in rows)


def _get_action_item_source_metrics(live: dict[str, Any]) -> dict[str, float]:
    """Return the authoritative portfolio metrics used by Action Items.

    TACoS deliberately comes from the skuwisemonthly total/GRAND TOTAL source,
    because this is the database value used by the Action Items contract.
    The same values are also exposed to the frontend via \`source_metrics\` so
    Business Scenario can display the exact same source instead of Live BI.
    """
    rows = live.get("rows") or []
    totals = live.get("totals") or {}
    aligned_totals = live.get("aligned_totals") or {}
    fee_totals = live.get("fee_totals") or {}

    net_sales = (
        _first_number(totals, "net_sales")
        or _number(aligned_totals.get("net_sales"))
        or _sum(rows, "net_sales")
    )

    ads_spend = (
        _first_number(totals, "total_ads", "ads_spend", "advertising")
        or _first_number(fee_totals, "advertising")
        or abs(_number(aligned_totals.get("advertising")))
        or _sum(rows, "total_ads", "ads_spend", "advertising")
    )

    tacos = abs(
        _first_number(
            totals,
            "tacos_total_advertising_cost_of_sale",
            "tacos",
        )
    )

    return {
        "net_sales": net_sales,
        "ads_spend": ads_spend,
        "tacos": tacos,
    }


def _load_previous_action_financials(user_id: int, country: str, period: date) -> dict[str, Any]:
    try:
        if country == "global":
            from app.routes.live_data_bi_routes import get_previous_global_data_for_live_bi

            report = get_previous_global_data_for_live_bi(user_id, as_of=(period + timedelta(days=1)).isoformat())
            markets = report.get("available_countries") or []
            rows_by_market = {
                market: [row for row in report.get(f"skuwise_items_{market}", []) if not _is_total_row(row)]
                for market in markets
            }
            # The Global report normalizes UK rows to USD. New SKU cards use market currency.
            rate = _number((report.get("conversion") or {}).get("rate"))
            if rate > 0 and "uk" in rows_by_market:
                rows_by_market["uk"] = [
                    {**row, "net_sales": _number(row["net_sales"]) / rate} if _has_reported_metric([row], "net_sales") else row
                    for row in rows_by_market["uk"]
                ]
            if not set(GLOBAL_COUNTRIES).issubset(markets):
                return {"rows_by_market": rows_by_market}
            rows = [row for row in report.get("skuwise_items_global", []) if not _is_total_row(row)]
            totals = report.get("derived_totals_global") or {}
            fees = {"advertising": totals.get("advertising_fees")}
        else:
            rows, totals, fees = fetch_current_ai_values_from_skuwisemonthly(user_id, country, period, preserve_cm2_margin=True)
            rows_by_market = {country: rows} if rows else {}
        return {"rows": rows, "totals": totals, "fee_totals": fees, "rows_by_market": rows_by_market}
    except Exception:
        return {}


def _promo_rate_and_amount(live: dict[str, Any], net_sales: float) -> tuple[float, float]:
    rebates = (live.get("totals") or {}).get("promotional_rebates")
    if rebates is None:
        rebates = (live.get("aligned_totals") or {}).get("promotional_rebates")
    amount = abs(_number(rebates) if rebates is not None else _sum(live.get("rows") or [], "promotional_rebates"))
    return (amount / net_sales * 100 if net_sales > 0 else 0.0), amount


def _rate_reason(label: str, previous: float | None, current: float, threshold: float, period_label: str) -> str:
    position = "at" if current == threshold else "above"
    cutoff = f"{position} the {threshold:.2f}% threshold"
    if previous is None:
        return f"{label} is {cutoff}. No comparable data for {period_label}."
    history = f"{label} was {previous:.2f}% in {period_label}."
    if previous < threshold:
        change = "reached" if current == threshold else "crossed"
        return f"{history} It has {change} the {threshold:.2f}% threshold this month."
    if current == threshold and previous > threshold:
        return f"{history} It has fallen to the {threshold:.2f}% threshold."
    trend = "higher" if round(current, 2) > round(previous, 2) else "lower" if round(current, 2) < round(previous, 2) else "unchanged"
    return f"{history} It is {trend} this month and remains {cutoff}."


def _product_key(row: dict[str, Any]) -> str:
    sku = str(row.get("sku") or row.get("SKU") or "").strip().lower()
    name = str(row.get("product_name") or row.get("Product Name") or "").strip().lower()
    return f"sku:{sku}" if sku else f"product:{name}" if name else ""


def _return_quantity_and_rate(row: dict[str, Any]) -> tuple[float, float, float]:
    quantity = abs(_first_number(row, "return_rate_base_quantity", "quantity", "total_quantity"))
    returns = abs(_first_number(row, "return_quantity", "returned_quantity"))
    return quantity, returns, returns / quantity * 100.0 if quantity else 0.0


def build_action_items(
    *,
    inventory: dict[str, Any],
    live: dict[str, Any],
    dispatch: dict[str, Any] | None = None,
    thresholds: ActionItemThresholds | None = None,
    observations: dict[str, float] | None = None,
    previous_live: dict[str, Any] | None = None,
    previous_inventory: dict[str, Any] | None = None,
    previous_period: date | None = None,
) -> list[dict[str, Any]]:
    """Build the stable, UI-ready ActionItem contract from compact facts."""
    items: list[dict[str, Any]] = []
    thresholds = thresholds if thresholds is not None else DEFAULT_ACTION_ITEM_THRESHOLDS
    rows = live.get("rows") or []
    previous_live = previous_live or {}
    previous_rows = previous_live.get("rows") or []
    previous_metrics = _get_action_item_source_metrics(previous_live)
    previous_label = f"{previous_period:%B %Y}" if previous_period else "the previous month"
    symbol = (live.get("currency") or {}).get("symbol") or "$"

    dispatch = dispatch or {}
    dispatch_product_count = int(_number(dispatch.get("product_count")))
    if dispatch.get("loaded") and dispatch_product_count > 0:
        air_dispatch = _number(dispatch.get("air_dispatch"))
        sea_dispatch = _number(dispatch.get("sea_dispatch"))
        aged_now = inventory.get("reported_aged_units")
        items.append({
            "id": "dispatch-required",
            "category": "Inventory & Dispatch",
            "priority": "Critical",
            "title": "Dispatch plan requires action",
            "reason": (
                f"The current inventory snapshot has {aged_now:,.0f} units aged 181 days or more."
                if aged_now is not None else "Review which shipments need to go by air or sea."
            ),
            "metrics": [
                {"value": f"{air_dispatch:,.0f}", "label": "Air dispatch"},
                {"value": f"{sea_dispatch:,.0f}", "label": "Sea dispatch"},
                {"value": str(dispatch_product_count), "label": "Products"},
            ],
            "action": "Review dispatch",
            "affected_skus": dispatch.get("affected_skus") or [],
            "air_dispatch_sku_count": int(_number(dispatch.get("air_dispatch_sku_count"))),
            "sea_dispatch_sku_count": int(_number(dispatch.get("sea_dispatch_sku_count"))),
        })

    high_alert_items = inventory.get("high_alert_items") or []
    if high_alert_items:
        affected_average = _number(inventory.get("average_coverage_ratio"))
        affected_count = int(_number(inventory.get("high_alert_sku_count"))) or len(high_alert_items)
        threshold = _number(inventory.get("high_alert_threshold"))
        prior_coverage_count = previous_inventory.get("high_alert_sku_count") if previous_inventory else None
        items.append({
            "id": "inventory-coverage-risk",
            "category": "Inventory & Dispatch",
            "priority": "Critical" if affected_average < 1 else "High",
            "title": "Inventory coverage needs action",
            "reason": (
                f"{previous_label}: {prior_coverage_count:,} SKU{'s were' if prior_coverage_count != 1 else ' was'} at or below the replenishment threshold."
                if prior_coverage_count is not None else f"Stock coverage needs review. No comparable data for {previous_label}."
            ),
            "metrics": [
                {"value": str(affected_count), "label": "Affected SKUs"},
                {"value": f"{affected_average:.0f} mo", "label": "Affected avg"},
                {"value": f"{threshold:.0f} mo", "label": "Threshold"},
            ],
            "action": "Plan replenishment",
            "affected_skus": [item.get("sku") for item in high_alert_items if item.get("sku")],
        })

    age_totals = inventory.get("age_totals") or {}
    liquidate_items = inventory.get("liquidate_items") or []

    units_181_270 = _number(
        age_totals.get("inv-age-181-to-270-days")
    )

    units_271_365 = _number(
        age_totals.get("inv-age-271-to-365-days")
    )

    units_365_plus = _number(
        age_totals.get("inv-age-365-plus-days")
    )

    total_aged_units = units_181_270 + units_271_365 + units_365_plus

    # Match the ageing table's "% of Total" calculation:
    # inventory aged 181+ days / complete inventory (sellable + unsellable) * 100.
    total_inventory_units = _number(inventory.get("age_inventory_total"))
    # Match the percentages displayed in the ageing table exactly:
    # calculate each 181+ bucket percentage, round each to 2 decimals,
    # then add them together. This avoids a 0.01 difference caused by
    # rounding only after aggregating all aged units.
    if total_inventory_units > 0:
        pct_181_270 = round((units_181_270 / total_inventory_units) * 100.0, 2)
        pct_271_365 = round((units_271_365 / total_inventory_units) * 100.0, 2)
        pct_365_plus = round((units_365_plus / total_inventory_units) * 100.0, 2)
        aged_percent_of_total = pct_181_270 + pct_271_365 + pct_365_plus
    else:
        aged_percent_of_total = 0.0

    if liquidate_items and total_aged_units > 0:
        aged_before = inventory.get("previous_aged_units")
        items.append({
            "id": "aged-inventory",
            "category": "Inventory & Dispatch",
            "priority": "High" if units_365_plus > 0 else "Medium",
            "title": "Aged inventory requires a clearance plan",
            "reason": (
                f"{previous_label}: {aged_before:,.0f} inventory units were aged 181 days or more."
                if aged_before is not None else f"Review older stock for clearance. No comparable data for {previous_label}."
            ),
            "metrics": [
                {
                    "value": f"{aged_percent_of_total:.2f}%",
                    "label": "% of inventory",
                },
                {
                    "value": f"{total_aged_units:,.0f}",
                    "label": "Aged units",
                },
                {
                    "value": str(len(liquidate_items)),
                    "label": "Products",
                },
            ],
            "action": "Plan liquidation",
            "affected_skus": [
                item.get("sku") or item.get("SKU")
                for item in liquidate_items
                if item.get("sku") or item.get("SKU")
            ],
        })

    # One authoritative source for the Ads action item and the frontend card.
    source_metrics = _get_action_item_source_metrics(live)
    net_sales = source_metrics["net_sales"]
    ads_spend = source_metrics["ads_spend"]
    tacos = source_metrics["tacos"]

    # Product drill-down for the Ads action item.
    # The portfolio action still triggers from the authoritative total TACoS, while
    # the click-through table is narrowed to SKUs that meet the same threshold.
    ads_tacos_threshold = thresholds["tacos_percent"]
    ads_affected_skus: list[str] = []
    ads_affected_products: list[str] = []

    for row in rows:
        sku = str(row.get("sku") or row.get("SKU") or "").strip()
        product_name = str(
            row.get("product_name")
            or row.get("Product Name")
            or ""
        ).strip()
        # Country rows are SKU based. Global rows are aggregated by product_name
        # and deliberately have a blank SKU, so keep either identifier.
        if not sku and not product_name:
            continue

        row_net_sales = abs(_first_number(row, "net_sales", "Net Sales"))
        row_ads_spend = abs(
            _first_number(
                row,
                "total_ads",
                "ads_spend",
                "advertising",
            )
        )

        # Some productwise payloads expose the ad components instead of ads_spend.
        if row_ads_spend == 0:
            row_ads_spend = (
                abs(_number(row.get("product_spend")))
                + abs(_number(row.get("display_spend")))
                + abs(_number(row.get("brand_spend")))
            )

        # Product TACoS used by the focused view must match the table/diagnosis:

        # total product ad spend / product net sales * 100.

        # Do not prefer a stored row TACoS field here because it can be stale or

        # calculated from a different source, which previously allowed products

        # below the threshold into affected_skus.

        row_tacos = (

            row_ads_spend / row_net_sales * 100.0

            if row_net_sales > 0

            else 0.0

        )
        if row_tacos > 0 and row_tacos >= ads_tacos_threshold:
            if sku:
                ads_affected_skus.append(sku)
            if product_name:
                ads_affected_products.append(product_name)

    # Keep the response stable and avoid duplicate focused-view identifiers.
    ads_affected_skus = list(dict.fromkeys(ads_affected_skus))
    ads_affected_products = list(dict.fromkeys(ads_affected_products))

    if ads_spend and tacos > 0 and tacos >= ads_tacos_threshold:
        previous_tacos = None
        if previous_metrics["net_sales"] > 0:
            previous_tacos = previous_metrics["tacos"] or abs(previous_metrics["ads_spend"]) / previous_metrics["net_sales"] * 100
        items.append({
            "id": "ads-efficiency",
            "category": "Ads",
            "priority": "Critical" if tacos >= 25 else "High",
            "title": "Advertising efficiency needs attention",
            "reason": _rate_reason("TACoS", previous_tacos, tacos, ads_tacos_threshold, previous_label),
            "metrics": [
                {"value": f"{tacos:.2f}%", "label": "TACoS"},
                {"value": _money(abs(ads_spend), symbol), "label": "Ad spend"},
                {"value": _money(net_sales, symbol), "label": "Net sales"},
            ],
            "action": "Optimize campaigns",
            "triggerThresholds": {"ads-efficiency": ads_tacos_threshold},
            "affected_skus": ads_affected_skus,
            "affected_products": ads_affected_products,
        })

    rebate_threshold = thresholds["promotional_rebate_percent"]
    portfolio_rebate_rate, rebate_amount = _promo_rate_and_amount(live, net_sales)
    high_rebate_rows = sorted(
        (row for row in rows if 0 < abs(_number(row.get("promotional_rebates_percentage")))
         and abs(_number(row.get("promotional_rebates_percentage"))) >= rebate_threshold),
        key=lambda row: abs(_number(row["promotional_rebates_percentage"])),
        reverse=True,
    )
    portfolio_rebate_triggered = portfolio_rebate_rate > 0 and portfolio_rebate_rate >= rebate_threshold
    if portfolio_rebate_triggered or high_rebate_rows:
        if portfolio_rebate_triggered:
            previous_net_sales = previous_metrics["net_sales"]
            previous_rate = _promo_rate_and_amount(previous_live, previous_net_sales)[0] if previous_net_sales > 0 else None
            reason = _rate_reason("Promo rate", previous_rate, portfolio_rebate_rate, rebate_threshold, previous_label)
            metrics = [
                {"value": f"{portfolio_rebate_rate:.2f}%", "label": "Promo %"},
                {"value": _money(rebate_amount, symbol), "label": "Promotional rebates"},
                {"value": _money(net_sales, symbol), "label": "Net sales"},
            ]
        else:
            top = high_rebate_rows[0]
            product_name = str(top.get("product_name") or top.get("Product Name") or top.get("sku") or "A product")
            rate = abs(_number(top["promotional_rebates_percentage"]))
            key = _product_key(top)
            prior_product = next((row for row in previous_rows if key and _product_key(row) == key), None)
            previous_rate = None
            if prior_product:
                if _has_reported_metric([prior_product], "promotional_rebates_percentage"):
                    previous_rate = abs(_number(prior_product.get("promotional_rebates_percentage")))
                elif _number(prior_product.get("net_sales")) > 0 and _has_reported_metric([prior_product], "promotional_rebates"):
                    previous_rate = _promo_rate_and_amount({"totals": prior_product}, _number(prior_product["net_sales"]))[0]
            reason = _rate_reason(f"{product_name}'s promo rate", previous_rate, rate, rebate_threshold, previous_label)
            metrics = [
                {"value": f"{rate:.2f}%", "label": "Promo %"},
                {"value": product_name, "label": "Product"},
                {"value": _money(abs(_number(top.get("net_sales"))), symbol), "label": "Net sales"},
            ]
        items.append({
            "id": "promotional-rebates",
            "category": "Finance",
            "priority": "High",
            "title": "Promotional rebate leakage",
            "reason": reason,
            "metrics": metrics,
            "action": "Review promotions",
            "triggerThresholds": {"promotional-rebates": rebate_threshold},
            "affected_skus": list(dict.fromkeys(str(row["sku"]) for row in high_rebate_rows if row.get("sku"))),
            "affected_products": list(dict.fromkeys(
                str(row.get("product_name") or row.get("Product Name"))
                for row in high_rebate_rows if row.get("product_name") or row.get("Product Name")
            )),
        })

    cm2_threshold = thresholds.get("cm2_margin_percent", DEFAULT_ACTION_ITEM_THRESHOLDS["cm2_margin_percent"])
    cm2_rows = [(row, margin) for row in rows if (margin := _cm2_margin(row)) is not None]
    if observations is not None and cm2_rows and len(cm2_rows) == len(rows):
        observations["negative-profit-skus"] = min(margin for _, margin in cm2_rows)

    below_cm2_threshold = sorted(
        ((row, margin) for row, margin in cm2_rows if margin < cm2_threshold),
        key=lambda item: item[1],
    )
    if below_cm2_threshold:
        total_loss = -sum(min(0, _first_number(row, "cm2_profit", "total_cm2_profit")) for row, _ in below_cm2_threshold)
        worst_product, lowest_margin = below_cm2_threshold[0]
        previous_margins = [margin for row in previous_rows if (margin := _cm2_margin(row)) is not None]
        previous_count = sum(margin < cm2_threshold for margin in previous_margins)
        cutoff = f"{cm2_threshold:g}%"

        items.append({
            "id": "negative-profit-skus",
            "category": "Finance",
            "priority": "High" if len(below_cm2_threshold) >= 5 or total_loss >= 1000 else "Medium",
            "title": f"SKUs below {cutoff} CM2 margin",
            "reason": (
                f"{previous_label}: {previous_count:,} SKU{'s' if previous_count != 1 else ''} below {cutoff} CM2 margin."
                if previous_margins else f"No comparable CM2 margin data for {previous_label}."
            ),
            "metrics": [
                {"value": str(len(below_cm2_threshold)), "label": "SKUs"},
                {"value": f"{lowest_margin:.2f}%", "label": "Lowest CM2 margin"} if cm2_threshold else
                {"value": _money(total_loss, symbol), "label": "Total loss"},
                {
                    "value": str(worst_product.get("product_name") or worst_product.get("Product Name") or "—"),
                    "label": "Lowest CM2 Product",
                },
            ],
            "action": "Reprice / pause",
            "triggerThresholds": {"negative-profit-skus": cm2_threshold},
            "affected_skus": list(dict.fromkeys(
                sku for row, _ in below_cm2_threshold if (sku := str(row.get("sku") or row.get("SKU") or "").strip())
            )),
            "affected_products": list(dict.fromkeys(
                name for row, _ in below_cm2_threshold if not str(row.get("sku") or row.get("SKU") or "").strip()
                and (name := str(row.get("product_name") or row.get("Product Name") or "").strip())
            )),
        })
    return_rows: list[tuple[dict[str, Any], float, float, float]] = []
    return_threshold = thresholds["return_rate_percent"]
    highest_return_rate = 0.0

    for row in rows:
        quantity, returns, rate = _return_quantity_and_rate(row)
        highest_return_rate = max(highest_return_rate, rate)
        if rate > return_threshold:
            return_rows.append((row, returns, rate, quantity))


    if return_rows:
        product_count = len(return_rows)
        return_quantity_sum = sum(
            returns for _row, returns, _rate, _quantity in return_rows
        )
        return_quantity_base = sum(
            quantity for _row, _returns, _rate, quantity in return_rows
        )
        aggregate_return_rate = (
            return_quantity_sum / return_quantity_base * 100.0
            if return_quantity_base
            else 0.0
        )
        prior_returns = [
            _return_quantity_and_rate(row) for row in previous_rows
            if _has_reported_metric([row], "return_quantity", "returned_quantity")
        ]
        prior_breaches = [(units, returns) for units, returns, rate in prior_returns if rate > return_threshold]
        if prior_breaches:
            prior_rate = sum(returns for _, returns in prior_breaches) / sum(units for units, _ in prior_breaches) * 100
            prior_count = len(prior_breaches)
            reason = (
                f"{previous_label}: {prior_count:,} product{'s' if prior_count != 1 else ''} exceeded the "
                f"{return_threshold:.2f}% threshold, with a combined return rate of {prior_rate:.2f}%."
            )
        elif any(units > 0 for units, _, _ in prior_returns):
            reason = f"No products exceeded the {return_threshold:.2f}% return-rate threshold in {previous_label}."
        else:
            reason = f"Product returns exceed the {return_threshold:.2f}% threshold. No comparable data for {previous_label}."

        items.append({
            "id": "high-return-rate",
            "category": "Returns",
            "priority": "High" if aggregate_return_rate >= 5 else "Medium",
            "title": "Product returns",
            "reason": reason,
            "metrics": [
                {"value": f"{aggregate_return_rate:.2f}%", "label": "Return rate"},
                {
                    "value": str(product_count),
                    "label": "Products",
                },
                {
                    "value": f"{return_quantity_sum:,.0f}",
                    "label": "Return qty",
                },
            ],
            "action": "Inspect root cause",
            "triggerThresholds": {"high-return-rate": return_threshold},
            "affected_skus": [
                str(row.get("sku"))
                for row, _returns, _rate, _quantity in return_rows
                if row.get("sku")
            ],
            "affected_products": list(dict.fromkeys(
                str(row.get("product_name") or row.get("Product Name") or "").strip()
                for row, _returns, _rate, _quantity in return_rows
                if str(row.get("product_name") or row.get("Product Name") or "").strip()
            )),
        })

    if observations is not None:
        observations.update({
            "ads-efficiency": tacos if ads_spend else 0.0,
            "promotional-rebates": max(portfolio_rebate_rate, max(
                (abs(_number(row.get("promotional_rebates_percentage"))) for row in rows), default=0.0
            )),
            "high-return-rate": highest_return_rate,
        })
    items.sort(key=lambda item: PRIORITY_ORDER.get(item.get("priority"), 99))
    return items


def _load_monthly_charge_totals(
    user_id: int, country: str, periods: list[date],
) -> dict[date, dict[str, float]]:
    suffix = "_table" if country == "global" else ""
    tables = [f"skuwisemonthly_{user_id}_{country}_{period:%B%Y}{suffix}".lower() for period in periods]
    with engine_hist.connect() as conn:
        existing_tables = set(conn.execute(text("""
            SELECT tablename FROM pg_catalog.pg_tables
            WHERE schemaname = 'public' AND tablename IN :tables
        """).bindparams(bindparam("tables", expanding=True)), {"tables": tables}).scalars())
        # An absent current month cannot produce an alert, regardless of history.
        if tables[0] not in existing_tables:
            return {}
        queries = [
            f"""(
                SELECT {month_index} AS month_index, to_jsonb(row_data) AS source
                FROM public."{table}" row_data
                WHERE lower(trim(coalesce(sku, ''))) IN ('total', 'totals', 'grand total', 'grand_total')
                   OR lower(trim(coalesce(product_name, ''))) IN ('total', 'totals', 'grand total', 'grand_total')
                LIMIT 1
            )"""
            for month_index, table in enumerate(tables) if table in existing_tables
        ]
        return {
            periods[index]: _read_monthly_charge_totals(source)
            for index, source in conn.execute(text(" UNION ALL ".join(queries)))
        }


def _read_monthly_charge_totals(source: dict[str, Any]) -> dict[str, float]:
    totals = {}
    for key, (_, aliases) in MONTHLY_CHARGES.items():
        value = _reported_number(source, *aliases)
        if value is None and key == "storage-fees":
            short_term = _reported_number(source, "short_term_storage_fee")
            long_term = _reported_number(source, "long_term_storage_fee")
            awd = _reported_number(source, "awd_storage_fee")
            if any(component is not None for component in (short_term, long_term, awd)):
                value = (short_term or 0) + (long_term or 0) + (awd or 0)
        if value is None and key == "inventory-charges":
            disposal = _reported_number(source, "fba_disposal")
            if disposal is not None:
                value = abs(disposal) - abs(_number(source.get("lost_total")))
        if value is not None:
            totals[key] = max(0.0, value) if key == "inventory-charges" else abs(value)
    return totals


def _charge_baseline_window(period: date, setting: str) -> tuple[int, str]:
    if setting == "last_12_months":
        return 12, "Last 12 months"
    if setting == "last_6_months" or period.month == 1:
        return 6, "Last 6 months"
    return period.month - 1, f"Current year ({period.year})"


def _build_charge_actions(
    user_id: int, country: str, period: date, symbol: str, baseline: str,
) -> tuple[list[dict[str, Any]], list[str]]:
    month_count, comparison_label = _charge_baseline_window(period, baseline)
    periods = [period]
    for _ in range(month_count):
        periods.append((periods[-1] - timedelta(days=1)).replace(day=1))
    monthly_totals = _load_monthly_charge_totals(user_id, country, periods)
    current = monthly_totals.get(period, {})

    items = []
    verified = []
    threshold = Decimal(str(ACTION_THRESHOLDS["charge_increase_percent"]))
    multiplier = 1 + threshold / 100
    cents = Decimal("0.01")
    for key, (label, _) in MONTHLY_CHARGES.items():
        if key not in current:
            continue
        reported = [
            Decimal(str(value)).quantize(cents, rounding=ROUND_HALF_UP)
            for month in periods[1:]
            if (value := monthly_totals.get(month, {}).get(key)) is not None
        ]
        baseline_total = sum(reported, Decimal(0))
        if baseline_total <= 0:
            continue
        action_id = f"{key}-increase"
        verified.append(action_id)
        now = Decimal(str(current[key])).quantize(cents, rounding=ROUND_HALF_UP)
        if now * len(reported) <= baseline_total * multiplier:
            continue
        average = baseline_total / len(reported)
        increase = (now * len(reported) / baseline_total - 1) * 100
        sample = f"{len(reported)} reported month{'s' if len(reported) != 1 else ''}"
        items.append({
            "id": action_id,
            "category": "Finance",
            "priority": "Medium",
            "title": f"{label} increased",
            "reason": f"{comparison_label} average was {_money(average, symbol)} across {sample}. The increase exceeds the {threshold:.0f}% threshold.",
            "metrics": [
                {"value": f"+{increase:.2f}%", "label": "Increase"},
                {"value": _money(now, symbol), "label": "Current month"},
                {"value": _money(average * multiplier, symbol), "label": "Alert limit"},
            ],
            "action": "Review P&L",
        })
    return items, verified


def _load_new_sku_actions(user_id, country, month, year, live_rows, previous_rows_by_market, previous_period):
    try:
        pending = detect_stocked_amazon_skus(db.engine, user_id, month, year, include_stock=True)
    except SQLAlchemyError:
        return None

    grouped: dict[str, dict[str, float]] = {}
    for row in pending:
        market = "ca" if row["country"] == "canada" else row["country"]
        if country == "global" or market == country:
            grouped.setdefault(market, {})[row["sku"].upper()] = row["total_stock"]

    items = []
    for market, stock_by_sku in sorted(grouped.items()):
        skus = sorted(stock_by_sku)
        rows = live_rows
        if country == "global":
            rows, _, _ = fetch_current_ai_values_from_skuwisemonthly(
                user_id=user_id, country=market, curr_end=_period_end(month, year)
            )
        net_sales = sum(
            _number(row.get("net_sales")) for row in rows
            if str(row.get("sku") or "").strip().upper() in stock_by_sku
        )
        symbol = {"uk": "£", "ca": "CA$"}.get(market, "$")
        prior_rows = previous_rows_by_market.get(market, [])
        prior_sku_sales = [
            _number(row.get("net_sales")) for row in prior_rows
            if str(row.get("sku") or "").strip().upper() in stock_by_sku
            and _has_reported_metric([row], "net_sales")
        ]
        prior_label = f"{previous_period:%B %Y}"
        reason = "Add the product name and landing cost for these SKUs."
        if prior_sku_sales:
            reason = f"These SKUs had {_money(sum(prior_sku_sales), symbol)} in recorded net sales in {prior_label}. {reason}"
        elif prior_rows:
            reason = f"No net sales were recorded for these SKUs in {prior_label}. {reason}"
        items.append({
            "id": f"new-skus-{market}-{sha256(json.dumps(skus).encode()).hexdigest()[:16]}",
            "category": "Inventory & Dispatch",
            "priority": "High",
            "title": f"New SKUs need details in {market.upper()}",
            "reason": reason,
            "metrics": [
                {"value": f"{len(skus):,}", "label": "New SKUs"},
                {"value": f"{sum(stock_by_sku.values()):,.0f}", "label": "In Stock"},
                {"value": _money(net_sales, symbol) if rows else "—", "label": "Net sales"},
            ],
            "action": "Upload sheet",
            "actionHref": f"/objectives-targets/{market}/{month}/{year}?tab=settings_configuration",
            "affected_skus": skus,
        })
    return items


def get_dashboard_action_items(
    *,
    user_id: int | str,
    country: str,
    month: str,
    year: int,
    start_day: int | None = None,
    end_day: int | None = None,
    inventory_summary_only: bool = False,
) -> dict[str, Any]:
    normalized_country = str(country or "").strip().lower()
    if normalized_country not in {"uk", "us", "ca", "global"}:
        raise ValueError("country_key must be one of: uk, us, ca, global")

    normalized_month = month_name[_month_number(month)].lower()
    period = date(int(year), _month_number(normalized_month), 1)
    previous_period = period - timedelta(days=1)
    inventory = _load_inventory_facts(
        user_id=str(user_id),
        country=normalized_country,
        month=normalized_month,
        year=int(year),
    )
    live = _load_live_rows(
        user_id=int(user_id),
        country=normalized_country,
        month=normalized_month,
        year=int(year),
        start_day=start_day,
        end_day=end_day,
    )
    dispatch = _load_dispatch_facts(
        user_id=int(user_id),
        country=normalized_country,
        month=normalized_month,
        year=int(year),
    )
    previous_live = _load_previous_action_financials(int(user_id), normalized_country, previous_period) if (
        not inventory_summary_only and live.get("loaded")
    ) else {}
    new_sku_actions = [] if inventory_summary_only else _load_new_sku_actions(
        int(user_id), normalized_country, normalized_month, int(year), live.get("rows") or [],
        previous_live.get("rows_by_market") or {}, previous_period,
    )
    if (
        not inventory.get("loaded")
        and not live.get("loaded")
        and not dispatch.get("loaded")
        and not new_sku_actions
    ):
        raise RuntimeError("No action-item source data is available for the selected period")

    thresholds = DEFAULT_ACTION_ITEM_THRESHOLDS if inventory_summary_only else get_action_item_thresholds(
        int(user_id), normalized_country
    )
    previous_inventory = None
    country_count = len(GLOBAL_COUNTRIES) if normalized_country == "global" else 1
    if not inventory_summary_only and inventory.get("high_alert_items"):
        prior_snapshot = _load_inventory_facts(
            user_id=str(user_id), country=normalized_country,
            month=month_name[previous_period.month].lower(), year=previous_period.year,
            include_age_history=False,
        )
        if len(prior_snapshot.get("current_countries") or []) == country_count:
            previous_inventory = prior_snapshot
    observations: dict[str, float] = {}
    items = build_action_items(
        inventory=inventory,
        live=live,
        dispatch=dispatch,
        thresholds=thresholds,
        observations=observations,
        previous_live=previous_live,
        previous_inventory=previous_inventory,
        previous_period=previous_period,
    )
    items.extend(new_sku_actions or [])
    verified_action_ids = []
    inventory_complete = len(inventory.get("current_countries") or []) == country_count
    if dispatch.get("complete"):
        verified_action_ids.append("dispatch-required")
    if inventory_complete:
        verified_action_ids.append("inventory-coverage-risk")
        if inventory.get("age_loaded") and inventory.get("age_totals") and not inventory.get("errors"):
            verified_action_ids.append("aged-inventory")
    if not inventory_summary_only and new_sku_actions is not None:
        verified_action_ids.extend(f"new-skus-{market}" for market in inventory.get("stock_checked_countries") or [])
    if live.get("loaded") and not live.get("errors"):
        rows = live.get("rows") or []
        totals = live.get("totals") or {}
        portfolio = [totals, live.get("aligned_totals") or {}, live.get("fee_totals") or {}]
        if _has_reported_metric([totals], "tacos_total_advertising_cost_of_sale", "tacos") and (
            _has_reported_metric(portfolio, "total_ads", "ads_spend", "advertising")
            or _has_reported_metric(rows, "total_ads", "ads_spend", "advertising")
        ):
            verified_action_ids.append("ads-efficiency")
        if _has_reported_metric(portfolio, "promotional_rebates") or _has_reported_metric(
            rows, "promotional_rebates", "promotional_rebates_percentage"
        ):
            verified_action_ids.append("promotional-rebates")
        if "negative-profit-skus" in observations:
            verified_action_ids.append("negative-profit-skus")
        if rows and all(
            _has_reported_metric([row], "return_quantity", "returned_quantity")
            and _has_reported_metric([row], "return_rate_base_quantity", "quantity", "total_quantity")
            for row in rows
        ):
            verified_action_ids.append("high-return-rate")
    if not inventory_summary_only:
        try:
            charge_items, verified_charges = _build_charge_actions(
                int(user_id), normalized_country, period,
                (live.get("currency") or {}).get("symbol", "$"), thresholds["charge_baseline"],
            )
            items.extend(charge_items)
            verified_action_ids.extend(verified_charges)
        except SQLAlchemyError:
            pass
    items.sort(key=lambda item: PRIORITY_ORDER.get(item.get("priority"), 99))
    source_metrics = _get_action_item_source_metrics(live)
    inventory_summary_overview = _build_inventory_summary_overview(
        inventory,
        dispatch,
        items,
    )

    return {
        "success": True,
        "period": {
            "country": normalized_country,
            "month": normalized_month,
            "year": int(year),
            "start_day": start_day,
            "end_day": end_day,
        },
        "currency": live.get("currency") or {"code": "USD", "symbol": "$"},
        "source_metrics": source_metrics,
        "inventory_summary_overview": inventory_summary_overview,
        "items": items,
        "action_item_thresholds": thresholds,
        "threshold_observations": observations,
        "verified_action_ids": verified_action_ids,
        "total_items": len(items),
        "partial": not (inventory.get("loaded") and live.get("loaded")),
        "source_status": {
            "inventory_current": bool(inventory.get("loaded")),
            "inventory_current_age_summary": bool(inventory.get("age_loaded")),
            "live_mtd_bi": bool(live.get("loaded")),
            "dispatch": bool(dispatch.get("loaded")),
        },
        "source_errors": {
            "inventory": inventory.get("errors") or [],
            "live_bi": live.get("errors") or [],
            "dispatch": dispatch.get("errors") or [],
        },
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
