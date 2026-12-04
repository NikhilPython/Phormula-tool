"""Persist the four planning reports as period-specific, queryable SKU rows."""

from datetime import datetime, timezone
from collections import Counter
from hashlib import sha256
from io import BytesIO
import logging
import re

import pandas as pd
from sqlalchemy import Column, DateTime, Integer, MetaData, Numeric, Table, Text, inspect, text

logger = logging.getLogger(__name__)


def complete_inventory_table_name(user_id, country):
    if not re.fullmatch(r"[1-9][0-9]*", str(user_id)):
        raise ValueError("Invalid inventory user ID")
    if country not in {"us", "uk", "canada"}:
        raise ValueError("Unsupported inventory country")
    name = f"complete_{user_id}_{country}_inventory"
    if len(name) > 63:
        raise ValueError("Inventory table name is too long")
    return name


def _column_name(section, label):
    name = section + "_" + re.sub(r"[^a-z0-9]+", "_", str(label).lower()).strip("_")
    # PostgreSQL truncates identifiers after 63 bytes. Keep long names distinct.
    return name if len(name) <= 63 else name[:50] + "_" + sha256(name.encode()).hexdigest()[:12]


def _column_names(section, labels):
    """Disambiguate punctuation/case variants without depending on source order."""
    labels = [str(label) for label in labels]
    names = [_column_name(section, label) for label in labels]
    counts = Counter(names)
    return [name if counts[name] == 1 else
            name[:50] + "_" + sha256(label.encode()).hexdigest()[:12]
            for label, name in zip(labels, names)]


def _sku_rows(frame):
    frame = frame.copy().rename(columns={"SKU": "sku"})
    if "sku" not in frame:
        raise ValueError("Inventory report is missing SKU")
    frame["sku"] = frame["sku"].fillna("").astype(str).str.strip().str.upper()
    frame = frame[~frame["sku"].isin({"", "TOTAL", "NAN", "NONE"})]
    for name in ("Product Name", "product_name"):
        if name in frame:
            frame = frame[frame[name].fillna("").astype(str).str.strip().str.upper() != "TOTAL"]
    if frame["sku"].duplicated().any():
        raise ValueError("Duplicate SKU in complete inventory source")
    return frame.set_index("sku")


def _master_identity(master, country):
    sku_column = f"sku_{country}"
    if sku_column not in master:
        raise ValueError(f"SKU sheet is missing {sku_column}")
    identity = pd.DataFrame(index=master.index)
    identity["sku"] = master[sku_column].fillna("").astype(str).str.strip().str.upper()
    identity["product_name"] = master.get("product_name", identity["sku"])
    identity["asin"] = master.get(f"asin_{country}", master.get("asin", pd.Series(index=master.index, dtype=object)))
    identity["s_no"] = pd.to_numeric(master.get("s_no", pd.Series(range(1, len(master) + 1), index=master.index)), errors="coerce")
    identity = identity[~identity["sku"].isin({"", "TOTAL", "NAN", "NONE"})].copy()
    if identity["sku"].duplicated().any():
        raise ValueError(f"Duplicate {sku_column} in SKU sheet")
    identity["product_name"] = identity["product_name"].fillna(identity["sku"])
    return identity.set_index("sku").sort_values("s_no", kind="stable")


def _excluded_source_column(label, country):
    label = re.sub(r"[^a-z0-9]+", "_", str(label).lower()).strip("_")
    if label.startswith("__"):
        return True
    if label in {"sku", "asin", f"sku_{country}", f"asin_{country}", "sno", "s_no", "product_name", "product_name_db"}:
        return True
    return bool(set(label.split("_")) & ({"us", "uk", "canada"} - {country}))


def _obsolete_column(name, country):
    if name in {"sku", "product_name", "asin", "s_no"}:
        return False
    if set(name.split("_")) & ({"us", "uk", "canada"} - {country}):
        return True
    return bool(re.fullmatch(r"(?:forecast|inventory|dispatch|po)_(?:product_name(?:_db)?(?:_[0-9a-f]{12})?|asin|sno|s_no|sku)", name))


def build_complete_inventory_rows(forecast, dispatch, inventory, purchase_order, master, country):
    """The selected marketplace's SKU sheet defines identities and allowed rows."""
    identity = _master_identity(master, country)
    sections = []
    for section, frame in (("forecast", forecast), ("inventory", inventory),
                           ("dispatch", dispatch), ("po", purchase_order)):
        if frame.empty:
            continue
        sku_column = "sku" if "sku" in frame else "SKU"
        if sku_column not in frame:
            raise ValueError("Inventory report is missing SKU")
        keys = frame[sku_column].fillna("").astype(str).str.strip().str.upper()
        frame = frame.loc[keys.isin(identity.index)].copy()
        frame = _sku_rows(frame)
        frame = frame[[c for c in frame if not str(c).startswith("__")
                       and not _excluded_source_column(c, country)]].copy()
        frame.columns = _column_names(section, frame.columns)
        if frame.columns.duplicated().any():
            raise ValueError("Conflicting complete inventory column names")
        sections.append(frame)
    result = identity.join(pd.concat(sections, axis=1), how="left") if sections else identity
    return result.reset_index()[["s_no", "product_name", "sku", "asin"] +
                                [c for c in result if c not in {"s_no", "product_name", "asin"}]]


def _inventory_report_totals(inventory_rows):
    """Storage fees can be recorded only on the monthly report's Total row."""
    for row in inventory_rows:
        sku = str(row.get("SKU") or row.get("sku") or "").strip().upper()
        product = str(row.get("Product Name") or row.get("product_name") or "").strip().upper()
        if sku not in {"TOTAL", "GRAND TOTAL", "GRAND_TOTAL"} and product not in {"TOTAL", "GRAND TOTAL"}:
            continue
        value = row.get("estimated-storage-cost-next-month")
        if value is None or str(value).strip() in {"", "-"}:
            continue
        value = pd.to_numeric(str(value).replace(",", ""), errors="coerce")
        if pd.notna(value):
            return {"inventory_estimated_storage_cost_next_month": value}
    return {}


def _with_total(rows, report_totals=None):
    rows = rows[rows["sku"].astype(str).str.upper() != "TOTAL"].copy()
    total = {name: None for name in rows}
    total.update(sku="TOTAL", product_name="Total")
    if "s_no" in rows:
        serials = pd.to_numeric(rows["s_no"], errors="coerce")
        total["s_no"] = int(serials.max()) + 1 if serials.notna().any() else len(rows) + 1
    for name in rows:
        # Rank, unit price, identifiers and ratios are not additive.
        if (name in {"s_no", "product_name", "sku", "asin"}
                or any(token in name for token in ("ratio", "coverage", "rank", "cost_per_unit", "user_id"))):
            continue
        values = rows[name].replace({"-": None, "": None})
        numeric = pd.to_numeric(values, errors="coerce")
        if numeric.notna().any() and numeric.notna().sum() == values.notna().sum():
            total[name] = numeric.sum()
    # Preserve unallocated monthly fees without assigning invented costs to SKUs.
    storage_column = "inventory_estimated_storage_cost_next_month"
    if storage_column in rows and report_totals and storage_column in report_totals:
        total[storage_column] = report_totals[storage_column]
    sales_columns = [name for name in rows if name.startswith("inventory_current_month_units_sold_")]
    if len(sales_columns) == 1:
        sales = total.get(sales_columns[0]) or 0
        stock = total.get("inventory_total_stock")
        transit = total.get("inventory_total_transit")
        stock = total.get("dispatch_in_stock", 0) if stock is None else stock
        transit = total.get("dispatch_in_transit", 0) if transit is None else transit
        coverage = round(stock / sales, 2) if sales > 0 else 0
        coverage_with_transit = round((stock + transit) / sales, 2) if sales > 0 else 0
        for name in ("inventory_coverage_ratio_in_months", "inventory_inventory_coverage_ratio"):
            if name in rows:
                total[name] = coverage
        for name in ("inventory_coverage_ratio_current_intransit", "dispatch_inventory_coverage_ratio_before_dispatch"):
            if name in rows:
                total[name] = coverage_with_transit
    return pd.DataFrame(rows.to_dict("records") + [total], columns=rows.columns)


def save_complete_inventory(engine, user_id, country, month, year, rows, master=None, report_totals=None):
    """Replace only this period in one transaction, retaining historical periods."""
    table_name = complete_inventory_table_name(user_id, country)
    period = datetime(int(year), int(month), 1)
    rows = rows[[name for name in rows if not _obsolete_column(name, country)]].copy()
    if rows.empty or "sku" not in rows or rows["sku"].duplicated().any():
        raise ValueError("Complete inventory requires unique SKU rows")
    rows = _with_total(rows, report_totals=report_totals)
    rows["forecast_month"] = period.month
    rows["forecast_year"] = period.year
    rows["updated_at"] = datetime.now(timezone.utc)
    columns = [Column("forecast_year", Integer, primary_key=True),
               Column("forecast_month", Integer, primary_key=True),
               Column("sku", Text, primary_key=True),
               Column("updated_at", DateTime(timezone=True), nullable=False)]
    reserved = {c.name for c in columns}
    for name in rows:
        if name in reserved:
            continue
        values = rows[name].dropna()
        numeric = (not values.empty and name not in {"product_name", "asin"}
                   and pd.to_numeric(values, errors="coerce").notna().all())
        columns.append(Column(name, Numeric(24, 6) if numeric else Text))
    table = Table(table_name, MetaData(), *columns)
    with engine.begin() as conn:
        if conn.dialect.name == "postgresql":
            # Serializes first-time creation, schema growth and refreshes per table.
            conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:name))"), {"name": table_name})
        table.create(conn, checkfirst=True)
        existing = {c["name"] for c in inspect(conn).get_columns(table_name)}
        quote = conn.dialect.identifier_preparer.quote
        for name in existing:
            if _obsolete_column(name, country):
                conn.execute(text(f"ALTER TABLE {quote(table_name)} DROP COLUMN {quote(name)}"))
        for column in table.columns:
            if column.name not in existing:
                conn.execute(text(f"ALTER TABLE {quote(table_name)} ADD COLUMN "
                                  f"{quote(column.name)} {column.type.compile(dialect=conn.dialect)}"))
        # Reflect old columns too: newly introduced month columns can be absent in
        # another period, and existing text types must remain consistent on reruns.
        table = Table(table_name, MetaData(), autoload_with=conn)
        if master is not None:
            identities = _master_identity(master, country)
            conn.execute(table.delete().where(table.c.sku.not_in(list(identities.index) + ["TOTAL"])))
            for sku, identity in identities.iterrows():
                values = identity.astype(object).where(pd.notna(identity), None).to_dict()
                conn.execute(table.update().where(table.c.sku == sku).values(**values))
        conn.execute(table.delete().where(table.c.forecast_month == period.month,
                                         table.c.forecast_year == period.year))
        records = rows.astype(object).where(pd.notna(rows), None).to_dict("records")
        for record in records:
            for column in table.columns:
                value = record.get(column.name)
                if value is not None and isinstance(column.type, Text):
                    record[column.name] = str(value)
                elif value is not None and isinstance(column.type, Numeric):
                    # A ratio can become undefined after a zero-sales month.
                    # Keep the SQL numeric column and store its '-' marker as NULL.
                    if isinstance(value, str) and value.strip() in {"", "-"}:
                        record[column.name] = None
        conn.execute(table.insert(), records)
    logger.info("Saved complete inventory: table=%s period=%04d-%02d rows=%d",
                table_name, period.year, period.month, len(rows))
    return {"table_name": table_name, "record_count": len(rows)}


def persist_complete_inventory_plan(*, engine, user_id, country, month, year,
                                    forecast_bytes, dispatch, inventory_rows):
    """Use the final Dispatch plan and the same PO builder as the report route."""
    from app.utils.purchase_order import build_purchase_order_rows

    complete_inventory_table_name(user_id, country)
    master = pd.read_sql_table(f"sku_{user_id}_data_table", engine)
    purchase_order = build_purchase_order_rows(dispatch, master, country)
    with pd.ExcelFile(BytesIO(bytes(forecast_bytes))) as book:
        # Automatic workbooks include title rows; manual workbooks start at row one.
        preview = pd.read_excel(book, sheet_name=0, header=None, nrows=12)
        header = next((i for i, row in preview.iterrows()
                       if "sku" in {str(v).strip().lower() for v in row}), None)
        if header is None:
            raise ValueError("Forecast workbook is missing a SKU header")
        forecast = pd.read_excel(book, sheet_name=0, header=header)
    inventory = pd.DataFrame(inventory_rows)
    rows = build_complete_inventory_rows(forecast, dispatch, inventory, purchase_order, master, country)
    month_num = datetime.strptime(str(month).title(), "%B").month
    return save_complete_inventory(
        engine, user_id, country, month_num, year, rows, master=master,
        report_totals=_inventory_report_totals(inventory_rows),
    )
