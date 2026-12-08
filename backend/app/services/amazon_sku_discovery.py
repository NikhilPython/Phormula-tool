from logging import getLogger
from math import isfinite

from sqlalchemy import Column, DateTime, Float, Integer, MetaData, String, Table, inspect, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError

from app import db
from app.models.user_models import DetectedAmazonSku, Inventory, InventoryAged, Product


logger = getLogger(__name__)
MARKETPLACES = {"A1F83G8C2ARO7P": "uk", "ATVPDKIKX0DER": "us", "A2EUQ1WTGCTBG2": "canada"}
COUNTRIES = tuple(MARKETPLACES.values())
MISSING_VALUES = {"", "-", "--", "—", "nan", "none", "null", "n/a", "total", "grand total", "grand_total"}


def sku_master_table(user_id):
    table_name = f"sku_{int(user_id)}_data_table"
    metadata = MetaData()
    return Table(
        table_name, metadata,
        Column('id', Integer, primary_key=True),
        Column('user_id', Integer, nullable=False),
        Column('s_no', Integer, nullable=True),
        Column('product_name', String(255), nullable=True),
        Column('product_barcode_uk', String(255), nullable=True),
        Column('product_barcode_us', String(255), nullable=True),
        Column('sku_uk', String(255), nullable=True),
        Column('sku_us', String(255), nullable=True),
        Column('sku_canada', String(255), nullable=True),
        Column('asin_uk', String(255), nullable=True),
        Column('asin_us', String(255), nullable=True),
        Column('asin_canada', String(255), nullable=True),
        Column('price', Float, nullable=True),
        Column('currency', String(255), nullable=True),
        Column('local_stock_uk', Integer, nullable=True, server_default=text("0")),
        Column('local_stock_us', Integer, nullable=True, server_default=text("0")),
        Column('product_status_uk', String(32), nullable=True, server_default=text("'Active'")),
        Column('product_status_us', String(32), nullable=True, server_default=text("'Active'")),
        Column('product_status_canada', String(32), nullable=True, server_default=text("'Active'")),

        Column('last_upload_sku_file', DateTime(timezone=True), nullable=True),
    )


SKU_SHEET_COLUMNS = (
    "id", "s_no", "product_name", "product_barcode_uk", "product_barcode_us",
    "asin_uk", "asin_us", "asin_canada", "sku_uk", "sku_us", "sku_canada",
    "landing_cost", "currency", "local_stock_uk", "local_stock_us",
    "product_status_uk", "product_status_us", "product_status_canada", "last_upload_sku_file",
)


def lock_sku_sheet(conn, user_id):
    conn.execute(
        text("SELECT pg_advisory_xact_lock(hashtext(:key))"),
        {"key": f"sku_{user_id}_data_table"},
    )


def read_current_sku_rows(conn, user_id):
    table_name = f"sku_{int(user_id)}_data_table"
    inspector = inspect(conn)
    if not inspector.has_table(table_name):
        return []

    existing = {column["name"] for column in inspector.get_columns(table_name)}
    columns = []
    for name in SKU_SHEET_COLUMNS:
        stored = "price" if name == "landing_cost" else name
        default = "'Active'" if name.startswith("product_status_") else "NULL"
        columns.append(f'{stored if stored in existing else default} AS "{name}"')
    query = text(f"""
        SELECT {", ".join(columns)}
        FROM "{table_name}" WHERE user_id = :user_id
        ORDER BY s_no NULLS LAST, id
    """)
    rows = [dict(row) for row in conn.execute(query, {"user_id": user_id}).mappings()]
    for row in rows:
        cost = row["landing_cost"]
        if isinstance(cost, float) and not isfinite(cost):
            row["landing_cost"] = None
    return rows


def detect_stocked_amazon_skus(engine, user_id, month, year, *, include_stock=False):
    with engine.begin() as conn:
        lock_sku_sheet(conn, user_id)
        rows = read_current_sku_rows(conn, user_id)
        detected = sync_stocked_amazon_skus(conn, user_id, sku_master_table(user_id), rows, month, year)
        if not include_stock:
            for row in detected:
                row.pop("total_stock")
        return detected


def clean_sheet_value(value):
    value = str(value).strip() if value is not None else ""
    return value if value.casefold() not in MISSING_VALUES else ""


def has_sku_details(product_name, landing_cost):
    try:
        cost = float(landing_cost)
    except (TypeError, ValueError, OverflowError):
        return False
    return bool(clean_sheet_value(product_name)) and isfinite(cost) and cost >= 0


def _sheet_rows_by_sku(rows):
    return {
        (country, sku.upper()): row
        for row in rows
        for country in COUNTRIES
        if (sku := clean_sheet_value(row.get(f"sku_{country}")))
    }


def _stocked_skus(conn, user_id, month, year):
    inspector = inspect(conn)
    candidates = {}
    for country in COUNTRIES:
        scope = "ca" if country == "canada" else country
        name = f"currentinventory_{int(user_id)}_{scope}_{month}{year}_table"
        if not inspector.has_table(name):
            continue
        table = Table(name, MetaData(), autoload_with=conn)
        columns = {col.name.lower(): col for col in table.c}
        if not {"sku", "total_stock"}.issubset(columns):
            continue
        selected = [columns["sku"], columns["total_stock"]]
        asin_column = columns.get("asin")
        if asin_column is not None:
            selected.append(asin_column)
        for row in conn.execute(select(*selected)):
            sku = clean_sheet_value(row[0])
            try:
                stock = float(row[1])
            except (TypeError, ValueError, OverflowError):
                continue
            if not sku or len(sku) > 255 or not isfinite(stock) or stock <= 0:
                continue
            asin = clean_sheet_value(row[2]).upper() if asin_column is not None else ""
            key = country, sku.upper()
            if key not in candidates or (asin and not candidates[key]["asin"]):
                candidates[key] = {"country": country, "sku": sku, "asin": asin or None, "total_stock": stock}
    return candidates


def _fill_missing_asins(user_id, candidates):
    missing = {key for key, candidate in candidates.items() if not candidate["asin"]}
    if not missing:
        return

    sources = (
        (InventoryAged.user_id, InventoryAged.marketplace, InventoryAged.sku, InventoryAged.asin, InventoryAged.snapshot_date, InventoryAged.id),
        (Inventory.user_id, Inventory.marketplace_id, Inventory.seller_sku, Inventory.asin, Inventory.synced_at, Inventory.id),
        (Product.user_id, Product.marketplace_id, Product.sku, Product.asin, Product.id, Product.id),
    )
    with db.engines["amazon"].connect() as conn:
        for owner, marketplace, sku, asin, recency, row_id in sources:
            if not missing:
                break
            query = (
                select(marketplace, sku, asin)
                .where(owner == user_id, marketplace.in_(tuple(MARKETPLACES)), asin.is_not(None))
                .order_by(recency.desc().nulls_last(), row_id.desc())
            )
            for market, value, asin_value in conn.execute(query):
                key = MARKETPLACES[market], clean_sheet_value(value).upper()
                asin_text = clean_sheet_value(asin_value).upper()
                if key in missing and asin_text:
                    candidates[key]["asin"] = asin_text
                    missing.remove(key)


def pending_amazon_skus(conn, user_id, sku_rows):
    master_rows = _sheet_rows_by_sku(sku_rows)
    table = DetectedAmazonSku.__table__
    detections = select(table).where(table.c.user_id == user_id).order_by(
        table.c.detected_at, table.c.country, table.c.sku_key
    )
    pending = []
    for detected in conn.execute(detections):
        row = master_rows.get((detected.country, detected.sku_key), {})
        if not has_sku_details(row.get("product_name"), row.get("landing_cost")):
            pending.append({"country": detected.country, "sku": detected.sku, "asin": detected.asin})
    return pending


def sync_stocked_amazon_skus(conn, user_id, master_table, sku_rows, month, year):
    """Persist newly stocked SKUs and report only stocked rows awaiting details."""
    master_rows = _sheet_rows_by_sku(sku_rows)
    pending = {
        (entry["country"], entry["sku"].upper()): entry
        for entry in pending_amazon_skus(conn, user_id, sku_rows)
    }
    candidates = {
        key: value for key, value in _stocked_skus(conn, user_id, month, year).items()
        if key not in master_rows or key in pending
    }
    if not candidates:
        return []

    try:
        _fill_missing_asins(user_id, candidates)
    except SQLAlchemyError:
        logger.warning("Could not look up missing ASINs for user %s", user_id, exc_info=True)
    master_table.create(conn, checkfirst=True)
    columns = {column["name"] for column in inspect(conn).get_columns(master_table.name)}
    next_number = max((row.get("s_no") or 0 for row in sku_rows), default=0) + 1
    for key, candidate in candidates.items():
        country, sku_key = key
        sku_column, asin_column = f"sku_{country}", f"asin_{country}"
        existing = master_rows.get(key)
        if existing and clean_sheet_value(existing.get(asin_column)):
            candidate["asin"] = existing[asin_column]
            continue
        candidate["asin"] = candidate["asin"] or pending.get(key, {}).get("asin")
        if asin_column not in columns and (candidate["asin"] or not existing):
            conn.execute(text(f'ALTER TABLE "{master_table.name}" ADD COLUMN "{asin_column}" VARCHAR(255)'))
            columns.add(asin_column)
        if not existing:
            conn.execute(master_table.insert().values({
                "user_id": user_id,
                "s_no": next_number,
                sku_column: candidate["sku"],
                asin_column: candidate["asin"],
                "product_name": None,
                "price": None,
            }))
            next_number += 1
        elif candidate["asin"]:
            conn.execute(
                master_table.update()
                .where(master_table.c.id == existing["id"], master_table.c.user_id == user_id)
                .values({asin_column: candidate["asin"]})
            )

    tracker = DetectedAmazonSku.__table__
    stmt = insert(tracker)
    conn.execute(
        stmt.on_conflict_do_update(
            index_elements=[tracker.c.user_id, tracker.c.country, tracker.c.sku_key],
            set_={"asin": stmt.excluded.asin},
            where=stmt.excluded.asin.is_not(None) & tracker.c.asin.is_distinct_from(stmt.excluded.asin),
        ),
        [
            {"user_id": user_id, "sku_key": key[1], "country": candidate["country"],
             "sku": candidate["sku"], "asin": candidate["asin"]}
            for key, candidate in candidates.items()
        ],
    )
    return list(candidates.values())


def mark_pending_sku_rows(rows, detections):
    rows_by_sku = _sheet_rows_by_sku(rows)
    for entry in detections:
        row = rows_by_sku.get((entry["country"], entry["sku"].upper()))
        if row is not None:
            row["needs_details"] = True
