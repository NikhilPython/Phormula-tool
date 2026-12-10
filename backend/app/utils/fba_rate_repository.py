"""Seed and read FBA rates. Runtime calculations use the admin DB only."""
import json
from datetime import date
from decimal import Decimal, ROUND_CEILING
from pathlib import Path


def default_rates():
    return json.loads(Path(__file__).with_name("fba_rates.json").read_text(encoding="utf-8"))


def seed_fba_categories():
    """Insert missing baseline rows without overwriting administrator edits."""
    from app import db
    from app.models.fba_category import FbaCategory
    from sqlalchemy.dialects.postgresql import insert

    rows = default_rates()
    for row in rows:
        for key in ("effective_from", "effective_to"):
            row[key] = date.fromisoformat(row[key])
    # A unique rate key also makes simultaneous worker startups safe.
    if db.engines["superadmin"].dialect.name == "postgresql":
        # Keep historical expansion below PostgreSQL's bind parameter limit.
        for offset in range(0, len(rows), 500):
            db.session.execute(insert(FbaCategory).values(rows[offset:offset + 500])
                               .on_conflict_do_nothing(index_elements=["rate_key"]))
    else:
        existing = {key for (key,) in db.session.query(FbaCategory.rate_key).all()}
        db.session.add_all(FbaCategory(**row) for row in rows if row["rate_key"] not in existing)
    db.session.commit()


def load_fba_rates(marketplace_id):
    from flask import g
    from app.models.fba_category import FbaCategory

    cache = g.setdefault("fba_rate_cards", {})
    if marketplace_id not in cache:
        cache[marketplace_id] = [
            {column.name: getattr(row, column.name) for column in FbaCategory.__table__.columns}
            for row in FbaCategory.query.filter_by(marketplace_id=marketplace_id).all()
        ]
    return cache[marketplace_id]


def lookup_fba_rate(rows, *, size_tier, price, weight, shipped_on):
    matches = []
    for row in rows:
        if row["size_tier"] != size_tier:
            continue
        start, end = (row[key] if isinstance(row[key], date) else date.fromisoformat(row[key])
                      for key in ("effective_from", "effective_to"))
        if not start <= shipped_on <= end:
            continue
        lower = Decimal(str(row["price_from"]))
        upper = Decimal(str(row["price_to"])) if row["price_to"] is not None else None
        if price < lower or (price == lower and not row["price_from_inclusive"]):
            continue
        if upper is not None and (price > upper or (price == upper and not row["price_to_inclusive"])):
            continue
        if not Decimal(str(row["weight_from"])) < weight <= Decimal(str(row["weight_to"])):
            continue
        matches.append(row)
    # Overlapping/missing admin rows must not silently produce a guessed fee.
    if len(matches) != 1:
        return None
    row = matches[0]
    fee = Decimal(str(row["fba_fee"]))
    if Decimal(str(row["additional_weight_fee"])):
        steps = ((weight - Decimal(str(row["weight_from"]))) /
                 Decimal(str(row["weight_increment"]))).to_integral_value(rounding=ROUND_CEILING)
        fee += steps * Decimal(str(row["additional_weight_fee"]))
    return fee * Decimal(str(row["surcharge_multiplier"]))
