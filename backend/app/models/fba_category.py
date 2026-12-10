"""Shared FBA fulfillment rate cards in the configured admin database."""
from app import db


class FbaCategory(db.Model):
    __tablename__ = "fba_category"
    __bind_key__ = "superadmin"

    id = db.Column(db.Integer, primary_key=True)
    rate_key = db.Column(db.String(160), nullable=False, unique=True)
    country = db.Column(db.String(255), nullable=False)
    marketplace_id = db.Column(db.String(32), nullable=False, index=True)
    category = db.Column(db.String(255), nullable=False)
    currency = db.Column(db.String(3), nullable=False)
    size_tier = db.Column(db.String(64), nullable=False)
    season = db.Column(db.String(32), nullable=False)
    effective_from = db.Column(db.Date, nullable=False)
    effective_to = db.Column(db.Date, nullable=False)
    price_from = db.Column(db.Numeric(14, 4), nullable=False)
    price_to = db.Column(db.Numeric(14, 4))
    price_from_inclusive = db.Column(db.Boolean, nullable=False)
    price_to_inclusive = db.Column(db.Boolean, nullable=False)
    weight_from = db.Column(db.Numeric(16, 6), nullable=False)
    weight_to = db.Column(db.Numeric(16, 6), nullable=False)
    weight_unit = db.Column(db.String(8), nullable=False)
    fba_fee = db.Column(db.Numeric(12, 4), nullable=False)
    additional_weight_fee = db.Column(db.Numeric(12, 4), nullable=False)
    weight_increment = db.Column(db.Numeric(16, 6))
    surcharge_multiplier = db.Column(db.Numeric(8, 5), nullable=False)
    source_url = db.Column(db.Text, nullable=False)

    __table_args__ = (
        db.CheckConstraint("effective_to >= effective_from", name="fba_valid_dates"),
        db.CheckConstraint("weight_to > weight_from", name="fba_valid_weights"),
        db.CheckConstraint("price_to IS NULL OR price_to > price_from", name="fba_valid_prices"),
        db.CheckConstraint("fba_fee >= 0 AND additional_weight_fee >= 0", name="fba_nonnegative_fees"),
        db.CheckConstraint("surcharge_multiplier > 0", name="fba_valid_surcharge"),
        db.CheckConstraint("additional_weight_fee = 0 OR (weight_increment IS NOT NULL AND weight_increment > 0)", name="fba_valid_increment"),
    )
