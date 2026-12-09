from math import isfinite

from sqlalchemy.dialects.postgresql import insert

from app import db
from app.models.user_models import UserActionItemThresholds


DEFAULT_ACTION_ITEM_THRESHOLDS = {
    "tacos_percent": 20.0,
    "promotional_rebate_percent": 5.0,
    "fee_variance_percent": 5.0,
    "return_rate_percent": 2.0,
}
ACTION_ITEM_MARKETS = {"uk", "us", "ca", "global"}


def get_action_item_thresholds(user_id: int, country: str) -> dict[str, float]:
    row = db.session.get(UserActionItemThresholds, (user_id, country))
    return {**DEFAULT_ACTION_ITEM_THRESHOLDS, **(row.thresholds if row else {})}


def validate_action_item_thresholds(values) -> dict[str, float]:
    if not isinstance(values, dict) or set(values) != set(DEFAULT_ACTION_ITEM_THRESHOLDS):
        raise ValueError("Provide all four action item thresholds.")
    thresholds = {}
    for key, value in values.items():
        try:
            number = float(value) if type(value) in (int, float) else float("nan")
        except OverflowError:
            number = float("nan")
        if not isfinite(number) or number < 0:
            raise ValueError("Thresholds must be non-negative numbers.")
        if key == "return_rate_percent" and number > 100:
            raise ValueError("Return rate must be between 0 and 100%.")
        thresholds[key] = number
    return thresholds


def save_action_item_thresholds(user_id: int, country: str, thresholds: dict[str, float]) -> None:
    query = insert(UserActionItemThresholds).values(user_id=user_id, country=country, thresholds=thresholds)
    db.session.execute(query.on_conflict_do_update(
        index_elements=["user_id", "country"],
        set_={"thresholds": query.excluded.thresholds},
    ))
    db.session.commit()
