from math import isfinite
from typing import TypedDict

from sqlalchemy import JSON, cast
from sqlalchemy.dialects.postgresql import JSONB, insert

from app import db
from app.models.user_models import UserActionItemThresholds


CHARGE_BASELINE_WINDOWS = {"current_year", "last_12_months", "last_6_months"}


class ActionItemThresholds(TypedDict):
    tacos_percent: float
    promotional_rebate_percent: float
    fee_variance_percent: float
    return_rate_percent: float
    cm2_margin_percent: float
    charge_baseline: str


DEFAULT_ACTION_ITEM_THRESHOLDS: ActionItemThresholds = {
    "tacos_percent": 20.0,
    "promotional_rebate_percent": 5.0,
    "fee_variance_percent": 5.0,
    "return_rate_percent": 2.0,
    "cm2_margin_percent": 0.0,
    "charge_baseline": "current_year",
}
REQUIRED_ACTION_ITEM_THRESHOLDS = DEFAULT_ACTION_ITEM_THRESHOLDS.keys() - {"cm2_margin_percent", "charge_baseline"}
ACTION_ITEM_MARKETS = {"uk", "us", "ca", "global"}


def get_action_item_thresholds(user_id: int, country: str) -> ActionItemThresholds:
    row = db.session.get(UserActionItemThresholds, (user_id, country))
    saved = dict(row.thresholds or {}) if row else {}
    legacy_baselines = saved.pop("charge_baselines", None)
    if "charge_baseline" not in saved and isinstance(legacy_baselines, dict) and len(legacy_baselines) == 4:
        choice = legacy_baselines.get("shipping-charges")
        if isinstance(choice, str) and choice in CHARGE_BASELINE_WINDOWS and all(
            value == choice for value in legacy_baselines.values()
        ):
            saved["charge_baseline"] = choice
    return {**DEFAULT_ACTION_ITEM_THRESHOLDS, **saved}


def validate_action_item_thresholds(values) -> dict[str, float | str]:
    if not isinstance(values, dict) or not REQUIRED_ACTION_ITEM_THRESHOLDS <= values.keys() <= DEFAULT_ACTION_ITEM_THRESHOLDS.keys():
        raise ValueError("Provide the supported action item thresholds.")
    thresholds = {}
    for key, value in values.items():
        if key == "charge_baseline":
            if not isinstance(value, str) or value not in CHARGE_BASELINE_WINDOWS:
                raise ValueError("Choose a supported average for charge alerts.")
            thresholds[key] = value
            continue
        try:
            number = float(value) if type(value) in (int, float) else float("nan")
        except OverflowError:
            number = float("nan")
        if not isfinite(number) or number < 0:
            raise ValueError("Thresholds must be non-negative numbers.")
        if key == "return_rate_percent" and number > 100:
            raise ValueError("Return rate must be between 0 and 100%.")
        if key == "cm2_margin_percent" and number > 100:
            raise ValueError("CM2 margin threshold must be between 0 and 100%.")
        thresholds[key] = number
    return thresholds


def save_action_item_thresholds(user_id: int, country: str, thresholds: dict[str, float | str]) -> None:
    query = insert(UserActionItemThresholds).values(user_id=user_id, country=country, thresholds=thresholds)
    # Older clients can save the original thresholds without resetting newer settings.
    merged = cast(UserActionItemThresholds.thresholds, JSONB).op("||")(cast(query.excluded.thresholds, JSONB))
    db.session.execute(query.on_conflict_do_update(
        index_elements=["user_id", "country"],
        set_={"thresholds": cast(merged, JSON)},
    ))
    db.session.commit()
