from calendar import month_name, monthrange
from datetime import datetime, timezone
from itertools import groupby
from math import isfinite
from uuid import NAMESPACE_URL, uuid5
from zoneinfo import ZoneInfo

from sqlalchemy import MetaData, Table, inspect, select, text

from app import db
from app.models.user_models import Member
from app.utils.action_item_thresholds import DEFAULT_ACTION_ITEM_THRESHOLDS


PENDING = "Pending"
TAKEN = "Action Taken"
RESOLVED = "Resolved"
CUSTOM_CATEGORY = "Custom"
FEE_SIGNAL = "fee-variance"
FEE_CHECKS = {"fee-variance:Referral fees variance", "fee-variance:FBA fees variance"}
MARKET_TIMEZONES = {"us": "America/Los_Angeles", "uk": "Europe/London", "ca": "America/Toronto", "global": "Asia/Kolkata"}
MONTH_NUMBERS = {name.lower(): index for index, name in enumerate(month_name) if index}
MEMBER_MARKETS = {"us", "uk", "ca", "de"}
DEFAULT_SIGNAL_THRESHOLDS = {
    "ads-efficiency": DEFAULT_ACTION_ITEM_THRESHOLDS["tacos_percent"],
    "promotional-rebates": DEFAULT_ACTION_ITEM_THRESHOLDS["promotional_rebate_percent"],
    "high-return-rate": DEFAULT_ACTION_ITEM_THRESHOLDS["return_rate_percent"],
}


def member_has_country(member, country):
    if member is None or not member.is_verified or country not in MEMBER_MARKETS:
        return False
    access = member.country_access
    # Older member records can have country grants without a country_access map.
    countries = access.keys() if isinstance(access, dict) and access else member.countries or []
    return country in {str(value).strip().lower() for value in countries}


def assignment_members(owner_id, *, lock=False, member_id=None):
    query = Member.query.filter_by(owner_user_id=owner_id).order_by(Member.id)
    if member_id is not None:
        query = query.filter_by(id=member_id, is_verified=True)
    if lock:
        query = query.populate_existing().with_for_update()
    return query.all()


def put_assignment(member, assignment_id, data):
    entries = dict(member.action_item_assignments or {})
    if data is None:
        entries.pop(assignment_id, None)
    else:
        entries[assignment_id] = data
    member.action_item_assignments = entries


def assignment_timestamp(value):
    if value is None:
        return None
    return (value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)).isoformat()


def assignment_actor_name(member):
    return (member.member_name or "Team member") if member is not None else "Account owner"


def assignment_activity(member, record):
    if "activity" in record:
        return record["activity"]
    # Assignments saved before activity was recorded still have lifecycle timestamps.
    assignee = assignment_actor_name(member)
    activity = [{"type": "assigned", "at": record["assigned_at"], "actor_name": "Account owner", "assignee_name": assignee}]
    if record["taken_at"]:
        activity.append({"type": "taken", "at": record["taken_at"], "actor_name": assignee})
    if record["resolved_at"]:
        actor = "Account owner" if record["item"].get("category") == CUSTOM_CATEGORY else "Phormula"
        activity.append({"type": "resolved", "at": record["resolved_at"], "actor_name": actor})
    return activity


def ensure_member_assignment_storage():
    engine = db.engines["superadmin"]
    if "action_item_assignments" not in {column["name"] for column in inspect(engine).get_columns("member")}:
        with engine.begin() as connection:
            connection.execute(text("ALTER TABLE member ADD COLUMN IF NOT EXISTS action_item_assignments JSONB NOT NULL DEFAULT '{}'::jsonb"))


def import_legacy_assignments():
    if not inspect(db.engine).has_table("action_item_assignment"):
        return
    legacy = Table("action_item_assignment", MetaData(), autoload_with=db.engine)
    with db.engine.connect() as connection:
        rows = connection.execute(select(legacy).order_by(legacy.c.owner_user_id, legacy.c.id)).mappings().all()
    for owner_id, owner_rows in groupby(rows, key=lambda row: row["owner_user_id"]):
        members = {member.id: member for member in assignment_members(owner_id, lock=True)}
        existing_ids = {key for member in members.values() for key in (member.action_item_assignments or {})}
        for row in owner_rows:
            if row["member_id"] not in members:
                continue
            assignment_id = str(uuid5(NAMESPACE_URL, f"phormula/action-item-assignment/{owner_id}/{row['id']}"))
            if assignment_id in existing_ids:
                continue
            record = {key: row[key] for key in ("country", "month", "year", "item", "status")}
            record.update({key: assignment_timestamp(row[key]) for key in ("assigned_at", "taken_at", "resolved_at", "seen_at", "email_sent_at")})
            put_assignment(members[row["member_id"]], assignment_id, record)
        db.session.commit()


def present_signal(snapshot, current):
    signal = snapshot["id"]
    if signal == current["id"]:
        return True
    if signal.startswith("new-skus-") and current["id"].startswith(signal.rsplit("-", 1)[0] + "-"):
        return bool(set(snapshot.get("affected_skus") or []) & set(current.get("affected_skus") or []))
    return False


def is_signal_cleared(snapshot, items, checks, observations):
    if any(present_signal(snapshot, item) for item in items):
        return False
    signal = snapshot["id"]
    original = snapshot.get("triggerThresholds") or {}

    if signal == "negative-profit-skus":
        margin = observations.get(signal)
        threshold = original.get(signal, DEFAULT_ACTION_ITEM_THRESHOLDS["cm2_margin_percent"])
        return signal in checks and type(margin) in (int, float) and isfinite(margin) and margin >= threshold

    def cleared(key, threshold, exclusive=False):
        if key not in checks:
            return False
        if threshold is None:
            return True
        value = observations.get(key)
        return type(value) in (int, float) and isfinite(value) and (
            value == 0 or (value <= threshold if exclusive else value < threshold)
        )

    if signal == FEE_SIGNAL:
        keys = set(original) & FEE_CHECKS
        return bool(keys) and all(cleared(key, original[key]) for key in keys)
    key = signal.rsplit("-", 1)[0] if signal.startswith("new-skus-") else signal
    return cleared(key, original.get(signal, DEFAULT_SIGNAL_THRESHOLDS.get(signal)), signal == "high-return-rate")


def is_full_period(country, month, year, start_day, end_day, checked_at):
    if country not in MARKET_TIMEZONES or month not in MONTH_NUMBERS or start_day not in (None, 1):
        return False
    today = checked_at.astimezone(ZoneInfo(MARKET_TIMEZONES[country])).date()
    month_number = MONTH_NUMBERS[month]
    if (year, month_number) > (today.year, today.month):
        return False
    last_day = today.day if (year, month_number) == (today.year, today.month) else monthrange(year, month_number)[1]
    return end_day is None or end_day >= last_day


def resolve_action_assignments(owner_id, country, month, year, items, checks, observations, checked_at, *, fees_only=False):
    if not checks:
        return
    now = assignment_timestamp(datetime.now(timezone.utc))
    checks = set(checks)
    members = assignment_members(owner_id, lock=True)
    for member in members:
        for assignment_id, entry in (member.action_item_assignments or {}).items():
            if (entry["country"], entry["month"], entry["year"], entry["status"]) != (country, month, year, TAKEN):
                continue
            if not entry["taken_at"] or datetime.fromisoformat(entry["taken_at"]) > checked_at:
                continue
            if entry["item"].get("category") == CUSTOM_CATEGORY or (entry["item"]["id"] == FEE_SIGNAL) != fees_only:
                continue
            if is_signal_cleared(entry["item"], items, checks, observations):
                activity = [*assignment_activity(member, entry), {"type": "resolved", "at": now, "actor_name": "Phormula"}]
                put_assignment(member, assignment_id, {**entry, "status": RESOLVED, "resolved_at": now, "activity": activity})
    db.session.commit()
