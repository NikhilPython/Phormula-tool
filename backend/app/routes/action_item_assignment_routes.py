from datetime import datetime, timedelta, timezone
from math import isfinite
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import jwt
from flask import Blueprint, jsonify, request
from flask_mail import Message
from sqlalchemy.exc import SQLAlchemyError
from werkzeug.exceptions import BadRequest, Conflict, Forbidden, NotFound, ServiceUnavailable, Unauthorized

from app import db, mail
from app.models.user_models import Member
from app.utils.action_item_assignments import (
    CUSTOM_CATEGORY, FEE_CHECKS, FEE_SIGNAL, MARKET_TIMEZONES, MONTH_NUMBERS, PENDING, RESOLVED, TAKEN,
    assignment_activity, assignment_actor_name, assignment_members, assignment_timestamp, is_full_period, member_has_country,
    put_assignment, resolve_action_assignments,
)
from app.utils.action_item_thresholds import get_action_item_thresholds
from app.utils.dashboard_action_items_utils import get_dashboard_action_items
from app.utils.email_utils import render_action_assignment_email
from app.utils.token_utils import get_effective_user_id_from_token
from config import FRONTEND_BASE_URL


action_item_assignment_bp = Blueprint("action_item_assignments", __name__, url_prefix="/dashboard/action-assignments")


@action_item_assignment_bp.errorhandler(SQLAlchemyError)
def assignment_database_error(error):
    db.session.rollback()
    return jsonify(error="Could not load or save assigned action items"), 503


for error_class in (BadRequest, Conflict, Forbidden, NotFound, ServiceUnavailable, Unauthorized):
    action_item_assignment_bp.register_error_handler(error_class, lambda error: (jsonify(error=error.description), error.code))


def authenticate(*, owner_only=False):
    scheme, _, token = request.headers.get("Authorization", "").partition(" ")
    try:
        if scheme != "Bearer" or not token:
            raise jwt.InvalidTokenError()
        payload, owner_id, member_id = get_effective_user_id_from_token(token)
    except (jwt.InvalidTokenError, TypeError, ValueError) as exc:
        raise Unauthorized("Sign in to access assigned action items") from exc
    if owner_only and (member_id is not None or payload.get("is_member")):
        raise Forbidden("Only the account owner can manage action item assignments")
    if member_id is not None:
        get_member(owner_id, member_id)
    elif payload.get("is_member"):
        raise Forbidden("Team member account is unavailable")
    return owner_id, member_id


def get_member(owner_id, member_id):
    member = Member.query.filter_by(id=member_id, owner_user_id=owner_id, is_verified=True).first()
    if member is None:
        raise NotFound("Active team member was not found")
    return member


def json_body():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        raise BadRequest("Expected a JSON object")
    return body


def parse_scope(body):
    country = str(body.get("country", "")).strip().lower()
    month = str(body.get("month", "")).strip().lower()
    try:
        year = int(body.get("year", ""))
        start, end = (int(body[key]) if body.get(key) else None for key in ("start_day", "end_day"))
    except (ValueError, TypeError) as exc:
        raise BadRequest("Invalid action item period") from exc
    if country not in MARKET_TIMEZONES or month not in MONTH_NUMBERS or not 2000 <= year <= 2100:
        raise BadRequest("Invalid action item period")
    if any(day is not None and not 1 <= day <= 31 for day in (start, end)) or (start and end and start > end):
        raise BadRequest("Invalid day range")
    return country, month, year, start, end


def can_discuss(member, record, viewer_member_id):
    return viewer_member_id is None or viewer_member_id == member.id or viewer_member_id in record.get("participant_member_ids", [])


def comment_viewer_key(viewer_member_id):
    return "owner" if viewer_member_id is None else str(viewer_member_id)


def comment_notification(record, viewer_member_id):
    seen = (record.get("comment_seen") or {}).get(comment_viewer_key(viewer_member_id), {})
    latest = None
    count = 0
    for event in reversed(record.get("activity") or []):
        if seen and event.get("id") == seen["id"]:
            break
        if viewer_member_id in event.get("comment_recipient_ids", []):
            if latest is None:
                latest = event
            count += 1
    if latest is None:
        return None, seen.get("at")
    return {
        "id": latest["id"], "at": latest["at"], "author_name": latest["actor_name"],
        "preview": latest["comment"][:180], "count": count,
    }, max(latest["at"], seen.get("at", ""))


def serialize(member, assignment_id, record, viewer_member_id=None):
    own_assignment = viewer_member_id == member.id
    sender = record.get("assigned_by_member_id")
    can_comment = can_discuss(member, record, viewer_member_id)
    activity = record.get("activity") or []
    unread_comment, comment_updated_at = comment_notification(record, viewer_member_id) if can_comment else (None, None)
    result = {
        **{key: value for key, value in record.items() if key not in {"activity", "participant_member_ids", "assigned_by_member_id", "comment_seen"}},
        "id": assignment_id, "member_id": member.id,
        "member_name": member.member_name or (member.email if viewer_member_id is None or own_assignment else "Team member"),
        "can_act": own_assignment,
        "can_reassign": viewer_member_id is None or own_assignment,
        "can_comment": can_comment,
        "can_retry_email": viewer_member_id is None or viewer_member_id == sender,
        "activity_updated_at": activity[-1]["at"] if can_comment and activity else None,
        "unread_comment": unread_comment,
        "comment_updated_at": comment_updated_at,
    }
    if viewer_member_id is not None and not own_assignment:
        result["item"] = {key: value for key, value in record["item"].items() if key in {"id", "title", "reason", "category", "priority", "metrics", "action", "affected_skus"}}
        result["seen_at"] = None
        if viewer_member_id != sender:
            result["email_sent_at"] = None
    return result


def member_assignments(members):
    for member in members:
        for assignment_id, record in (member.action_item_assignments or {}).items():
            yield member, assignment_id, record


def active_assignment(members, country, month, year, signal):
    return next((entry for entry in member_assignments(members) if (
        entry[2]["country"], entry[2]["month"], entry[2]["year"], entry[2]["item"]["id"]
    ) == (country, month, year, signal) and entry[2]["status"] != RESOLVED), None)


def assignment_by_id(members, assignment_id):
    return next((entry for entry in member_assignments(members) if entry[1] == assignment_id), None)


def eligible_member(members, member_id, country):
    member = next((member for member in members if member.id == member_id and member.is_verified), None)
    if member is None:
        raise NotFound("Active team member was not found")
    if not member_has_country(member, country):
        raise Forbidden("The team member does not have access to this action item's country")
    return member


def save_pending_assignment(member, assignment_id, item, scope, *, actor=None, previous=None):
    country, month, year, _, _ = scope
    now = assignment_timestamp(datetime.now(timezone.utc))
    actor_name = assignment_actor_name(actor)
    activity = []
    comment_seen = {}
    participants = {actor.id} if actor is not None else set()
    if previous:
        previous_member, _, record = previous
        activity = assignment_activity(previous_member, record)
        comment_seen = record.get("comment_seen", {})
        participants.update([previous_member.id, *record.get("participant_member_ids", [])])
    put_assignment(member, assignment_id, {
        "country": country, "month": month, "year": year, "item": item, "status": PENDING,
        "assigned_at": now, "assigned_by_member_id": actor.id if actor is not None else None,
        "assigned_by_name": actor_name, "participant_member_ids": sorted(participants),
        "taken_at": None, "resolved_at": None, "seen_at": None, "email_sent_at": None, "comment_seen": comment_seen,
        "activity": [*activity, {
            "type": "reassigned" if previous else "assigned", "at": now,
            "actor_name": actor_name, "assignee_name": assignment_actor_name(member),
        }],
    })
    db.session.commit()
    return now


def custom_item_text(body, field, maximum):
    raw = body.get(field)
    if not isinstance(raw, str) or "\x00" in raw:
        raise BadRequest(f"Enter a valid {field}")
    value = " ".join(raw.split()) if field == "title" else raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not 1 <= len(value) <= maximum:
        raise BadRequest(f"Enter a {field} between 1 and {maximum} characters")
    return value


def fee_observations(body):
    provided = body.get("observations")
    if not isinstance(provided, dict):
        raise BadRequest("Expected reconciliation observations")
    return {
        key: value for key, value in provided.items()
        if key in FEE_CHECKS and type(value) in (int, float) and 0 <= value < 1e12 and isfinite(value)
    }


def load_signal(owner_id, body, scope, signal):
    country, month, year, start, end = scope
    if signal == FEE_SIGNAL:
        observations = fee_observations(body)
        threshold = get_action_item_thresholds(owner_id, country)["fee_variance_percent"]
        triggered = {key: threshold for key, value in observations.items() if value > 0 and value >= threshold}
        if not triggered:
            raise NotFound("This fee variance is no longer active")
        return {
            "id": FEE_SIGNAL, "title": "Review referral and FBA fee variance", "category": "Finance",
            "priority": "Medium", "action": "Review fees", "triggerThresholds": triggered,
            "reason": f"Review why referral or FBA fees met the {threshold:g}% variance threshold.",
            "metrics": [{"label": key.split(":", 1)[1], "value": f"{observations[key]:.2f}%"} for key in sorted(triggered)],
            "actionHref": f"/expense-reconciliation/{country}/{month.title()}/{year}",
        }
    try:
        report = get_dashboard_action_items(user_id=owner_id, country=country, month=month, year=year, start_day=start, end_day=end)
    except RuntimeError as exc:
        raise ServiceUnavailable("Could not verify the dashboard action item") from exc
    item = next((item for item in report["items"] if item["id"] == signal), None)
    if item is None:
        raise NotFound("This action item is no longer active. Refresh the dashboard and try again.")
    return item


def deliver_email(owner_id, assignment_id, viewer_member_id=None, *, expected_assigned_at=None):
    entry = assignment_by_id(assignment_members(owner_id, lock=True), assignment_id)
    if entry is None:
        raise NotFound("Assignment was not found")
    member, _, record = entry
    if expected_assigned_at is not None and record["assigned_at"] != expected_assigned_at:
        raise Conflict("This action item was reassigned. Refresh to see the current assignee.")
    if viewer_member_id is not None:
        viewer = get_member(owner_id, viewer_member_id)
        if not member_has_country(viewer, record["country"]) or viewer_member_id != record.get("assigned_by_member_id"):
            raise NotFound("Assignment was not found")
    if not member_has_country(member, record["country"]):
        raise Forbidden("The team member does not have access to this action item's country")
    if record["email_sent_at"] is None and record["status"] != RESOLVED:
        country, month, year = record["country"], record["month"].title(), record["year"]
        href = (f"{FRONTEND_BASE_URL.rstrip('/')}/live-dashboard/{country}/{month}/{year}"
                f"?assignment={assignment_id}#business-scenario")
        assigned_at = datetime.fromisoformat(record["assigned_at"]).strftime("%d %b %Y at %H:%M UTC")
        item = record["item"]
        custom = item.get("category") == CUSTOM_CATEGORY
        description = item["reason"] if custom else ""
        details = f"{description}\n\n" if description else ""
        follow_up = "Your account owner will confirm resolution." if custom else "Phormula will check the dashboard data for resolution."
        member_name = member.member_name or "there"
        assigned_by = record.get("assigned_by_name") if record.get("assigned_by_member_id") else "Your account owner"
        marketplace_period = f"{country.upper()}, {month} {year}"
        message = Message(
            subject="Phormula assigned you an action item",
            recipients=[member.email],
            body=(f"Hi {member_name},\n\n"
                  f"{assigned_by} assigned you {item['title']} for {marketplace_period}.\n"
                  f"Assigned {assigned_at}\nStatus {record['status']}\n\n"
                  f"{details}"
                  f"Open your action item in Phormula\n{href}\n\n"
                  f"Mark Action Taken after you have worked on it. {follow_up}"),
            html=render_action_assignment_email(
                member_name=member_name, title=item["title"], marketplace_period=marketplace_period,
                assigned_at=assigned_at, status=record["status"], action_url=href,
                description=description, follow_up=follow_up, assigned_by=assigned_by,
            ),
        )
        try:
            mail.send(message)
        except Exception:
            result = serialize(member, assignment_id, record, viewer_member_id)
            db.session.rollback()
            return result
        record = {**record, "email_sent_at": assignment_timestamp(datetime.now(timezone.utc))}
        put_assignment(member, assignment_id, record)
    result = serialize(member, assignment_id, record, viewer_member_id)
    db.session.commit()
    return result


@action_item_assignment_bp.get("")
def list_assignments():
    owner_id, member_id = authenticate()
    members = assignment_members(owner_id)
    viewer = next((member for member in members if member.id == member_id), None)
    rows = sorted((
        serialize(member, key, record, member_id)
        for member, key, record in member_assignments(members)
        if member_id is None or member_has_country(viewer, record["country"])
    ), key=lambda row: row["assigned_at"], reverse=True)
    return jsonify(role="owner" if member_id is None else "member", assignments=rows)


@action_item_assignment_bp.get("/members")
def list_assignment_members():
    owner_id, viewer_member_id = authenticate()
    country = str(request.args.get("country") or "").strip().lower()
    if country not in MARKET_TIMEZONES:
        raise BadRequest("Choose an action item country")
    if viewer_member_id is not None and not member_has_country(get_member(owner_id, viewer_member_id), country):
        raise Forbidden("You do not have access to this action item's country")
    members = Member.query.filter_by(owner_user_id=owner_id, is_verified=True).order_by(Member.member_name, Member.id).all()
    return jsonify(members=[
        {"id": member.id, "name": member.member_name or (member.email if viewer_member_id is None else "Team member"),
         "email": member.email if viewer_member_id is None else None}
        for member in members if member.id != viewer_member_id and member_has_country(member, country)
    ])


@action_item_assignment_bp.post("")
def assign_action_item():
    owner_id, viewer_member_id = authenticate()
    body = json_body()
    scope = parse_scope(body)
    country, month, year, _, _ = scope
    signal = body.get("signal_id")
    member_id = body.get("member_id")
    if not isinstance(signal, str) or not 1 <= len(signal) <= 100 or type(member_id) is not int:
        raise BadRequest("Choose an action item and a team member")
    if viewer_member_id is not None:
        if member_id == viewer_member_id:
            raise BadRequest("Choose another team member")
        if not member_has_country(get_member(owner_id, viewer_member_id), country):
            raise Forbidden("You do not have access to this action item's country")
    if not member_has_country(get_member(owner_id, member_id), country):
        raise Forbidden("The team member does not have access to this action item's country")
    existing = active_assignment(assignment_members(owner_id), country, month, year, signal)
    item = None if existing else load_signal(owner_id, body, scope, signal)
    members = assignment_members(owner_id, lock=True)
    member = eligible_member(members, member_id, country)
    actor = eligible_member(members, viewer_member_id, country) if viewer_member_id is not None else None
    active = active_assignment(members, country, month, year, signal)
    if body.get("assignment_id") and (
        not active or active[1] != body["assignment_id"] or active[0].id not in (body.get("expected_assignee_id"), member_id)
    ):
        raise Conflict("This action item changed. Reopen it and try again.")
    if active:
        previous_member, assignment_id, record = active
        if actor is not None and previous_member.id != actor.id:
            if previous_member.id != member_id or record.get("assigned_by_member_id") != actor.id:
                raise Forbidden("Only the account owner or current assignee can reassign this action item")
        if previous_member.id == member_id:
            db.session.commit()
            return jsonify(assignment=deliver_email(owner_id, assignment_id, viewer_member_id, expected_assigned_at=record["assigned_at"]))
        put_assignment(previous_member, assignment_id, None)
        item = record["item"]
    else:
        if item is None:
            raise NotFound("This action item was resolved. Refresh the dashboard and try again.")
        assignment_id = str(uuid4())
    assigned_at = save_pending_assignment(member, assignment_id, item, scope, actor=actor, previous=active)
    return jsonify(assignment=deliver_email(owner_id, assignment_id, viewer_member_id, expected_assigned_at=assigned_at))


@action_item_assignment_bp.post("/custom")
def create_custom_assignment():
    owner_id, _ = authenticate(owner_only=True)
    body = json_body()
    scope = parse_scope(body)
    country, month, year, _, _ = scope
    member_id = body.get("member_id")
    if country == "global" or type(member_id) is not int:
        raise BadRequest("Choose a country and a team member")
    try:
        request_id = UUID(str(body.get("request_id")))
    except ValueError as exc:
        raise BadRequest("Invalid custom action item request") from exc
    assignment_id = str(uuid5(NAMESPACE_URL, f"phormula/custom-assignment/{owner_id}/{request_id}"))
    item = {
        "id": f"custom-{assignment_id}", "category": CUSTOM_CATEGORY,
        "title": custom_item_text(body, "title", 120), "reason": custom_item_text(body, "description", 2000),
        "priority": "Medium", "action": "View details", "metrics": [],
    }

    members = assignment_members(owner_id, lock=True)
    member = eligible_member(members, member_id, country)
    existing = assignment_by_id(members, assignment_id)
    if existing:
        previous_member, _, record = existing
        previous = (previous_member.id, record["country"], record["month"], record["year"], record["item"])
        if previous != (member_id, country, month, year, item):
            raise Conflict("This request already created an action item")
        db.session.commit()
        return jsonify(assignment=deliver_email(owner_id, assignment_id, expected_assigned_at=record["assigned_at"]))
    assigned_at = save_pending_assignment(member, assignment_id, item, scope)
    return jsonify(assignment=deliver_email(owner_id, assignment_id, expected_assigned_at=assigned_at)), 201


@action_item_assignment_bp.get("/<uuid:assignment_id>/link")
def open_assignment_link(assignment_id):
    owner_id, member_id = authenticate()
    if member_id is None:
        raise NotFound("Assignment link is available to the assigned member")
    member = get_member(owner_id, member_id)
    key = str(assignment_id)
    record = (member.action_item_assignments or {}).get(key)
    if record is None or not member_has_country(member, record["country"]):
        raise NotFound("Assignment link is available to the assigned member")
    return jsonify(assignment=serialize(member, key, record, member_id))


@action_item_assignment_bp.patch("/<uuid:assignment_id>")
def update_assignment(assignment_id):
    owner_id, member_id = authenticate()
    if member_id is None:
        raise Forbidden("Only the assigned team member can mark an action taken")
    operation = json_body().get("operation")
    if operation not in ("seen", "take"):
        raise BadRequest("Unknown assignment operation")
    members = assignment_members(owner_id, lock=True, member_id=member_id)
    record = (members[0].action_item_assignments or {}).get(str(assignment_id)) if members else None
    if record is None or not member_has_country(members[0], record["country"]):
        raise NotFound("Assignment was not found")
    member = members[0]
    now = assignment_timestamp(datetime.now(timezone.utc))
    updated = {**record, "seen_at": record["seen_at"] or now}
    if operation == "take" and record["status"] == PENDING:
        activity = [*assignment_activity(member, record), {"type": "taken", "at": now, "actor_name": assignment_actor_name(member)}]
        updated.update(status=TAKEN, taken_at=now, activity=activity)
    if updated != record:
        put_assignment(member, str(assignment_id), updated)
    result = serialize(member, str(assignment_id), updated, member_id)
    db.session.commit()
    return jsonify(assignment=result)


def discussion_entry(owner_id, viewer_member_id, assignment_id, *, lock=False):
    members = assignment_members(owner_id, lock=lock)
    entry = assignment_by_id(members, assignment_id)
    if entry is None:
        raise NotFound("Assignment was not found")
    member, _, record = entry
    actor = next((row for row in members if row.id == viewer_member_id), None)
    if viewer_member_id is not None and (
        not member_has_country(actor, record["country"]) or not can_discuss(member, record, viewer_member_id)
    ):
        raise NotFound("Assignment activity was not found")
    return member, record, actor


def public_activity(events, viewer_member_id):
    result = []
    for event in events:
        visible = {key: value for key, value in event.items() if key not in {"comment_author_member_id", "comment_recipient_ids"}}
        if event.get("type") == "comment":
            visible["is_mine"] = "comment_author_member_id" in event and event["comment_author_member_id"] == viewer_member_id
        result.append(visible)
    return result


@action_item_assignment_bp.get("/<uuid:assignment_id>/activity")
def list_assignment_activity(assignment_id):
    owner_id, viewer_member_id = authenticate()
    member, record, _ = discussion_entry(owner_id, viewer_member_id, str(assignment_id))
    return jsonify(activity=public_activity(assignment_activity(member, record), viewer_member_id))


@action_item_assignment_bp.post("/<uuid:assignment_id>/activity/seen")
def mark_assignment_comments_seen(assignment_id):
    owner_id, viewer_member_id = authenticate()
    key = str(assignment_id)
    comment_id = json_body().get("comment_id")
    if not isinstance(comment_id, str):
        raise BadRequest("Choose a comment to mark as read")
    member, record, _ = discussion_entry(owner_id, viewer_member_id, key, lock=True)
    positions = {
        event["id"]: index for index, event in enumerate(record.get("activity") or [])
        if viewer_member_id in event.get("comment_recipient_ids", [])
    }
    if comment_id not in positions:
        raise NotFound("Comment notification was not found")
    viewer_key = comment_viewer_key(viewer_member_id)
    seen = dict(record.get("comment_seen") or {})
    previous_id = seen.get(viewer_key, {}).get("id")
    if positions.get(previous_id, -1) < positions[comment_id]:
        seen[viewer_key] = {"id": comment_id, "at": assignment_timestamp(datetime.now(timezone.utc))}
        record = {**record, "comment_seen": seen}
        put_assignment(member, key, record)
    result = serialize(member, key, record, viewer_member_id)
    db.session.commit()
    return jsonify(assignment=result)


@action_item_assignment_bp.post("/<uuid:assignment_id>/comments")
def add_assignment_comment(assignment_id):
    owner_id, viewer_member_id = authenticate()
    key = str(assignment_id)
    body = json_body()
    comment = custom_item_text(body, "comment", 2000)
    try:
        request_id = UUID(str(body.get("request_id")))
    except ValueError as exc:
        raise BadRequest("Invalid comment request") from exc
    member, record, actor = discussion_entry(owner_id, viewer_member_id, key, lock=True)
    activity = assignment_activity(member, record)
    comment_id = str(uuid5(NAMESPACE_URL, f"phormula/assignment-comment/{key}/{viewer_member_id}/{request_id}"))
    previous = next((event for event in activity if event.get("id") == comment_id), None)
    if previous:
        if previous["comment"] != comment:
            raise Conflict("This request already posted a comment")
        db.session.commit()
        return jsonify(activity=public_activity(activity, viewer_member_id))
    recipients = [None]
    if viewer_member_id is None:
        last_member = next((event["comment_author_member_id"] for event in reversed(activity) if event.get("comment_author_member_id") is not None), member.id)
        recipients = list(dict.fromkeys([member.id, last_member]))
    activity = [*activity, {
        "id": comment_id, "type": "comment", "at": assignment_timestamp(datetime.now(timezone.utc)),
        "actor_name": assignment_actor_name(actor), "comment": comment, "comment_author_member_id": viewer_member_id,
        "comment_recipient_ids": recipients,
    }]
    put_assignment(member, key, {**record, "activity": activity})
    db.session.commit()
    return jsonify(activity=public_activity(activity, viewer_member_id)), 201


@action_item_assignment_bp.post("/<uuid:assignment_id>/email")
def resend_assignment_email(assignment_id):
    owner_id, viewer_member_id = authenticate()
    return jsonify(assignment=deliver_email(owner_id, str(assignment_id), viewer_member_id))


@action_item_assignment_bp.post("/<uuid:assignment_id>/resolve")
def resolve_custom_assignment(assignment_id):
    owner_id, _ = authenticate(owner_only=True)
    entry = assignment_by_id(assignment_members(owner_id, lock=True), str(assignment_id))
    if entry is None:
        raise NotFound("Assignment was not found")
    member, key, record = entry
    if record["item"].get("category") != CUSTOM_CATEGORY:
        raise BadRequest("Dashboard data verifies this action item")
    if record["status"] == PENDING:
        raise Conflict("The assignee must mark Action Taken before you resolve this item")
    if record["status"] == TAKEN:
        now = assignment_timestamp(datetime.now(timezone.utc))
        activity = [*assignment_activity(member, record), {"type": "resolved", "at": now, "actor_name": "Account owner"}]
        record = {**record, "status": RESOLVED, "resolved_at": now, "activity": activity}
        put_assignment(member, key, record)
    result = serialize(member, key, record)
    db.session.commit()
    return jsonify(assignment=result)


@action_item_assignment_bp.post("/fee-check")
def verify_assigned_fees():
    # The dashboard uses the same reconciled fee details as Expense Reconciliation.
    owner_id, _ = authenticate(owner_only=True)
    body = json_body()
    country, month, year, start, end = parse_scope(body)
    observations = fee_observations(body)
    try:
        checked_at = datetime.fromtimestamp(int(body.get("checked_at")) / 1000, timezone.utc)
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        raise BadRequest("Invalid verification time") from exc
    now = datetime.now(timezone.utc)
    if now - timedelta(minutes=5) <= checked_at <= now and is_full_period(country, month, year, start, end, checked_at):
        threshold = get_action_item_thresholds(owner_id, country)["fee_variance_percent"]
        active = [{"id": FEE_SIGNAL}] if any(value > 0 and value >= threshold for value in observations.values()) else []
        resolve_action_assignments(owner_id, country, month, year, active, observations, observations, checked_at, fees_only=True)
    return "", 204
