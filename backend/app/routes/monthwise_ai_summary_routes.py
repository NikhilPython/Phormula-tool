from flask import Blueprint, json, request, jsonify
import jwt
from datetime import datetime, date
from zoneinfo import ZoneInfo
from config import Config
from app import db
from app.models.user_models import HistoricAISummary, UserObjective, MidMonthTargetReminder
from app.utils.monthwise_ai_summary_utils import get_or_create_summary, get_or_create_global_summary
from app.utils.token_utils import get_effective_user_id_from_token
from app.utils.history_graph_utils import get_performance_trend
from openai import RateLimitError
from app.ai_agent.chatbot_provider import groq_selected, create_legacy_chat_client

summary_bp = Blueprint("summary_bp", __name__)


ALLOWED_PRIMARY_GOALS = {"profit", "growth", "rank", "inventory_clearance", "balanced"}
ALLOWED_RISK_LEVELS = {"conservative", "balanced", "aggressive"}


def _safe_bool(v, default=False):
    if v is None:
        return default
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    if isinstance(v, str):
        return v.strip().lower() in ("true", "1", "yes", "y", "on")
    return default


def _norm_objective(payload: dict) -> dict:
    """
    Returns normalized objective dict (with NESTED constraints)
    for DB + prompt usage.
    """

    primary_goal = (payload.get("primary_goal") or "profit").strip().lower()
    if primary_goal not in ALLOWED_PRIMARY_GOALS:
        primary_goal = "profit"

    risk_level = (payload.get("risk_level") or "balanced").strip().lower()
    if risk_level not in ALLOWED_RISK_LEVELS:
        risk_level = "balanced"

    raw_constraints = payload.get("constraints") or {}

    # constraints
    max_tacos = raw_constraints.get("max_tacos")
    try:
        max_tacos = int(max_tacos) if max_tacos is not None else None
    except Exception:
        max_tacos = None

    max_price_increase_pct = raw_constraints.get("max_price_increase_pct")
    try:
        max_price_increase_pct = (
            float(max_price_increase_pct)
            if max_price_increase_pct is not None else None
        )
    except Exception:
        max_price_increase_pct = None

    ad_budget_cap = raw_constraints.get("ad_budget_cap")
    try:
        ad_budget_cap = float(ad_budget_cap) if ad_budget_cap is not None else None
    except Exception:
        ad_budget_cap = None

    dont_change_price = _safe_bool(
        raw_constraints.get("dont_change_price"),
        default=False
    )

    notes = payload.get("notes")
    if notes is not None:
        notes = str(notes).strip() or None

    return {
        "primary_goal": primary_goal,
        "risk_level": risk_level,
        "constraints": {
            "max_tacos": max_tacos,
            "max_price_increase_pct": max_price_increase_pct,
            "ad_budget_cap": ad_budget_cap,
            "dont_change_price": dont_change_price,
        },
        "notes": notes,
    }


def _objective_from_row(row):
    if not row:
        return None

    return {
        "primary_goal": row.primary_goal,
        "risk_level": row.risk_level,
        "constraints": {
            "max_tacos": row.max_tacos,
            "max_price_increase_pct": (
                float(row.max_price_increase_pct)
                if row.max_price_increase_pct is not None else None
            ),
            "ad_budget_cap": (
                float(row.ad_budget_cap)
                if row.ad_budget_cap is not None else None
            ),
            "dont_change_price": bool(row.dont_change_price),
        },
        "notes": row.notes or None,
    }


def build_objective_response(row, objective_month):
    return {
        "id": row.id if row else None,
        "month": objective_month.strftime("%Y-%m"),
        "growth_intent": (row.growth_intent if row and row.growth_intent else "balanced"),
        "profit_priority": (row.profit_priority if row and row.profit_priority else "protect_growth"),
        "inventory_clearance_priority": (
            row.inventory_clearance_priority
            if row and row.inventory_clearance_priority is not None
            else False
        ),
        "business_context": row.business_context if row else None,
        "website_url": row.website_url if row else None,
        "ppt_file_name": row.ppt_file_name if row else None,
    }


@summary_bp.route("/summary", methods=["GET"])
def summary():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = payload.get("user_id")

        if not user_id:
            return jsonify({"error": "Invalid token payload: user_id missing"}), 401

        # ---------------- Query params ----------------
        country = (request.args.get("country", "uk") or "uk").strip().lower()
        marketplace_id = request.args.get("marketplace_id", type=int)

        period = (request.args.get("period") or "").strip().lower()
        timeline = (request.args.get("timeline") or "").strip().upper()
        year = request.args.get("year", type=int)

        if not period or not timeline or not year:
            return jsonify({"error": "Missing required query params: period, timeline, year"}), 400

        if period not in ("monthly", "quarterly", "yearly"):
            return jsonify({"error": "Invalid period. Allowed: monthly, quarterly, yearly"}), 400

        if period == "monthly":
            if not timeline.isdigit() or not (1 <= int(timeline) <= 12):
                return jsonify({"error": "Invalid timeline for monthly. Use '1'..'12'"}), 400

        elif period == "quarterly":
            if timeline not in ("Q1", "Q2", "Q3", "Q4"):
                return jsonify({"error": "Invalid timeline for quarterly. Use 'Q1'..'Q4'"}), 400

        elif period == "yearly":
            if timeline not in ("ALL", ""):
                return jsonify({"error": "Invalid timeline for yearly. Use 'ALL'"}), 400

        # Reuse the chatbot's opt-in free-provider chain for this dashboard only.
        ai_options = (
            {"chatbot_client": create_legacy_chat_client(), "allow_local_fallback": True}
            if groq_selected() else {}
        )
        if country == "global":
            result = get_or_create_global_summary(
                user_id=user_id,
                marketplace_id=marketplace_id,
                period=period,
                timeline=timeline,
                year=year,
                force_regenerate=False,
                **ai_options
            )
        else:
            result = get_or_create_summary(
                user_id=user_id,
                country=country,
                marketplace_id=marketplace_id,
                period=period,
                timeline=timeline,
                year=year,
                force_regenerate=False,
                **ai_options
            )

        return jsonify(result), 200

    except jwt.ExpiredSignatureError:
        return jsonify({"error": "Token has expired"}), 401

    except jwt.InvalidTokenError:
        return jsonify({"error": "Invalid token"}), 401

    except RateLimitError as e:
        db.session.rollback()
        error_body = getattr(e, "body", None)
        nested_error = error_body.get("error", {}) if isinstance(error_body, dict) else {}
        error_code = (
            getattr(e, "code", None)
            or (nested_error.get("code") if isinstance(nested_error, dict) else None)
        )
        error_type = nested_error.get("type") if isinstance(nested_error, dict) else None

        if error_code in {"insufficient_quota", "credit_balance_exhausted"} or error_type == "insufficient_quota":
            return jsonify({
                "error": (
                    "AI insights are temporarily unavailable because the AI service "
                    "has reached its usage limit. Please try again after the account "
                    "quota is restored, or contact your administrator."
                ),
                "code": "ai_quota_exhausted",
                "retryable": False,
            }), 503

        return jsonify({
            "error": "AI insights are temporarily busy. Please try again shortly.",
            "code": "ai_rate_limited",
            "retryable": True,
        }), 429

    except Exception as e:
        db.session.rollback()
        return jsonify({
            "error": "Server error",
            "details": str(e)
        }), 500


def get_month_start(value=None):
    if not value:
        now = datetime.utcnow()
        return date(now.year, now.month, 1)

    if isinstance(value, date):
        return date(value.year, value.month, 1)

    value = str(value).strip()
    try:
        if len(value) == 7:
            dt = datetime.strptime(value, "%Y-%m")
        else:
            dt = datetime.strptime(value, "%Y-%m-%d")
        return date(dt.year, dt.month, 1)
    except ValueError:
        raise ValueError("month must be in 'YYYY-MM' or 'YYYY-MM-DD'")


MID_MONTH_REMINDER_TIMEZONES = {
    "global": "Asia/Kolkata",
    "uk": "Europe/London",
    "us": "America/Los_Angeles",
    "ca": "America/Toronto",
}


def _mid_month_reminder_user_id():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return None, (jsonify({"error": "Authorization token is missing or invalid"}), 401)

    try:
        payload, _effective_user_id, _member_id = get_effective_user_id_from_token(auth_header.split(" ", 1)[1])
        user_id = payload.get("user_id")
        if not user_id:
            return None, (jsonify({"error": "Invalid token payload"}), 401)
        return int(user_id), None
    except Exception:
        return None, (jsonify({"error": "Invalid authorization token"}), 401)


@summary_bp.route("/mid-month-target-reminder", methods=["GET"])
def get_mid_month_target_reminder_status():
    user_id, auth_error = _mid_month_reminder_user_id()
    if auth_error:
        return auth_error

    region = (request.args.get("region") or "global").strip().lower()
    timezone_name = MID_MONTH_REMINDER_TIMEZONES.get(region)
    if not timezone_name:
        return jsonify({"error": "region must be one of global, uk, us, ca"}), 400

    try:
        today = datetime.now(ZoneInfo(timezone_name)).date()
        reminder_month = date(today.year, today.month, 1)
        pending = MidMonthTargetReminder.query.filter_by(
            user_id=user_id,
            reminder_month=reminder_month,
            viewed_at=None,
        ).first()

        if pending is None and today.day >= 15:
            current = MidMonthTargetReminder.query.filter_by(
                user_id=user_id,
                reminder_month=reminder_month,
            ).first()
            if current is None:
                pending = MidMonthTargetReminder(
                    user_id=user_id,
                    reminder_month=reminder_month,
                )
                db.session.add(pending)
                db.session.commit()
            elif current.viewed_at is None:
                pending = current

        return jsonify({
            "eligible": pending is not None,
            "month": pending.reminder_month.strftime("%Y-%m") if pending else None,
            "region": region,
        }), 200
    except Exception as e:
        db.session.rollback()
        return jsonify({"error": "Unable to check mid-month reminder", "details": str(e)}), 500


@summary_bp.route("/mid-month-target-reminder/viewed", methods=["POST"])
def mark_mid_month_target_reminder_viewed():
    user_id, auth_error = _mid_month_reminder_user_id()
    if auth_error:
        return auth_error

    body = request.get_json(silent=True) or {}
    try:
        reminder_month = get_month_start(body.get("month"))
    except ValueError as e:
        return jsonify({"error": str(e)}), 400

    try:
        reminder = MidMonthTargetReminder.query.filter_by(
            user_id=user_id,
            reminder_month=reminder_month,
        ).first()
        if reminder is None:
            return jsonify({"error": "No pending reminder found for this month"}), 404

        if reminder.viewed_at is None:
            reminder.viewed_at = datetime.utcnow()
            db.session.commit()

        return jsonify({
            "success": True,
            "month": reminder_month.strftime("%Y-%m"),
            "viewed_at": reminder.viewed_at.isoformat() if reminder.viewed_at else None,
        }), 200
    except Exception as e:
        db.session.rollback()
        return jsonify({"error": "Unable to update reminder status", "details": str(e)}), 500


@summary_bp.route("/objective", methods=["POST"])
def save_user_objective():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = payload.get("user_id")

        if not user_id:
            return jsonify({"error": "Invalid token payload"}), 401

        body = request.get_json() or {}

        country = (body.get("country") or "").strip().lower()
        if not country:
            return jsonify({"error": "country is required"}), 400

        try:
            objective_month = get_month_start(body.get("month"))
        except ValueError as e:
            return jsonify({"error": str(e)}), 400

        growth_intent = body.get("growth_intent", "balanced")
        profit_priority = body.get("profit_priority", "protect_growth")
        inventory_clearance_priority = body.get("inventory_clearance_priority", False)
        business_context = body.get("business_context")
        website_url = body.get("website_url")
        ppt_file_name = body.get("ppt_file_name")

        existing = UserObjective.query.filter_by(
            user_id=user_id,
            country=country,
            objective_month=objective_month
        ).first()

        if existing:
            existing.growth_intent = growth_intent
            existing.profit_priority = profit_priority
            existing.inventory_clearance_priority = inventory_clearance_priority
            existing.business_context = business_context
            existing.website_url = website_url
            existing.ppt_file_name = ppt_file_name

            db.session.commit()

            return jsonify({
                "message": "Objective updated successfully",
                "objective": {
                    "id": existing.id,
                    "month": existing.objective_month.strftime("%Y-%m"),
                    "growth_intent": existing.growth_intent or "balanced",
                    "profit_priority": existing.profit_priority or "protect_growth",
                    "inventory_clearance_priority": (
                        existing.inventory_clearance_priority
                        if existing.inventory_clearance_priority is not None else False
                    ),
                    "business_context": existing.business_context,
                    "website_url": existing.website_url,
                    "ppt_file_name": existing.ppt_file_name,
                }
            }), 200

        new_obj = UserObjective(
            user_id=user_id,
            country=country,
            objective_month=objective_month,
            growth_intent=growth_intent,
            profit_priority=profit_priority,
            inventory_clearance_priority=inventory_clearance_priority,
            business_context=business_context,
            website_url=website_url,
            ppt_file_name=ppt_file_name,
        )

        db.session.add(new_obj)
        db.session.commit()

        return jsonify({
            "message": "Objective created successfully",
            "objective": {
                "id": new_obj.id,
                "month": new_obj.objective_month.strftime("%Y-%m"),
                "growth_intent": new_obj.growth_intent or "balanced",
                "profit_priority": new_obj.profit_priority or "protect_growth",
                "inventory_clearance_priority": (
                    new_obj.inventory_clearance_priority
                    if new_obj.inventory_clearance_priority is not None else False
                ),
                "business_context": new_obj.business_context,
                "website_url": new_obj.website_url,
                "ppt_file_name": new_obj.ppt_file_name,
            }
        }), 201

    except Exception as e:
        db.session.rollback()
        return jsonify({"error": "Server error", "details": str(e)}), 500


@summary_bp.route("/objective", methods=["GET"])
def get_user_objective():
    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401

    token = auth_header.split(" ")[1]

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(token)
        user_id = payload.get("user_id")

        if not user_id:
            return jsonify({"error": "Invalid token payload"}), 401

        country = (request.args.get("country") or "").strip().lower()
        if not country:
            return jsonify({"error": "country is required"}), 400

        month = request.args.get("month")
        get_all = str(request.args.get("all", "false")).lower() in ("true", "1", "yes")

        query = UserObjective.query.filter_by(user_id=user_id, country=country)

        def build_objective(row, objective_month):
            return {
                "id": row.id if row else None,
                "month": objective_month.strftime("%Y-%m"),
                "growth_intent": row.growth_intent if row and row.growth_intent else "balanced",
                "profit_priority": row.profit_priority if row and row.profit_priority else "protect_growth",
                "inventory_clearance_priority": (
                    row.inventory_clearance_priority
                    if row and row.inventory_clearance_priority is not None else False
                ),
                "business_context": row.business_context if row else None,
                "website_url": row.website_url if row else None,
                "ppt_file_name": row.ppt_file_name if row else None,
            }

        # -------- ALL DATA --------
        if get_all:
            rows = query.order_by(UserObjective.objective_month.desc()).all()

            if not rows:
                default_month = get_month_start(month) if month else get_month_start()
                return jsonify({
                    "objectives": [
                        build_objective(None, default_month)
                    ]
                }), 200

            return jsonify({
                "objectives": [
                    build_objective(r, r.objective_month)
                    for r in rows
                ]
            }), 200

        # -------- SINGLE MONTH --------
        if month:
            objective_month = get_month_start(month)
        else:
            objective_month = get_month_start()

        row = query.filter_by(objective_month=objective_month).first()

        return jsonify({
            "objective": build_objective(row, objective_month)
        }), 200

    except Exception as e:
        return jsonify({"error": "Server error", "details": str(e)}), 500
