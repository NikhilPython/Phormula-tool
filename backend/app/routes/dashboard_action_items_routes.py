from datetime import datetime, timezone

import jwt
from flask import Blueprint, current_app, jsonify, request
from sqlalchemy.exc import SQLAlchemyError

from app import db
from app.models.user_models import Member
from app.utils.action_item_assignments import is_full_period, member_has_country, resolve_action_assignments
from app.utils.action_item_thresholds import (
    ACTION_ITEM_MARKETS, DEFAULT_ACTION_ITEM_THRESHOLDS, get_action_item_thresholds,
    save_action_item_thresholds, validate_action_item_thresholds,
)
from app.utils.dashboard_action_items_utils import get_dashboard_action_items
from app.utils.token_utils import get_effective_user_id_from_token


dashboard_action_items_bp = Blueprint("dashboard_action_items", __name__)


@dashboard_action_items_bp.route("/dashboard/action-item-thresholds/<country>", methods=["GET", "PUT", "OPTIONS"])
def action_item_thresholds(country):
    if request.method == "OPTIONS":
        return "", 204

    auth = request.headers.get("Authorization", "")
    if not auth.startswith("Bearer "):
        return jsonify({"error": "Authorization token is missing or invalid"}), 401
    try:
        _, user_id, member_id = get_effective_user_id_from_token(auth.split(" ", 1)[1])
    except (jwt.InvalidTokenError, TypeError, ValueError):
        return jsonify({"error": "Authorization token is invalid or expired"}), 401

    if country not in ACTION_ITEM_MARKETS:
        return jsonify({"error": "Unsupported marketplace"}), 400
    try:
        if request.method == "PUT":
            if member_id is not None:
                return jsonify({"error": "Only the account owner can edit alert thresholds"}), 403
            body = request.get_json(silent=True)
            thresholds = validate_action_item_thresholds(body.get("thresholds") if isinstance(body, dict) else None)
            save_action_item_thresholds(user_id, country, thresholds)
        thresholds = get_action_item_thresholds(user_id, country)
        return jsonify({"thresholds": thresholds, "defaults": DEFAULT_ACTION_ITEM_THRESHOLDS})
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    except SQLAlchemyError:
        db.session.rollback()
        return jsonify({"error": "Could not load or save alert thresholds"}), 503


@dashboard_action_items_bp.route("/dashboard/action-items", methods=["GET", "OPTIONS"])
def dashboard_action_items():
    if request.method == "OPTIONS":
        return jsonify({"message": "CORS Preflight OK"}), 200

    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return jsonify({"success": False, "error": "Authorization token is missing or invalid"}), 401

    try:
        payload, user_id, member_id = get_effective_user_id_from_token(
            auth_header.split(" ", 1)[1]
        )
    except jwt.ExpiredSignatureError:
        return jsonify({"success": False, "error": "Token has expired"}), 401
    except (jwt.InvalidTokenError, TypeError, ValueError):
        return jsonify({"success": False, "error": "Invalid token"}), 401

    country = str(request.args.get("country_key") or "").strip().lower()
    month = str(request.args.get("month_name") or "").strip().lower()
    year_raw = str(request.args.get("year") or "").strip()
    start_day_raw = str(request.args.get("start_day") or "").strip()
    end_day_raw = str(request.args.get("end_day") or "").strip()

    if not country or not month or not year_raw:
        return jsonify({
            "success": False,
            "message": "Missing required params: country_key, month_name, year",
        }), 400

    try:
        if member_id is not None or payload.get("is_member"):
            member = Member.query.filter_by(id=member_id, owner_user_id=user_id).first()
            if not member_has_country(member, country):
                return jsonify({"success": False, "error": "You do not have access to this marketplace"}), 403
        year = int(year_raw)
        if year < 2000 or year > 2100:
            raise ValueError("year must be between 2000 and 2100")
        start_day = int(start_day_raw) if start_day_raw else None
        end_day = int(end_day_raw) if end_day_raw else None
        if start_day is not None and not 1 <= start_day <= 31:
            raise ValueError("start_day must be between 1 and 31")
        if end_day is not None and not 1 <= end_day <= 31:
            raise ValueError("end_day must be between 1 and 31")
        checked_at = datetime.now(timezone.utc)
        inventory_only = request.args.get("inventory_summary_only") == "true"
        result = get_dashboard_action_items(
            user_id=user_id,
            country=country,
            month=month,
            year=year,
            start_day=start_day,
            end_day=end_day,
            inventory_summary_only=inventory_only,
        )
        if not inventory_only and is_full_period(country, month, year, start_day, end_day, checked_at):
            try:
                resolve_action_assignments(
                    user_id, country, month, year, result["items"], result["verified_action_ids"],
                    result["threshold_observations"], checked_at,
                )
            except SQLAlchemyError:
                db.session.rollback()
                current_app.logger.exception("Could not verify assigned action items")
        return jsonify(result), 200
    except ValueError as exc:
        return jsonify({"success": False, "message": str(exc)}), 400
    except RuntimeError as exc:
        return jsonify({"success": False, "message": str(exc)}), 503
    except Exception as exc:
        return jsonify({
            "success": False,
            "message": "Failed to build dashboard action items",
            "error": str(exc),
        }), 500
