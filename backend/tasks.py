from datetime import timedelta, datetime, timezone, date
import jwt
import requests
import re
from urllib.parse import urlencode
from app.routes.conversion_rate_routes import ensure_month_seeded, MONTHS_REVERSE_MAP
from app import create_app, db
from config import Config
from app.models.user_models import User, amazon_user as AmazonUser, Notification, NotificationAlertSKU
from app.services.live_bi_email_service import build_live_mtd_bi_payload
from app.utils.email_utils import (
    send_live_bi_email,
    get_user_email_and_name_by_id,
    get_user_brand_name_by_id,
    has_recent_bi_email,
    mark_bi_email_sent,
    send_daily_inventory_alert_email,
)
from app.services.amazon_monthly_sync_service import sync_monthly_transactions_for_user
from app.services.forecast_service import generate_forecast_for_user
from app.routes.forecast_routes import generate_forecast_core
from app.routes.live_data_bi_routes import build_weekly_email_summary_json
SECRET_KEY = Config.SECRET_KEY
flask_app = create_app()
celery_app = flask_app.extensions["celery"]
import os
from dotenv import load_dotenv, find_dotenv

dotenv_path = find_dotenv(filename=".env", usecwd=True)
load_dotenv(dotenv_path, override=True)

db_url = os.getenv("DATABASE_URL")
db_url1 = os.getenv("DATABASE_ADMIN_URL") or db_url


def _get_dashboard_email_recap_snapshot(user_id, country):
    """Read the latest fresh Dashboard MTD payload for scheduled BI email rendering."""
    try:
        from sqlalchemy import text
        from app.routes.amazon_api_routes import PHORMULA_ENGINE

        now_utc = datetime.now(timezone.utc)
        month_number = now_utc.month
        year_number = now_utc.year
        cutoff_ms = int((now_utc - timedelta(hours=36)).timestamp() * 1000)
        with PHORMULA_ENGINE.connect() as conn:
            payload = conn.execute(text("""
                SELECT payload
                FROM public.live_dashboard_cache
                WHERE user_id = :user_id
                  AND country = :country
                  AND month = :month
                  AND year = :year
                  AND saved_at >= :cutoff_ms
                ORDER BY saved_at DESC
                LIMIT 1
            """), {
                "user_id": int(user_id), "country": country,
                "month": month_number, "year": year_number,
                "cutoff_ms": cutoff_ms,
            }).scalar()

        if isinstance(payload, str):
            import json
            payload = json.loads(payload)
        if not isinstance(payload, dict):
            return None

        dashboard_data = payload.get("data") or {}
        current_totals = dashboard_data.get("totals") or {}
        derived_totals = dashboard_data.get("derived_totals") or {}
        previous_totals = (dashboard_data.get("previous_period") or {}).get("totals") or {}
        country_targets = payload.get("targetSummaries") or {}
        target = (country_targets.get(country) or {}).get("target_sales")

        current_skus = dashboard_data.get("skuwise_items") or []
        previous_skus = ((dashboard_data.get("previous_period") or {}).get("sku_metrics") or [])
        previous_by_sku = {
            str(row.get("sku") or "").strip().lower(): row
            for row in previous_skus if isinstance(row, dict)
        }
        candidates = []
        for row in current_skus:
            if not isinstance(row, dict):
                continue
            sku = str(row.get("sku") or "").strip()
            if not sku or sku.upper() in {"TOTAL", "GRAND_TOTAL"}:
                continue
            try:
                sales = float(row.get("net_sales") or 0)
            except (TypeError, ValueError):
                continue
            previous = previous_by_sku.get(sku.lower()) or {}
            try:
                previous_sales = float(previous.get("net_sales"))
            except (TypeError, ValueError):
                previous_sales = 0
            growth = (sales - previous_sales) / abs(previous_sales) * 100 if previous_sales else None
            candidates.append((row, sku, sales, growth))

        top = max(candidates, key=lambda item: item[2], default=None)
        with_growth = [item for item in candidates if item[3] is not None]
        highest = max(with_growth, key=lambda item: item[3], default=None)
        lowest = min(with_growth, key=lambda item: item[3], default=None)

        def highlight(title, item):
            if not item:
                return None
            row, sku, _, _ = item
            return {
                "title": title,
                "sku": sku,
                "name": row.get("product_name") or sku,
                "units": row.get("total_quantity", row.get("quantity", row.get("net_quantity"))),
                "asp": row.get("asp"),
                "net_sales": row.get("net_sales"),
                "acos": row.get("acos", row.get("ads_acos")),
                "cm2_profit": row.get("total_cm2_profit", row.get("cm2_profit")),
            }

        previous_net_sales = previous_totals.get("net_sales")
        previous_advertising = previous_totals.get("advertising_fees")
        return {
            "target_sales": target,
            "current": {
                "units": current_totals.get("quantity", current_totals.get("total_quantity")),
                "asp": derived_totals.get("asp", current_totals.get("asp")),
                "net_sales": derived_totals.get("net_sales", current_totals.get("net_sales")),
                "advertising": derived_totals.get("advertising_fees", current_totals.get("advertising_fees")),
                "tacos": current_totals.get("tacos_total_advertising_cost_of_sale"),
                "cm2_profit": derived_totals.get("cm2_profit", current_totals.get("cm2_profit")),
            },
            "previous": {
                "units": previous_totals.get("quantity", previous_totals.get("total_quantity")),
                "asp": previous_totals.get("asp"),
                "net_sales": previous_net_sales,
                "advertising": previous_advertising,
                "tacos": previous_totals.get("tacos_total_advertising_cost_of_sale"),
                "cm2_profit": previous_totals.get("cm2_profit"),
            },
            "sku_highlights": [item for item in (
                highlight("Top Selling SKU", top),
                highlight("Highest Net Sales Growth", highest),
                highlight("Lowest Net Sales Growth", lowest),
            ) if item],
        }
    except Exception as exc:
        print(f"[WARN] Could not load Dashboard recap snapshot for scheduled email: {exc}")
        return None

#---------------------------------------------  Celery Beat scheduled tasks for live BI email ---------------------------------------------------------#

def get_users_for_live_bi_email():
    try:
        amazon_rows = (
            db.session.query(
                AmazonUser.user_id.label("user_id"),
                AmazonUser.country_name.label("country_name"),
                AmazonUser.country_code.label("country_code"),
                AmazonUser.marketplace_id.label("marketplace_id"),
            )
            .filter(AmazonUser.user_id.isnot(None))
            .all()
        )

        user_ids = list({row.user_id for row in amazon_rows if row.user_id})

        if not user_ids:
            return []

        email_rows = (
            db.session.query(
                User.id.label("user_id"),
                User.email.label("email"),
            )
            .filter(User.id.in_(user_ids))
            .filter(User.email.isnot(None))
            .filter(User.is_verified.is_(True))
            .all()
        )

        email_map = {row.user_id: row.email for row in email_rows}

        users = []
        seen = set()

        for row in amazon_rows:
            user_id = row.user_id
            marketplace_id = row.marketplace_id
            email = email_map.get(user_id)

            if not email:
                print(f"[WARN] Skipping unverified/missing email user_id={user_id}")
                continue

            country = (
                row.country_name
                or row.country_code
                or MARKETPLACE_COUNTRY_MAP.get(marketplace_id)
                or ""
            )

            country = str(country).strip().lower()

            if country in ("gb", "uk", "united kingdom"):
                country = "uk"
            elif country in ("us", "usa", "united states", "na"):
                country = "us"

            if country not in ("uk", "us"):
                print(
                    f"[WARN] Skipping unsupported live BI country: "
                    f"user_id={user_id}, marketplace_id={marketplace_id}, country={country}"
                )
                continue

            key = (user_id, country)
            if key in seen:
                continue

            seen.add(key)

            users.append({
                "user_id": user_id,
                "email": email,
                "country": country,
            })

        print(f"[INFO] Live BI users selected from amazon_user: {users}")
        return users

    except Exception as e:
        db.session.rollback()
        print(f"[ERROR] get_users_for_live_bi_email failed: {repr(e)}")
        return []
    

@celery_app.task(name="tasks.send_live_bi_email_daily")
def send_live_bi_email_daily(country_filter=None):
    with flask_app.app_context():
        try:
            users = get_users_for_live_bi_email()
            processed = set()

            for user in users:
                try:
                    user_id = user["user_id"]
                    country = (user.get("country") or "uk").strip().lower()
                    if country_filter and country != country_filter.lower():
                        continue

                    dedupe_key = (user_id, country)
                    if dedupe_key in processed:
                        print(f"[INFO] Duplicate skipped in same run for user_id={user_id}, country={country}")
                        continue
                    processed.add(dedupe_key)

                    user_email = user.get("email") or get_user_email_and_name_by_id(user_id)

                    if not user_email:
                        print(f"[WARN] No email found for user_id={user_id}")
                        continue

                    if has_recent_bi_email(user_id, country, hours=24):
                        print(f"[INFO] Skipping recent BI email for user_id={user_id}, country={country}")
                        continue

                    result = build_live_mtd_bi_payload(
                        user_id=user_id,
                        country=country,
                        as_of=None,
                        start_day=None,
                        end_day=None,
                        generate_ai_insights=False,
                    )

                    if result.get("status") != "ok":
                        print(f"[INFO] Data still loading for user_id={user_id}, country={country}")
                        continue

                    email_token_payload = {
                        "user_id": user_id,
                        "email": user_email,
                        "scope": "live_mtd_bi",
                        "exp": datetime.utcnow() + timedelta(hours=24),
                    }

                    email_token = jwt.encode(
                        email_token_payload,
                        SECRET_KEY,
                        algorithm="HS256",
                    )

                    weekly_email_summary_json = result.get("weekly_email_summary_json")

                    if not weekly_email_summary_json:
                        weekly_email_summary_json = build_weekly_email_summary_json(
                            country=result["country"],
                            prev_label=result["prev_label"],
                            curr_label=result["curr_label"],
                            currency=result.get("currency") or {},
                            overall_summary=result.get("overall_summary") or {},
                            portfolio_recommendation=result.get("portfolio_recommendation"),
                            recommended_actions_mtd=result.get("recommended_actions_mtd") or {},
                            sku_strategy_actions=result.get("sku_strategy_actions") or {},
                            all_action_rows=(
                                result.get("all_action_rows")
                                or result.get("focus_sku_rows")
                                or []
                            ),
                            max_skus=3,
                        )

                    sent = send_live_bi_email(
                        to_email=user_email,
                        country=result["country"],
                        prev_label=result["prev_label"],
                        curr_label=result["curr_label"],
                        deep_link_token=email_token,
                        weekly_email_summary_json=weekly_email_summary_json,
                        brand_name=get_user_brand_name_by_id(user_id),
                        live_bi_data=result.get("response_payload"),
                        user_name=get_user_email_and_name_by_id(user_id)[1],
                        dashboard_recap=(result.get("response_payload") or {}).get("email_dashboard_recap"),
                    )

                    if sent:
                        mark_bi_email_sent(user_id, country)

                except Exception as e:
                    print(f"[ERROR] Failed for user={user}: {e}")

        except Exception as e:
            print(f"[ERROR] send_live_bi_email_daily crashed: {e}")

#---------------------------------------------  Celery Beat scheduled tasks currency rates seeding ---------------------------------------------------------#

@celery_app.task(name="tasks.seed_currency_rates_monthly")
def seed_currency_rates_monthly():
    with flask_app.app_context():
        try:
            today = date.today()
            year = today.year
            month_name = MONTHS_REVERSE_MAP[today.month]

            already_seeded = ensure_month_seeded(
                year=year,
                month=month_name,
            )

            if already_seeded:
                print(f"[INFO] Currency rates already seeded for {month_name} {year}")
            else:
                print(f"[INFO] Currency rates fetched and stored for {month_name} {year}")

        except Exception as e:
            db.session.rollback()
            print(f"[ERROR] seed_currency_rates_monthly failed: {e}")

#---------------------------------------------  Celery Beat scheduled tasks for Amazon monthly sync ---------------------------------------------------------#
MARKETPLACE_COUNTRY_MAP = {
    "A1F83G8C2ARO7P": "uk",
    "ATVPDKIKX0DER": "us",
}

def get_users_for_monthly_amazon_sync():
    try:
        amazon_rows = (
            db.session.query(
                AmazonUser.user_id.label("user_id"),
                AmazonUser.country_code.label("country"),
                AmazonUser.marketplace_id.label("marketplace_id"),
            )
            .filter(AmazonUser.refresh_token.isnot(None))
            .filter(AmazonUser.marketplace_id.isnot(None))
            .all()
        )

        user_ids = list({row.user_id for row in amazon_rows if row.user_id})

        if not user_ids:
            return []

        email_rows = (
            db.session.query(
                User.id.label("user_id"),
                User.email.label("email"),
            )
            .filter(User.id.in_(user_ids))
            .filter(User.is_verified.is_(True))
            .all()
        )

        email_map = {row.user_id: row.email for row in email_rows}

        users = []
        seen = set()

        for row in amazon_rows:
            marketplace_id = row.marketplace_id
            country = (row.country or "").strip().lower()

            if country in ("gb", "uk"):
                country = "uk"
            elif country in ("us", "usa", "na"):
                country = "us"

            if not country:
                country = MARKETPLACE_COUNTRY_MAP.get(marketplace_id)

            if country not in ("uk", "us"):
                print(
                    f"[WARN] Skipping unsupported marketplace/country: "
                    f"user_id={row.user_id}, marketplace_id={marketplace_id}, country={country}"
                )
                continue

            email = email_map.get(row.user_id)

            if not email:
                print(f"[WARN] Skipping unverified/missing user_id={row.user_id}")
                continue

            key = (row.user_id, marketplace_id)

            if key in seen:
                continue

            seen.add(key)

            users.append({
                "user_id": row.user_id,
                "email": email,
                "country": country,
                "marketplace_id": marketplace_id,
            })

        return users

    except Exception as e:
        db.session.rollback()
        print(f"[ERROR] get_users_for_monthly_amazon_sync failed: {repr(e)}")
        return []
         

from sqlalchemy import text, func
import pandas as pd
@celery_app.task(name="tasks.sync_amazon_monthly_transactions")
def sync_amazon_monthly_transactions(country_filter=None):
    with flask_app.app_context():
        try:
            today = date.today()

            if today.month == 1:
                year = today.year - 1
                month = 12
            else:
                year = today.year
                month = today.month - 1

            print(f"[INFO] Running Amazon monthly sync for year={year}, month={month}")

            users = get_users_for_monthly_amazon_sync()
            processed = set()

            for user in users:
                try:
                    user_id = user["user_id"]
                    country = (user.get("country") or "").strip().lower()
                    if country_filter and country != country_filter.lower():
                        continue
                    marketplace_id = user.get("marketplace_id")

                    dedupe_key = (user_id, marketplace_id)

                    if dedupe_key in processed:
                        print(
                            f"[INFO] Duplicate skipped for "
                            f"user_id={user_id}, marketplace_id={marketplace_id}"
                        )
                        continue

                    processed.add(dedupe_key)

                    print(
                        f"[INFO] Sync started for user_id={user_id}, "
                        f"country={country}, marketplace_id={marketplace_id}"
                    )

                    result = sync_monthly_transactions_for_user(
                        user_id=user_id,
                        year=year,
                        month=month,
                        country=country,
                        marketplace_id=marketplace_id,
                        # Match the direct monthly route/UI fetch. For US,
                        # filtering to RELEASED only misses deferred
                        # transactions that still belong in the monthly P&L.
                        transaction_status="all",
                        transaction_type_filter=None,
                        store_in_db=True,
                        run_upload=True,
                        db_url=db_url,
                        db_url_aux=db_url1,
                    )

                    if not result.get("success"):
                        raise Exception(f"Pipeline failed: {result}")

                    print(
                        f"[INFO] Amazon monthly transactions synced for "
                        f"user_id={user_id}, country={country}, "
                        f"marketplace_id={marketplace_id}, year={year}, month={month}, "
                        f"count={result.get('count', 0)}"
                    )

                except Exception as e:
                    db.session.rollback()
                    print(f"[ERROR] sync failed for user={user}: {repr(e)}")
                    continue

        except Exception as e:
            db.session.rollback()
            print(f"[ERROR] sync_amazon_monthly_transactions crashed: {repr(e)}")

        finally:
            db.session.remove()

#---------------------------------------------  Celery Beat scheduled tasks for monthly forecast generation ---------------------------------------------------------#

def get_users_for_monthly_forecast():
    try:
        amazon_rows = (
            db.session.query(
                AmazonUser.user_id.label("user_id"),
                AmazonUser.country_name.label("country"),
                AmazonUser.country_code.label("country_code"),
                AmazonUser.marketplace_id.label("marketplace_id"),
            )
            .filter(AmazonUser.user_id.isnot(None))
            .all()
        )

        users = []
        seen = set()

        for row in amazon_rows:
            user_id = row.user_id
            marketplace_id = row.marketplace_id

            country = (
                row.country
                or row.country_code
                or MARKETPLACE_COUNTRY_MAP.get(marketplace_id)
                or ""
            )

            country = str(country).strip().lower()

            if country in ("gb", "uk", "united kingdom"):
                country = "uk"
            elif country in ("us", "usa", "united states", "na"):
                country = "us"

            if country not in ("uk", "us"):
                print(
                    f"[WARN] Skipping unsupported forecast country: "
                    f"user_id={user_id}, marketplace_id={marketplace_id}, country={country}"
                )
                continue

            key = (user_id, country)
            if not user_id or key in seen:
                continue

            seen.add(key)

            users.append({
                "user_id": user_id,
                "country": country,
            })

        print(f"[INFO] Forecast users selected from amazon_user: {users}")
        return users

    except Exception as e:
        db.session.rollback()
        print(f"[ERROR] get_users_for_monthly_forecast failed: {repr(e)}")
        return []
    

@celery_app.task(name="tasks.generate_monthly_forecast_files")
def generate_monthly_forecast_files(country_filter=None):
    with flask_app.app_context():
        try:
            today = date.today()
            mv = today.strftime("%B").lower()
            year = str(today.year)

            users = get_users_for_monthly_forecast()
            processed = set()

            for user in users:
                try:
                    user_id = user["user_id"]
                    country = (user.get("country") or "uk").strip().lower()
                    if country_filter and country != country_filter.lower():
                        continue

                    dedupe_key = (user_id, country)
                    if dedupe_key in processed:
                        continue
                    processed.add(dedupe_key)

                    result = generate_forecast_for_user(
                        user_id=user_id,
                        country=country,
                        mv=mv,
                        year=year,
                        send_email=True,
                    )

                    if result.get("success"):
                        print(
                            f"[INFO] Forecast generated for "
                            f"user_id={user_id}, country={country}, month={mv}, year={year}"
                        )
                    else:
                        print(
                            f"[ERROR] Forecast generation failed for "
                            f"user_id={user_id}, country={country}: {result}"
                        )

                except Exception as e:
                    print(f"[ERROR] generate_monthly_forecast_files failed for user={user}: {e}")

        except Exception as e:
            print(f"[ERROR] generate_monthly_forecast_files crashed: {e}")

#---------------------------------------------- Celery Beat scheduled tasks  for daily ----------------------------------------------------#

def _make_internal_user_token(user_id, email=None):
    payload = {
        "user_id": user_id,
        "email": email,
        "scope": "daily_dashboard_refresh",
        "exp": datetime.utcnow() + timedelta(hours=2),
    }

    return jwt.encode(payload, SECRET_KEY, algorithm="HS256")


@celery_app.task(name="tasks.refresh_dashboard_daily")
def refresh_dashboard_daily(country_filter=None):
    """
    Daily backend refresh, same purpose as Refresh button.
    Runs country-wise and stores dashboard cache in public.live_data.
    """
    with flask_app.app_context():
        try:
            base_url = os.getenv("BACKEND_BASE_URL") or os.getenv("API_BASE_URL")

            if not base_url:
                print("[ERROR] BACKEND_BASE_URL/API_BASE_URL is not set")
                return

            base_url = base_url.rstrip("/")

            users = get_users_for_monthly_amazon_sync()
            processed = set()

            for user in users:
                try:
                    user_id = user["user_id"]
                    email = user.get("email")
                    country = (user.get("country") or "").strip().lower()
                    marketplace_id = user.get("marketplace_id")

                    if country_filter and country != country_filter.lower():
                        continue

                    if country not in ("uk", "us"):
                        continue

                    dedupe_key = (user_id, country, marketplace_id)
                    if dedupe_key in processed:
                        continue

                    processed.add(dedupe_key)

                    token = _make_internal_user_token(user_id, email)

                    headers = {
                        "Accept": "application/json",
                        "Content-Type": "application/json",
                        "Authorization": f"Bearer {token}",
                    }

                    print(
                        f"[INFO] Daily dashboard refresh started: "
                        f"user_id={user_id}, country={country}, marketplace_id={marketplace_id}"
                    )

                    today = date.today()
                    month_name = today.strftime("%B").lower()

                    mtd_payload = None
                    live_bi_payload = None
                    last30_bi_payload = None
                    ads_payload = None

                    # 1) Amazon MTD transactions
                    params = {
                        "country": country,
                        "marketplace_id": marketplace_id,
                        "store_in_db": "true",
                        "format": "json",
                    }

                    res = requests.get(
                        f"{base_url}/amazon_api/finances/mtd_transactions?{urlencode(params)}",
                        headers=headers,
                        timeout=900,
                    )

                    if not res.ok:
                        print(
                            f"[ERROR] mtd_transactions failed "
                            f"user_id={user_id}, country={country}, "
                            f"status={res.status_code}, body={res.text[:500]}"
                        )
                    else:
                        mtd_payload = _safe_json_response(res)
                        print(
                            f"[INFO] mtd_transactions refreshed "
                            f"user_id={user_id}, country={country}"
                        )

                    # 2) Live MTD BI
                    live_bi_params = {
                        "countryName": country,
                        "ranged": "MTD",
                        "month": month_name,
                        "year": str(today.year),
                        "generate_ai_insights": "false",
                        "start_day": "1",
                        "end_day": str(today.day),
                    }

                    res = requests.get(
                        f"{base_url}/live_mtd_bi?{urlencode(live_bi_params)}",
                        headers=headers,
                        timeout=900,
                    )

                    if not res.ok:
                        print(
                            f"[ERROR] live_mtd_bi failed "
                            f"user_id={user_id}, country={country}, "
                            f"status={res.status_code}, body={res.text[:500]}"
                        )
                    else:
                        live_bi_payload = _safe_json_response(res)
                        print(
                            f"[INFO] live_mtd_bi refreshed "
                            f"user_id={user_id}, country={country}"
                        )

                    # 3) Ads monthly SP/SD/SB DB refresh
                    include = ["SP", "SD", "SB"]

                    ads_body = {
                        "month": today.month,
                        "year": today.year,
                        "country": country.upper(),
                        "include": include,
                    }

                    res = requests.post(
                        f"{base_url}/api/ads/monthly_sp_sd_to_db",
                        headers=headers,
                        json=ads_body,
                        timeout=900,
                    )

                    if not res.ok:
                        print(
                            f"[ERROR] monthly_sp_sd_to_db failed "
                            f"user_id={user_id}, country={country}, "
                            f"status={res.status_code}, body={res.text[:500]}"
                        )
                    else:
                        ads_payload = _safe_json_response(res)
                        print(
                            f"[INFO] ads monthly refresh done "
                            f"user_id={user_id}, country={country}"
                        )

                    # 3b) Refresh and cache Last 30 days after Ads data updates.
                    last30_params = {
                        "countryName": country,
                        "as_of": today.isoformat(),
                    }
                    res = requests.get(
                        f"{base_url}/live_last_30_days?{urlencode(last30_params)}",
                        headers=headers,
                        timeout=900,
                    )
                    if not res.ok:
                        print(
                            f"[WARN] live_last_30_days failed "
                            f"user_id={user_id}, country={country}, "
                            f"status={res.status_code}, body={res.text[:500]}"
                        )
                    else:
                        last30_bi_payload = _safe_json_response(res)
                        print(
                            f"[INFO] live_last_30_days refreshed "
                            f"user_id={user_id}, country={country}"
                        )

                    # 4) Save refreshed dashboard cache into public.live_data
                    if not mtd_payload or not live_bi_payload:
                        raise RuntimeError(
                            f"Required dashboard data missing: "
                            f"user_id={user_id}, country={country}"
                        )

                    save_result = _post_live_dashboard_cache(
                        base_url=base_url,
                        headers=headers,
                        user_id=user_id,
                        country=country,
                        mtd_payload=mtd_payload,
                        live_bi_payload=live_bi_payload,
                        last30_bi_payload=last30_bi_payload,
                        ads_payload=ads_payload,
                    )

                    if not save_result or not save_result.get("success"):
                        raise RuntimeError(
                            f"Dashboard cache save failed: "
                            f"user_id={user_id}, country={country}, "
                            f"result={save_result}"
                        )

                    print(
                        f"[INFO] Daily dashboard cache saved successfully: "
                        f"user_id={user_id}, country={country}, "
                        f"cache_key={save_result.get('cache_key')}"
                    )

                except Exception as e:
                    db.session.rollback()
                    print(f"[ERROR] Daily dashboard refresh failed for user={user}: {repr(e)}")
                    continue

        except Exception as e:
            db.session.rollback()
            print(f"[ERROR] refresh_dashboard_daily crashed: {repr(e)}")

        finally:
            db.session.remove()
            

def _country_dashboard_meta(country: str):
    country = (country or "").strip().lower()

    if country == "us":
        return {
            "platform": "amazon-us",
            "region": "US",
            "country": "us",
        }

    return {
        "platform": "amazon-uk",
        "region": "UK",
        "country": "uk",
    }


def _safe_json_response(res):
    try:
        return res.json()
    except Exception:
        return {
            "success": False,
            "raw": res.text[:1000] if hasattr(res, "text") else None,
        }


def _post_live_dashboard_cache(
    *,
    base_url: str,
    headers: dict,
    user_id: int,
    country: str,
    mtd_payload: dict | None,
    live_bi_payload: dict | None,
    last30_bi_payload: dict | None,
    ads_payload: dict | None,
):
    today = date.today()
    meta = _country_dashboard_meta(country)

    saved_at_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    cache_payload = {
        "schemaVersion": 10,
        "complete": True,
        "data": mtd_payload,
        "liveBiPayload": live_bi_payload,
        "biPeriods": (live_bi_payload or {}).get("periods"),
        "biDailySeries": (live_bi_payload or {}).get("daily_series"),
        "biAlignedTotals": (live_bi_payload or {}).get("aligned_totals"),
        "last30BiPayload": last30_bi_payload,
        "monthlySpPayload": ads_payload,
        "biStatus": "ready" if live_bi_payload else "idle",
        "liveBiReady": bool(live_bi_payload),
        # This is the actual cache refresh time. The frontend should use this
        # for "Last updated", not the last transaction date in biDailySeries.
        "savedAt": saved_at_ms,
        "lastUpdatedAt": datetime.now(timezone.utc).isoformat(),
        "source": "celery_refresh_dashboard_daily",
    }

    save_body = {
        "country": meta["country"],
        "platform": meta["platform"],
        "region": meta["region"],
        "month": today.month,
        "year": today.year,
        "startDay": None,
        "endDay": None,
        "savedAt": saved_at_ms,
        "cachePayload": cache_payload,
    }

    res = requests.post(
        f"{base_url}/amazon_api/live-dashboard/save",
        headers=headers,
        json=save_body,
        timeout=900,
    )

    if not res.ok:
        print(
            f"[ERROR] live-dashboard/save failed "
            f"user_id={user_id}, country={country}, "
            f"status={res.status_code}, body={res.text[:500]}"
        )
        return None

    json_data = _safe_json_response(res)

    if not json_data.get("success"):
        print(
            f"[ERROR] Dashboard cache API rejected save: "
            f"user_id={user_id}, country={country}, "
            f"response={json_data}"
        )
        return None

    print(
        f"[INFO] live-dashboard cache saved "
        f"user_id={user_id}, country={country}, "
        f"cache_key={json_data.get('cache_key')}"
    )

    return json_data

#---------------------------------------------  Celery Beat scheduled tasks for AI Agent summaries ---------------------------------------------------------#

def should_run_now(schedule, now):
    # -----------------------
    # TIME MATCH
    # -----------------------
    if now.hour != schedule.preferred_hour:
        return False

    if abs(now.minute - schedule.preferred_minute) > 5:
        return False

    # -----------------------
    # DUPLICATE PROTECTION
    # -----------------------
    if schedule.last_run_at:
        last = schedule.last_run_at

        # weekly → only once per week
        if schedule.frequency == "weekly":
            if (
                last.isocalendar().year == now.isocalendar().year
                and last.isocalendar().week == now.isocalendar().week
            ):
                return False

        # monthly → only once per month
        if schedule.frequency == "monthly":
            if last.year == now.year and last.month == now.month:
                return False

    # -----------------------
    # WEEKLY
    # -----------------------
    if schedule.frequency == "weekly":
        return now.weekday() == 0  # Monday

    # -----------------------
    # MONTHLY
    # -----------------------
    if schedule.frequency == "monthly":
        if getattr(schedule, "day_of_month", None):
            return now.day == schedule.day_of_month
        return now.day == 1

    return False

@celery_app.task(name="tasks.run_agent_schedules")
def run_agent_schedules():
    with flask_app.app_context():
        try:
            from datetime import datetime
            from app.models.user_models import AgentEmailSchedule
            from app.ai_agent.service import run_agent
            from app.ai_agent.email_service import send_agent_email
            from app import db

            now = datetime.now()

            # 🔥 FETCH FULL SCHEDULES
            schedules = db.session.query(AgentEmailSchedule).filter_by(enabled=True).all()

            for schedule in schedules:
                try:
                    # -----------------------
                    # STEP 1: SHOULD RUN?
                    # -----------------------
                    if not should_run_now(schedule, now):
                        continue

                    # -----------------------
                    # STEP 2: VALIDATE QUERY
                    # -----------------------
                    if not schedule.query:
                        print(f"[WARN] Missing query for schedule_id={schedule.id}")
                        continue

                    # -----------------------
                    # STEP 3: RUN AGENT
                    # -----------------------
                    result = run_agent(
                        user_id=schedule.user_id,
                        country=schedule.country,
                        user_query=schedule.query
                    )

                    # -----------------------
                    # STEP 4: FORMAT EMAIL
                    # -----------------------
                    response_text = result.get("response", "")

                    html_body = f"""
                    <html><body style='font-family:Arial,sans-serif;color:#1f2937;'>
                    <p>{response_text.replace(chr(10), '<br>')}</p>
                    </body></html>
                    """

                    # -----------------------
                    # STEP 5: SEND EMAIL
                    # -----------------------
                    subject = f"Scheduled Report - {schedule.query[:60]}"

                    send_agent_email(
                        user_id=schedule.user_id,
                        subject=subject,
                        html_body=html_body
                    )

                    # -----------------------
                    # STEP 6: MARK AS SENT
                    # -----------------------
                    schedule.last_run_at = now
                    db.session.add(schedule)
                    db.session.commit()

                    print(
                        f"[INFO] Scheduled email sent → user={schedule.user_id}, schedule_id={schedule.id}"
                    )

                except Exception as e:
                    db.session.rollback()
                    print(f"[ERROR] Schedule failed id={schedule.id}: {e}")

        except Exception as e:
            print(f"[ERROR] run_agent_schedules crashed: {e}")

            

#--------------------------------------------- Daily country-wise inventory alert emails ---------------------------------------------#

def _get_active_inventory_high_alerts(user_id: int, country: str):
    notification = (
        db.session.query(Notification)
        .filter(Notification.user_id == user_id)
        .filter(Notification.country == country)
        .first()
    )

    response_data = {}
    if notification:
        response_data = notification.data or {}
        if not isinstance(response_data, dict):
            response_data = {}

    ratio_by_sku = {}
    for item in response_data.values():
        if not isinstance(item, dict):
            continue
        item_sku = str(item.get("sku") or "").strip().upper()
        if item_sku:
            ratio_by_sku[item_sku] = item.get("inventory_coverage_ratio")

    rows = (
        db.session.query(NotificationAlertSKU)
        .filter(NotificationAlertSKU.user_id == user_id)
        .filter(NotificationAlertSKU.country == country)
        .filter(NotificationAlertSKU.is_active.is_(True))
        .filter(func.lower(NotificationAlertSKU.alert) == "high alert")
        .order_by(NotificationAlertSKU.last_alert_time.desc())
        .all()
    )

    alerts = []
    for row in rows:
        alert_type = row.alert_type or "Coverage ratio is low"
        sku_key = str(row.sku or "").strip().upper()
        ratio = ratio_by_sku.get(sku_key)

        if ratio is None:
            # Fallback for older rows where the ratio may be embedded in text.
            match = re.search(
                r"coverage\s*ratio(?:\s*\(in\s*months\))?[^0-9-]*(-?\d+(?:\.\d+)?)",
                str(alert_type),
                flags=re.IGNORECASE,
            )
            if match:
                try:
                    ratio = float(match.group(1))
                except (TypeError, ValueError):
                    ratio = None

        alerts.append({
            "sku": row.sku,
            "product_name": row.product_name,
            "inventory_coverage_ratio": ratio,
            "alert": row.alert,
            "alert_type": alert_type,
            "last_alert_time": row.last_alert_time,
        })

    return alerts


@celery_app.task(name="tasks.send_daily_inventory_alert_emails")
def send_daily_inventory_alert_emails(country_filter=None):
    """Send one separate UK or US inventory-alert email per connected user."""
    with flask_app.app_context():
        country = str(country_filter or "").strip().lower()
        if country not in {"uk", "us"}:
            print(f"[ERROR] Unsupported inventory-alert country: {country_filter}")
            return {"success": False, "error": "country must be uk or us"}

        stats = {
            "success": True,
            "country": country,
            "users_checked": 0,
            "emails_sent": 0,
            "emails_failed": 0,
        }

        try:
            users = get_users_for_live_bi_email()
            processed = set()

            for user in users:
                if (user.get("country") or "").strip().lower() != country:
                    continue

                user_id = user["user_id"]
                if user_id in processed:
                    continue
                processed.add(user_id)
                stats["users_checked"] += 1

                try:
                    user_email = user.get("email")
                    if not user_email:
                        print(
                            f"[WARN] Missing email for inventory alert "
                            f"user_id={user_id}, country={country}"
                        )
                        stats["emails_failed"] += 1
                        continue

                    email_value, user_name = get_user_email_and_name_by_id(user_id)
                    user_email = email_value or user_email
                    alerts = _get_active_inventory_high_alerts(user_id, country)

                    sent = send_daily_inventory_alert_email(
                        to_email=user_email,
                        user_name=user_name or "there",
                        country=country,
                        alerts=alerts,
                    )

                    if sent:
                        stats["emails_sent"] += 1
                    else:
                        stats["emails_failed"] += 1

                except Exception as exc:
                    db.session.rollback()
                    stats["emails_failed"] += 1
                    print(
                        f"[ERROR] Daily inventory alert failed "
                        f"user_id={user_id}, country={country}: {repr(exc)}"
                    )

            print(f"[INFO] Daily inventory alert result: {stats}")
            return stats

        except Exception as exc:
            db.session.rollback()
            stats["success"] = False
            stats["error"] = str(exc)
            print(f"[ERROR] send_daily_inventory_alert_emails crashed: {repr(exc)}")
            return stats

        finally:
            db.session.remove()

# Manual dashboard background refresh is registered separately from Celery Beat jobs.
from dashboard_background_refresh import register_background_dashboard_refresh
register_background_dashboard_refresh(celery_app, flask_app)
