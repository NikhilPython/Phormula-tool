from __future__ import annotations
import base64, io, os, calendar, inspect
import urllib.parse
from sqlalchemy import text
from datetime import datetime, timedelta, date
import re
import pandas as pd
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Optional
from datetime import datetime, timezone
from sqlalchemy.dialects.postgresql import insert as pg_insert
from config import Config
from dotenv import find_dotenv, load_dotenv
from flask import request
from sqlalchemy.dialects.postgresql import insert
from app import db
from app.models.user_models import UploadHistory, Liveorder
from app.utils.us_process_utils  import process_skuwise_us_data , process_us_yearly_skuwise_data, process_us_quarterly_skuwise_data
from app.utils.uk_process_utils import process_skuwise_data , process_quarterly_skuwise_data, process_yearly_skuwise_data 
from app.utils.plotting_utils import ( apply_modifications_fatch 
)
from app.utils.currency_utils import (  process_global_yearly_skuwise_data ,
    process_global_quarterly_skuwise_data , 
    process_global_monthly_skuwise_data,
    fetch_sku_prices_as_of,
)
import boto3, requests, json, time
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from dateutil import parser
from app.models.user_models import db, Product
from app.utils.formulas_utils import uk_profit, safe_num, uk_advertising, uk_platform_fee
from app.routes.live_data_bi_routes import construct_prev_table_name, engine_hist, compute_sku_metrics_from_df
from typing import Optional, Tuple, List, Dict, Any
from datetime import datetime, timezone
from sqlalchemy import create_engine, MetaData, Table, Column, Integer, String, Float, text
from zoneinfo import ZoneInfo
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Tuple, Optional
from sqlalchemy import and_, text, create_engine
from config import Config
SECRET_KEY = Config.SECRET_KEY



# ---------------------------------------------------------
# CURRENCY MAP
# ---------------------------------------------------------
COUNTRY_TO_SELECTED_CURRENCY = {
    "uk": "GBP",
    "us": "USD",
    "india": "INR",
}

# sku table currency column is INR (per your screenshot)
DEFAULT_SKU_PRICE_CURRENCY = "INR"

# --- load .env robustly (works no matter where you run `flask run`) ---
dotenv_path = find_dotenv(filename=".env", usecwd=True)
load_dotenv(dotenv_path, override=True)

load_dotenv()
db_url  = os.getenv('DATABASE_URL')
db_url1 = os.getenv('DATABASE_ADMIN_URL') or db_url  # fallback

PHORMULA_ENGINE = create_engine(db_url, pool_pre_ping=True)
ADMIN_ENGINE = create_engine(db_url1, pool_pre_ping=True)

if not db_url:
    raise RuntimeError("DATABASE_URL is not set")
if not db_url1:
    # optional: log a warning if using fallback
    pass


# ------------------------------------------------- Amazon Client -------------------------------------------------

class AmazonSPAPIClient:
    TOKEN_URL = "https://api.amazon.com/auth/o2/token"

    # We only support NA + UK
    PROD_ENDPOINTS = {
        "us-east-1": "https://sellingpartnerapi-na.amazon.com",   # US & CA
        "eu-west-1": "https://sellingpartnerapi-eu.amazon.com",   # UK
    }

    # Marketplaces we allow
    ALLOWED_MARKETPLACES = {
        "ATVPDKIKX0DER",  # US
        "A1F83G8C2ARO7P", # UK
        "A2EUQ1WTGCTBG2", # CA
    }

    # Default marketplace (per region) for convenience
    DEFAULT_MARKETPLACE_BY_REGION = {
        "us-east-1": "ATVPDKIKX0DER",  # default: US
        "eu-west-1": "A1F83G8C2ARO7P", # default: UK
    }

    # Region used per marketplace
    MARKETPLACE_REGION = {
        "ATVPDKIKX0DER": "us-east-1",  # US
        "A2EUQ1WTGCTBG2": "us-east-1", # CA
        "A1F83G8C2ARO7P": "eu-west-1", # UK
    }

    # Seller Central host per marketplace (consent screen)
    SELLER_CENTRAL_BY_MKT = {
        "ATVPDKIKX0DER": "https://sellercentral.amazon.com",    # US
        "A1F83G8C2ARO7P": "https://sellercentral.amazon.co.uk", # UK
        "A2EUQ1WTGCTBG2": "https://sellercentral.amazon.ca",    # CA
    }

    def __init__(self) -> None:
        env_region = os.getenv("AMAZON_REGION", "us-east-1")
        env_marketplace = os.getenv(
            "AMAZON_MARKETPLACE_ID",
            self.DEFAULT_MARKETPLACE_BY_REGION.get(env_region, "ATVPDKIKX0DER"),
        )
        if env_marketplace not in self.ALLOWED_MARKETPLACES:
            env_marketplace = "ATVPDKIKX0DER"
        self.marketplace_id = env_marketplace
        self.region = self.MARKETPLACE_REGION[self.marketplace_id]

        self.client_id = os.getenv("AMAZON_CLIENT_ID", "")
        self.client_secret = os.getenv("AMAZON_CLIENT_SECRET", "")
        self.app_id = os.getenv("AMAZON_APP_ID", "")
        self.redirect_uri = os.getenv("AMAZON_REDIRECT_URI", "http://127.0.0.1:5000/amazon_api/callback")

        self.api_base_url = self.PROD_ENDPOINTS[self.region]

        self.session = boto3.Session(
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            region_name=self.region,
        )

        self._access_token: Optional[str] = None
        self._token_expires_at: Optional[datetime] = None

        # Refresh token from env or .refresh_token file
        self.refresh_token = (os.getenv("AMAZON_REFRESH_TOKEN") or "").strip()
        if not self.refresh_token:
            try:
                with open(".refresh_token", "r") as f:
                    self.refresh_token = f.read().strip()
            except FileNotFoundError:
                pass


    def set_region(self, region: str):
        if region not in self.PROD_ENDPOINTS:
            return
        old_region = self.region
        old_base_url = self.api_base_url
        old_marketplace_id = self.marketplace_id
        self.region = region
        self.api_base_url = self.PROD_ENDPOINTS[region]
        self.session = boto3.Session(
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            region_name=region,
        )
        # Ensure marketplace matches region
        if (self.marketplace_id not in self.ALLOWED_MARKETPLACES or
                self.MARKETPLACE_REGION[self.marketplace_id] != region):
            self.marketplace_id = self.DEFAULT_MARKETPLACE_BY_REGION[region]
        if (
            old_region != self.region
            or old_base_url != self.api_base_url
            or old_marketplace_id != self.marketplace_id
        ):
            self._access_token = None
            self._token_expires_at = None

    def set_marketplace(self, mkt: str):
        if not mkt or mkt not in self.ALLOWED_MARKETPLACES:
            return
        self.marketplace_id = mkt
        self.set_region(self.MARKETPLACE_REGION[mkt])

    def set_refresh_token(self, refresh_token: str):
        refresh_token = (refresh_token or "").strip()
        if refresh_token != self.refresh_token:
            self._access_token = None
            self._token_expires_at = None
        self.refresh_token = refresh_token

    def get_oauth_url(self, state: str) -> str:
        base = self.SELLER_CENTRAL_BY_MKT.get(self.marketplace_id, "https://sellercentral.amazon.com")
        params = {
            "application_id": self.app_id,
            "state": state,
            "redirect_uri": self.redirect_uri,
            "version": "beta",
        }
        return f"{base}/apps/authorize/consent?{urllib.parse.urlencode(params)}"

    def exchange_auth_code_for_refresh_token(self, spapi_oauth_code: str) -> Optional[str]:
        try:
            r = requests.post(
                self.TOKEN_URL,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                data={
                    "grant_type": "authorization_code",
                    "code": spapi_oauth_code,
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                    "redirect_uri": self.redirect_uri,
                },
                timeout=30,
            )
            r.raise_for_status()
            data = r.json()
            refresh = data.get("refresh_token")
            if refresh:
                self.refresh_token = refresh.strip()
                with open(".refresh_token", "w") as f:
                    f.write(self.refresh_token)
                return self.refresh_token
        except Exception as e:
            pass
        return None

    def get_access_token(self):
        if self._access_token and self._token_expires_at and datetime.utcnow() < self._token_expires_at:
            return self._access_token
        if not self.refresh_token:
            return None
        r = requests.post(
            self.TOKEN_URL,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "grant_type": "refresh_token",
                "refresh_token": self.refresh_token,
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
            timeout=30,
        )
        if r.status_code != 200:
            try:
                pass
            except Exception:
                pass
            return None
        data = r.json()
        self._access_token = data["access_token"]
        self._token_expires_at = datetime.utcnow() + timedelta(seconds=int(data.get("expires_in", 3600)) - 120)
        return self._access_token

    def sign_request(self, method: str, url: str, headers: Dict[str, str], body: str = "") -> Dict[str, str]:
        hdrs = {k: v for k, v in headers.items() if v is not None}
        if method.upper() == "GET":
            hdrs.pop("content-type", None)
        aws_req = AWSRequest(method=method.upper(), url=url, data=body.encode() if body else None, headers=hdrs)
        creds = self.session.get_credentials().get_frozen_credentials()
        SigV4Auth(creds, "execute-api", self.region).add_auth(aws_req)
        return dict(aws_req.headers)

    def make_api_call(
        self,
        endpoint: str,
        method: str = "GET",
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        max_retries: int = 3,
    ) -> Dict[str, Any]:
        token = self.get_access_token()
        if not token:
            return {"error": "No access token"}

        base = f"{self.api_base_url}{endpoint}"
        qs = urllib.parse.urlencode(params or {}, doseq=True, safe=":,")
        url = f"{base}?{qs}" if qs else base

        headers = {
            "host": urllib.parse.urlparse(url).netloc,
            "x-amz-access-token": token,
            "user-agent": f"YourApp/1.0 (Python; region={self.region})",
        }
        body = json.dumps(data) if data else ""
        if method.upper() != "GET":
            headers["content-type"] = "application/json"

        def _format_error_response(resp: requests.Response) -> Dict[str, Any]:
            try:
                j = resp.json()
            except Exception:
                j = None
            return {
                "error": "UpstreamError",
                "status_code": resp.status_code,
                "amzn_error_type": resp.headers.get("x-amzn-ErrorType"),
                "amzn_request_id": resp.headers.get("x-amzn-RequestId") or resp.headers.get("x-amz-request-id"),
                "response_json": j,
                "response_text": (None if j is not None else resp.text),
                "method": method.upper(),
                "url": url,
                "endpoint": endpoint,
                "params": params,
                "data": data,
            }

        for attempt in range(1, max_retries + 1):
            try:
                signed = self.sign_request(method, url, headers, body)
                if method.upper() == "GET":
                    resp = requests.get(url, headers=signed, timeout=30)
                elif method.upper() == "DELETE":
                    resp = requests.delete(url, headers=signed, timeout=30)
                else:
                    resp = requests.post(url, headers=signed, data=body, timeout=30)

                if resp.status_code in (429, 503) and attempt < max_retries:
                    time.sleep(2 ** attempt)
                    continue

                if resp.status_code in (401, 403) and attempt == 1:
                    self._access_token = None
                    headers["x-amz-access-token"] = self.get_access_token() or ""
                    continue

                if 200 <= resp.status_code < 300:
                    try:
                        return resp.json()
                    except Exception:
                        return {"status_code": resp.status_code, "ok": True}

                err = _format_error_response(resp)
                return err

            except requests.RequestException as e:
                if attempt == max_retries:
                    return {"error": "RequestException", "message": str(e), "method": method.upper(), "url": url}
                time.sleep(2 ** attempt)

        return {"error": "Unknown"}
     
    


amazon_client = AmazonSPAPIClient()




COLUMN_MAPPING = {
    'date/time': 'date_time',
    'transaction release date': 'transaction_release_date',
    'transaction-release-date': 'transaction_release_date',
    'transaction_release_date': 'transaction_release_date',
    'settlement id': 'settlement_id',
    'type': 'type',
    'order id': 'order_id',
    'sku': 'sku',
    'description': 'description',
    'quantity': 'quantity',
    'marketplace': 'marketplace',
    'fulfilment': 'fulfilment',
    'fulfillment': 'fulfillment',
    'order city': 'order_city',
    'order state': 'order_state',
    'order postal': 'order_postal',
    'tax collection model': 'tax_collection_model',
    'product sales': 'product_sales',
    'product sales tax': 'product_sales_tax',
    'postage credits': 'postage_credits',
    'shipping credits tax': 'shipping_credits_tax',
    'gift wrap credits': 'gift_wrap_credits',
    'giftwrap credits tax': 'giftwrap_credits_tax',
    'promotional rebates': 'promotional_rebates',
    'promotional rebates tax': 'promotional_rebates_tax',
    'sales tax collected': 'sales_tax_collected',
    'marketplace withheld tax': 'marketplace_withheld_tax',
    'marketplace facilitator tax': 'marketplace_facilitator_tax',
    'selling fees': 'selling_fees',
    'fba fees': 'fba_fees',
    'other transaction fees': 'other_transaction_fees',
    'other': 'other',
    'total': 'total',
    'account type': 'account_type',
    'Regulatory Fee': 'regulatory_fee',
    'Tax On Regulatory Fee': 'tax_on_regulatory_fee',
    'Bucket': 'bucket',
    'shipping credits': 'shipping_credits',
    'regulatory fee': 'regulatory_fee',
    'tax on regulatory fee': 'tax_on_regulatory_fee',

}

MONTHS_REVERSE_MAP = {
    1: "january", 2: "february", 3: "march", 4: "april", 5: "may", 6: "june",
    7: "july", 8: "august", 9: "september", 10: "october", 11: "november", 12: "december"
}


MONTHS_MAP = {
    'january': 1, 'february': 2, 'march': 3, 'april': 4,
    'may': 5, 'june': 6, 'july': 7, 'august': 8,
    'september': 9, 'october': 10, 'november': 11, 'december': 12
}


MONTH_NAME = {i: calendar.month_name[i].lower() for i in range(1, 13)}

# =========================================================
# OUTPUT COLUMNS (MATCH YOUR MTD FILE)
# =========================================================
MTD_COLUMNS = [
    "date_time", "transaction_release_date", "settlement_id", "type", "order_id", "sku", "description", "quantity",
    "marketplace", "fulfilment", "order_city", "order_state", "order_postal",
    "tax_collection_model",
    "product_sales", "product_sales_tax", "postage_credits", "shipping_credits",
    "shipping_credits_tax", "gift_wrap_credits", "giftwrap_credits_tax",
    "promotional_rebates", "promotional_rebates_tax",
    "sales_tax_collected", "marketplace_withheld_tax", "marketplace_facilitator_tax",
    "selling_fees", "fba_fees", "other_transaction_fees", "other", "total",
    "account_type", "regulatory_fee", "tax_on_regulatory_fee", "bucket",
]

_DUPLICATE_PRONE_ACCOUNT_FEE_KEYWORDS = (
    "fbainboundconvenience",
    "awdprocessingfee",
    "agsglobalinboundtransportation",
    "awdtransportationfee",
    "fbastoragebilling",
    "fbalongtermstoragebilling",
    "starstoragebilling",
    "fbastoragefeeadjustment",
    "storagereservationbilling",
    "eprfeechargeback",
)

def dedupe_rows_by_order_id(
    rows: list[dict],
) -> list[dict]:
    if not rows:
        return rows

    status_priority = {
        "DEFERRED_RELEASED": 3,
        "RELEASED": 2,
        "DEFERRED": 1,
    }

    def normalize_text(value: Any) -> str:
        return str(value or "").strip().casefold()

    def normalize_number(value: Any) -> float:
        try:
            if value is None or value == "":
                return 0.0

            if isinstance(value, str):
                value = value.replace(",", "").strip()

            return round(float(value), 6)

        except (TypeError, ValueError):
            return 0.0

    def get_status(row: dict) -> str:
        return str(
            row.get("transaction_status")
            or row.get("status")
            or row.get("bucket")
            or ""
        ).strip().upper()

    def get_posted_date(row: dict) -> pd.Timestamp:
        """
        Used only as a final tie-breaker when two rows have the same status.
        """
        try:
            parsed = pd.to_datetime(
                row.get("date_time"),
                utc=True,
                errors="coerce",
            )

            if pd.isna(parsed):
                return pd.Timestamp.min.tz_localize("UTC")

            return parsed

        except Exception:
            return pd.Timestamp.min.tz_localize("UTC")

    account_fee_by_key: dict[tuple, dict] = {}
    financial_rows_by_key: dict[tuple, list[dict]] = {}
    untouched_rows: list[dict] = []

    for row in rows:
        row_type = normalize_text(
            row.get("type")
            or row.get("transaction_type")
        )
        description = normalize_text(row.get("description"))

        # Dedupe Order, Shipment and Refund financial rows.
        # Amazon can return the same Refund in RELEASED and
        # DEFERRED_RELEASED buckets; keeping both inflates return quantity.
        # Account-level service fees are handled by their own exact-row guard
        # because Amazon may return duplicate fee events in the same payload.
        if row_type not in {"order", "shipment", "refund"}:
            if (
                row_type.replace(" ", "") == "servicefee"
                and any(keyword in description for keyword in _DUPLICATE_PRONE_ACCOUNT_FEE_KEYWORDS)
            ):
                key = (
                    "account_service_fee",
                    normalize_text(row.get("date_time")),
                    normalize_text(row.get("settlement_id")),
                    row_type,
                    normalize_text(row.get("order_id")),
                    normalize_text(row.get("sku")),
                    description,
                    normalize_number(row.get("quantity")),
                    normalize_number(row.get("total")),
                )
                if key not in account_fee_by_key:
                    account_fee_by_key[key] = row
                continue

            untouched_rows.append(row)
            continue

        order_id = str(
            row.get("order_id") or ""
        ).strip()

        # Order/Shipment/Refund rows without an order ID must remain.
        if not order_id:
            untouched_rows.append(row)
            continue

        # This key identifies repeated status versions of the same financial
        # event while split item indexes keep multi-SKU item rows separate.
        dedupe_detail_key = (
            order_id,
            str(row.get("sku") or "").strip().upper(),
            row_type,
            normalize_text(row.get("description")),
            normalize_number(row.get("quantity")),

            normalize_number(row.get("product_sales")),
            normalize_number(row.get("product_sales_tax")),

            normalize_number(
                row.get("postage_credits")
                or row.get("shipping_credits")
            ),
            normalize_number(row.get("shipping_credits_tax")),

            normalize_number(row.get("gift_wrap_credits")),
            normalize_number(row.get("giftwrap_credits_tax")),

            normalize_number(row.get("promotional_rebates")),
            normalize_number(row.get("promotional_rebates_tax")),

            normalize_number(row.get("marketplace_withheld_tax")),
            normalize_number(row.get("marketplace_facilitator_tax")),

            normalize_number(row.get("selling_fees")),
            normalize_number(row.get("fba_fees")),
            normalize_number(row.get("other_transaction_fees")),
            normalize_number(row.get("other")),
            normalize_number(row.get("total")),
        )
        if row_type in {"order", "shipment"}:
            dedupe_detail_key = dedupe_detail_key + (
                normalize_number(row.get("__item_index")),
            )

        financial_rows_by_key.setdefault(dedupe_detail_key, []).append(row)

    deduped_financial_rows: list[dict] = []
    for grouped_rows in financial_rows_by_key.values():
        if len(grouped_rows) == 1:
            deduped_financial_rows.extend(grouped_rows)
            continue

        best_priority = max(
            status_priority.get(get_status(grouped_row), 0)
            for grouped_row in grouped_rows
        )
        deduped_financial_rows.extend(
            grouped_row
            for grouped_row in grouped_rows
            if status_priority.get(get_status(grouped_row), 0) == best_priority
        )

    return deduped_financial_rows + list(account_fee_by_key.values()) + untouched_rows


def get_next_month_year(month, year):
    year = int(year)
    month_num = MONTHS_MAP[month]
    if month_num == 12:
        month_num = 1
        month_next = MONTHS_REVERSE_MAP[month_num]
       

        return month_next, year + 1
    month_next = month_num + 1
    month_next1 = MONTHS_REVERSE_MAP[month_next]
    

    return month_next1, year

def table_exists(engine, table_name, schema='public'):
    inspector = inspect(engine)
    return inspector.has_table(table_name, schema=schema)


# ------------------------------------------------- Helpers -------------------------------------------------
def _apply_region_and_marketplace_from_request(client=amazon_client):
    mkt = request.args.get("marketplace_id")
    if mkt:
        client.set_marketplace(mkt)
    region = request.args.get("region")
    if region:
        client.set_region(region)


def _parse_settlement_tsv(tsv_bytes: bytes) -> list[dict]:
    text = tsv_bytes.decode("utf-8", errors="replace")
    lines = text.splitlines()
    if not lines:
        return []
    headers = [h.strip() for h in lines[0].split("\t")]
    out = []
    for ln in lines[1:]:
        if not ln.strip():
            continue
        cols = ln.split("\t")
        row = {headers[i]: cols[i] if i < len(cols) else "" for i in range(len(headers))}
        mapped = {
            "date/time": row.get("transaction-date") or row.get("posted-date") or row.get("settlement-start-date"),
            "transaction release date": (
                row.get("transaction-release-date")
                or row.get("release-date")
                or row.get("released-date")
            ),
            "settlement id": row.get("settlement-id"),
            "type": row.get("transaction-type") or row.get("type"),
            "order id": row.get("order-id"),
            "sku": row.get("sku"),
            "description": row.get("product-name"),
            "quantity": row.get("quantity-purchased") or row.get("quantity"),
            "marketplace": row.get("marketplace-name") or row.get("marketplace"),
            "fulfilment": row.get("fulfillment-id") or row.get("fulfillment"),
            "order city": row.get("ship-city"),
            "order state": row.get("ship-state"),
            "order postal": row.get("ship-postal-code"),
            "tax collection model": row.get("tax-collection-model"),
            "product sales": row.get("total-amount") or row.get("product-sales"),
            "product sales tax": row.get("product-sales-tax"),
            "postage credits": row.get("shipping-credits"),
            "shipping credits tax": row.get("shipping-credits-tax"),
            "gift wrap credits": row.get("gift-wrap-credits"),
            "giftwrap credits tax": row.get("gift-wrap-credits-tax"),
            "promotional rebates": row.get("promotional-rebates"),
            "promotional rebates tax": row.get("promotional-rebates-tax"),
            "marketplace withheld tax": row.get("marketplace-withheld-tax"),
            "marketplace facilitator tax":row.get("marketplace-withheld-tax"),
            "selling fees": row.get("selling-fees"),
            "fba fees": row.get("fba-fees"),
            "other transaction fees": row.get("other-transaction-fees"),
            "other": row.get("other"),
            "total": row.get("total") or row.get("total-amount"),
        }
        out.append(mapped)
    return out

def _to_decimal(v):
    try:
        if v is None or v == "":
            return None
        return Decimal(str(v))
    except InvalidOperation:
        return None

def _parse_dt_any(v):
    if not v:
        return None
    s = str(v).strip().replace("\u00A0", " ")

    # 1) ISO with trailing Z, with/without fractional
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S.%fZ"):
        try:
            return datetime.strptime(s, fmt)
        except Exception:
            pass

    # 2) Plain space instead of 'T'
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            return datetime.strptime(s, fmt)
        except Exception:
            pass

    # 3) RFC3339 with offset (+HH:MM), with/without fractional seconds
    try:
        # Normalize ending ...+HH:MM or -HH:MM -> ...+HHMM for strptime
        if len(s) >= 6 and s[-3] == ":" and s[-6] in "+-":
            s2 = s[:-3] + s[-2:]
            # try with fractional
            try:
                dt = datetime.strptime(s2, "%Y-%m-%dT%H:%M:%S.%f%z")
            except Exception:
                dt = datetime.strptime(s2, "%Y-%m-%dT%H:%M:%S%z")
            # strip tz -> naive UTC
            return dt.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    except Exception:
        pass

    # 4) Settlement formats like "DD.MM.YYYY" or "DD.MM.YYYY HH:MM:SS UTC"
    for fmt in ("%d.%m.%Y", "%d.%m.%Y %H:%M:%S UTC"):
        try:
            return datetime.strptime(s, fmt)
        except Exception:
            pass

    # 5) Fallback: just a date
    for fmt in ("%Y-%m-%d",):
        try:
            return datetime.strptime(s, fmt)
        except Exception:
            pass

    return None


def _extract_addr_field(addr: dict | None, *keys: str) -> Optional[str]:
    if not addr:
        return None
    for k in keys:
        v = addr.get(k)
        if v:
            return str(v)
    return None



def run_upload_pipeline_from_df(
    df_raw: pd.DataFrame,
    *,
    user_id: int,
    country: str,
    month_num: str,
    year: str,
    db_url: str | None = None,
    db_url_aux: str | None = None,
    profile_id: str | None = None,
) -> dict:
    

    # ---------------------------
    # ENV DB URL FALLBACKS
    # ---------------------------
    if not db_url:
        db_url = os.getenv("DATABASE_URL")
    if not db_url_aux:
        db_url_aux = os.getenv("DATABASE_ADMIN_URL") or db_url

    if not db_url:
        return {"success": False, "message": "DATABASE_URL not configured"}

    db_url_amazon = os.getenv("DATABASE_AMAZON_URL")  # amazon_db
    if not db_url_amazon:
        return {"success": False, "message": "DATABASE_AMAZON_URL not configured"}

    amazon_engine = create_engine(db_url_amazon, pool_pre_ping=True)


    # ---------------------------
    # NORMALIZE INPUTS
    # ---------------------------
    country = (country or "").strip().lower()
    year = str(year).strip()          # ✅ avoid varchar=int issue
    month_num = str(month_num).strip()

    # month name
    month = MONTH_NAME[int(month_num)]  # e.g. "october"

    engine = create_engine(db_url)
    engine1 = create_engine(db_url_aux)
    meta = MetaData()

    table_name = f"user_{user_id}_{country}_{month}{year}_data".lower()
    country_table_name = f"sku_{user_id}_data_table"
    consolidated_table_name = f"user_{user_id}_{country}_merge_data_of_all_months".lower()
    global_table_name = f"user_{user_id}_total_country_global_data".lower()
    countris_table_name = f"user_{user_id}_{country}_table"

    # ---------------------------
    # DROP MONTHLY TABLE
    # ---------------------------
    with engine.connect() as connection:
        connection.execute(text(f"DROP TABLE IF EXISTS {table_name}"))
        connection.commit()

    # ---------------------------
    # DEFINE TABLES
    # ---------------------------
    user_monthly_data = Table(
        table_name, meta,
        Column("id", Integer, primary_key=True),
        Column("date_time", String),
        Column("transaction_release_date", String),
        Column("settlement_id", String),
        Column("type", String),
        Column("order_id", String),
        Column("sku", String),
        Column("description", String),
        Column("quantity", Float),
        Column("price_in_gbp", Float),
        Column("cost_of_unit_sold", Float),
        Column("marketplace", String),
        Column("account_type", String),
        Column("fulfilment", String),
        Column("fulfillment", String),
        Column("order_city", String),
        Column("order_state", String),
        Column("order_postal", String),
        Column("tax_collection_model", String),
        Column("regulatory_fee", Float),
        Column("tax_on_regulatory_fee", Float),
        Column("bucket", String),
        Column("product_sales", Float),
        Column("product_sales_tax", Float),
        Column("postage_credits", Float),
        Column("shipping_credits", Float),
        Column("shipping_credits_tax", Float),
        Column("gift_wrap_credits", Float),
        Column("giftwrap_credits_tax", Float),
        Column("promotional_rebates", Float),
        Column("promotional_rebates_tax", Float),
        Column("sales_tax_collected", Float),
        Column("marketplace_withheld_tax", Float),
        Column("marketplace_facilitator_tax", Float),
        Column("selling_fees", Float),
        Column("percentage1", Float),
        Column("fba_fees", Float),
        Column("percentage2", Float),
        Column("other_transaction_fees", Float),
        Column("other", Float),
        Column("total", Float),
        Column("product_name", String),
        Column("currency", String),
        Column("advertising_cost", Float),
        Column("net_reimbursement", Float),
        Column("platform_fees", Float),
        Column("product_group", String),
    )

    user_consolidated_data = Table(
        consolidated_table_name, meta,
        Column("id", Integer, primary_key=True),
        Column("date_time", String),
        Column("transaction_release_date", String),
        Column("settlement_id", String),
        Column("type", String),
        Column("order_id", String),
        Column("sku", String),
        Column("description", String),
        Column("quantity", Float),
        Column("price_in_gbp", Float),
        Column("cost_of_unit_sold", Float),
        Column("marketplace", String),
        Column("account_type", String),
        Column("fulfilment", String),
        Column("fulfillment", String),
        Column("order_city", String),
        Column("order_state", String),
        Column("order_postal", String),
        Column("tax_collection_model", String),
        Column("regulatory_fee", Float),
        Column("tax_on_regulatory_fee", Float),
        Column("bucket", String),
        Column("product_sales", Float),
        Column("product_sales_tax", Float),
        Column("postage_credits", Float),
        Column("shipping_credits", Float),
        Column("shipping_credits_tax", Float),
        Column("gift_wrap_credits", Float),
        Column("giftwrap_credits_tax", Float),
        Column("promotional_rebates", Float),
        Column("promotional_rebates_tax", Float),
        Column("sales_tax_collected", Float),
        Column("marketplace_withheld_tax", Float),
        Column("marketplace_facilitator_tax", Float),
        Column("selling_fees", Float),
        Column("percentage1", Float),
        Column("fba_fees", Float),
        Column("percentage2", Float),
        Column("other_transaction_fees", Float),
        Column("other", Float),
        Column("total", Float),
        Column("month", String),
        Column("year", String),
        Column("product_name", String),
        Column("currency", String),
        Column("advertising_cost", Float),
        Column("net_reimbursement", Float),
        Column("platform_fees", Float),
        Column("product_group", String),
        Column('errorstatus', String),
        # apply_modifications_fatch added/used columns
        Column("referral_fee", Float),
        Column("total_value", Float),
        Column("answer", Float),
        Column("difference", Float),
        Column("fbaanswer", Float),
        Column("fbaerrorstatus", String),
        


    )

    user_global_table = Table(
        global_table_name, meta,
        Column("id", Integer, primary_key=True),
        Column("date_time", String),
        Column("transaction_release_date", String),
        Column("settlement_id", String),
        Column("type", String),
        Column("order_id", String),
        Column("sku", String),
        Column("description", String),
        Column("quantity", Float),
        Column("price_in_gbp", Float),
        Column("cost_of_unit_sold", Float),
        Column("marketplace", String),
        Column("fulfilment", String),
        Column("fulfillment", String),
        Column("order_city", String),
        Column("order_state", String),
        Column("order_postal", String),
        Column("tax_collection_model", String),
        Column("product_sales", Float),
        Column("product_sales_tax", Float),
        Column("postage_credits", Float),
        Column("shipping_credits", Float),
        Column("shipping_credits_tax", Float),
        Column("gift_wrap_credits", Float),
        Column("giftwrap_credits_tax", Float),
        Column("promotional_rebates", Float),
        Column("promotional_rebates_tax", Float),
        Column("sales_tax_collected", Float),
        Column("marketplace_withheld_tax", Float),
        Column("marketplace_facilitator_tax", Float),
        Column("selling_fees", Float),
        Column("percentage1", Float),
        Column("fba_fees", Float),
        Column("percentage2", Float),
        Column("other_transaction_fees", Float),
        Column("other", Float),
        Column("total", Float),
        Column("month", String),
        Column("year", String),
        Column("product_name", String),
        Column("country", String),
        extend_existing=True
    )

    meta.create_all(engine)

    # Existing consolidated/global tables may have been created before
    # transaction_release_date was added to the SQLAlchemy definitions.
    # create_all() does not alter existing tables, so migrate them explicitly
    # before DELETE/INSERT operations. The monthly table is recreated above,
    # but including it here keeps the migration safe and idempotent.
    with engine.begin() as connection:
        for existing_table_name in (
            table_name,
            consolidated_table_name,
            global_table_name,
        ):
            connection.execute(text(
                f'ALTER TABLE "{existing_table_name}" '
                'ADD COLUMN IF NOT EXISTS "transaction_release_date" TEXT'
            ))
            # Older tables created this field as DOUBLE PRECISION, which
            # forces missing dates to 0 and rejects real timestamp strings.
            # Convert it in place; legacy zero values become empty text and
            # will be replaced by the next Amazon sync.
            connection.execute(text(
                f'ALTER TABLE "{existing_table_name}" '
                'ALTER COLUMN "transaction_release_date" TYPE TEXT '
                'USING CASE '
                'WHEN "transaction_release_date" IS NULL THEN NULL '
                'WHEN BTRIM("transaction_release_date"::TEXT) IN '
                "('0', '0.0', '') THEN NULL "
                'ELSE "transaction_release_date"::TEXT END'
            ))

    # ---------------------------
    # ✅ FIXED DELETES (Table object -> table name)
    # ---------------------------
    with engine.connect() as connection:
        connection.execute(
            text(f"DELETE FROM {consolidated_table_name} WHERE month = :month AND year = :year"),
            {"month": month, "year": year}
        )
        connection.commit()

    with engine.connect() as connection:
        connection.execute(
            text(f"DELETE FROM {global_table_name} WHERE month = :month AND year = :year AND country = :country"),
            {"month": month, "year": year, "country": country}
        )
        connection.commit()

    # ---------------------------
    # CLEAN/REMAP
    # ---------------------------
    df = df_raw.copy()

    df.columns = [
        str(c).strip().lower().replace("-", " ").replace("_", " ")
        for c in df.columns
    ]

    df.rename(columns=COLUMN_MAPPING, inplace=True)

    # Transaction release date is a text timestamp. Never coerce a missing
    # value to numeric 0; preserve empty text until Amazon supplies it.
    if "transaction_release_date" not in df.columns:
        df["transaction_release_date"] = ""
    else:
        df["transaction_release_date"] = (
            df["transaction_release_date"]
            .where(df["transaction_release_date"].notna(), "")
            .astype(str)
            .replace({"0": "", "0.0": "", "nan": "", "None": ""})
        )

    # Convert any remaining spaced names to snake_case for DB columns
    df.columns = [
        str(c).strip().lower().replace(" ", "_").replace("/", "_")
        for c in df.columns
    ]

    df.drop(
        columns=[
            col
            for col in ("__item_index", "item_index")
            if col in df.columns
        ],
        inplace=True,
    )

    if "product_sales_tax" not in df.columns:
        df["product_sales_tax"] = 0.0

    df["product_sales_tax"] = pd.to_numeric(
        df["product_sales_tax"],
        errors="coerce"
    ).fillna(0.0)

    if "marketplace_withheld_tax" not in df.columns:
        df["marketplace_withheld_tax"] = 0
    if "marketplace_facilitator_tax" not in df.columns:
        df["marketplace_facilitator_tax"] = 0

    df["marketplace_withheld_tax"] = pd.to_numeric(df["marketplace_withheld_tax"], errors="coerce").fillna(0)
    df["marketplace_facilitator_tax"] = pd.to_numeric(df["marketplace_facilitator_tax"], errors="coerce")

    mask_fac_missing = df["marketplace_facilitator_tax"].isna() | (df["marketplace_facilitator_tax"] == 0)
    df.loc[mask_fac_missing, "marketplace_facilitator_tax"] = df["marketplace_withheld_tax"]

    def clean_numeric_value(val):
        if isinstance(val, str):
            if "," in val:
                val = val.replace(",", "")
            try:
                return float(val)
            except ValueError:
                return None
        return val

    numeric_columns = [
        "quantity", "price_in_gbp", "cost_of_unit_sold", "product_sales", "product_sales_tax",
        "postage_credits", "shipping_credits_tax", "gift_wrap_credits", "giftwrap_credits_tax",
        "promotional_rebates", "promotional_rebates_tax", "sales_tax_collected",
        "marketplace_withheld_tax", "marketplace_facilitator_tax", "selling_fees",
        "percentage1", "fba_fees", "percentage2", "other_transaction_fees", "other", "total",
        "advertising_cost", "net_reimbursement", "platform_fees",
    ]
    numeric_columns = [c for c in numeric_columns if c in df.columns]

    for c in numeric_columns:
        df[c] = df[c].apply(clean_numeric_value)
        df[c] = pd.to_numeric(df[c], errors="coerce")

    for col in COLUMN_MAPPING.values():
        if col not in df.columns:
            df[col] = 0.0 if col in numeric_columns else None

    # ---------------------------
    # ✅ FIXED SKU COLUMN LOGIC (use lowercase only)
    # ---------------------------
    if country == "uk":
        sku_column = "sku_uk"
    elif country == "us":
        sku_column = "sku_us"
    else:
        raise ValueError("Unsupported country")

    # Join SKU data
    # with engine.connect() as conn:
    #     country_df = pd.read_sql(
    #         f"SELECT {sku_column} AS sku, price, currency, product_name FROM {country_table_name}",
    #         conn
    #     )

    # df = df.merge(country_df, on="sku", how="left")

    MONTH_NUM = {
        "january": 1, "february": 2, "march": 3, "april": 4,
        "may": 5, "june": 6, "july": 7, "august": 8,
        "september": 9, "october": 10, "november": 11, "december": 12
    }

    target_month_num = MONTH_NUM.get(month.lower())
    if not target_month_num:
        raise ValueError(f"Invalid month: {month}. Expected january..december")

    target_year = int(year)  # form year string -> int

    country_df = fetch_sku_prices_as_of(
        engine,
        country_table_name,
        sku_column,
        target_year,
        target_month_num,
    )

    df = df.merge(country_df, on="sku", how="left")




    # with engine.connect() as conn:
    #     countries_df = pd.read_sql(f"SELECT sku, product_group FROM {countris_table_name}", conn)

    # df = df.merge(countries_df, on="sku", how="left")

    from sqlalchemy import bindparam

    # sku list jo pipeline me aa rahi hai
    sku_list = df["sku"].dropna().astype(str).str.strip().unique().tolist()

    inv_pg_sql = text("""
        SELECT sku, product_group
        FROM (
            SELECT
                sku,
                "product-group" AS product_group,
                ROW_NUMBER() OVER (
                    PARTITION BY sku
                    ORDER BY "snapshot-date" DESC NULLS LAST, id DESC
                ) AS rn
            FROM inventory_aged
            WHERE user_id = :user_id
            AND sku IN :skus
        ) t
        WHERE t.rn = 1
    """).bindparams(bindparam("skus", expanding=True))

    with amazon_engine.connect() as conn:
        inv_pg_df = pd.read_sql(inv_pg_sql, conn, params={"user_id": user_id, "skus": sku_list})

    # merge (amazon inventory_aged product_group)

    df = df.merge(inv_pg_df, on="sku", how="left")

    def normalize_product_group(v):
        if v is None:
            return None
        s = str(v).strip()
        if not s:
            return None

        s_low = s.lower()

        # examples:
        # "gl_beauty" -> "beauty"
        # "GL_BEAUTY_something" -> "beauty"
        if "gl_" in s_low:
            part = s_low.split("gl_", 1)[1]
            # split by underscore / space, take first word
            part = re.split(r"[_\s]+", part)[0]
            return part

        # if already like "beauty" -> keep first token (optional)
        return re.split(r"[_\s]+", s_low)[0]

    df["product_group"] = df["product_group"].apply(normalize_product_group)



    if "currency" not in df.columns and "currency_x" in df.columns:
        df["currency"] = df.pop("currency_x")

    # ---------------------------
    # ✅ SAFE CURRENCY VALUE (avoid iloc[0] crash)
    # ---------------------------
    currency_value = "usd"
    try:
        if "currency" in country_df.columns and not country_df["currency"].dropna().empty:
            currency_value = str(country_df["currency"].dropna().iloc[0]).lower()
    except Exception:
        currency_value = "usd"

    # conversion lookup
    with engine1.connect() as conn:
        currency_query = text("""
            SELECT conversion_rate
            FROM currency_conversion 
            WHERE lower(user_currency) = :currency 
            AND lower(selected_currency) = :selected_currency
            AND lower(country) = :country 
            AND lower(month) = :month 
            AND year = :year
            ORDER BY id DESC
            LIMIT 1
        """)

        selected_currency = "gbp" if country.lower() == "uk" else "usd"
        conversion_country = "uk" if country.lower() == "uk" else "us"

        result = conn.execute(currency_query, {
            "currency": currency_value,
            "selected_currency": selected_currency,
            "country": conversion_country,
            "month": month.lower(),
            "year": year
        }).fetchone()

    conversion_rate = result[0] if result else None

    # ✅ SAFE: price may not exist
    if conversion_rate and "price" in df.columns:
        df["price_in_gbp"] = pd.to_numeric(df["price"], errors="coerce") * float(conversion_rate)
    else:
        if "price_in_gbp" not in df.columns:
            df["price_in_gbp"] = None

    df["quantity"] = pd.to_numeric(df.get("quantity"), errors="coerce")

    df["cost_of_unit_sold"] = df.apply(
        lambda row: (
            row["price_in_gbp"] * abs(float(row["quantity"]))
            if (
                str(row.get("type", "")).strip().lower() == "shipment"
                and pd.notnull(row.get("price_in_gbp"))
                and pd.notnull(row.get("quantity"))
            )
            else 0.0
        ),
        axis=1,
    )

    if "price" in df.columns:
        df.drop(columns=["price"], inplace=True)

    # Remove commas in object columns (SAFE: does NOT convert None/NaN to "None"/"nan")
    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].apply(
                lambda x: x.replace(",", "") if isinstance(x, str) else x
            )

    # Keep numeric coercion logic
    df = df.apply(
        lambda x: pd.to_numeric(x, errors="ignore") if x.dtype == "object" else x
    )

    # Preserve signed Amazon fees: refund credits must stay positive in storage.
    if "selling_fees" in df.columns:
        df["selling_fees"] = pd.to_numeric(
            df["selling_fees"],
            errors="coerce"
        ).fillna(0)

    # consolidated
    # df_cons = df.copy()
    # df_cons["month"] = month
    # df_cons["year"] = year

    # valid_cols = [c.name for c in user_consolidated_data.columns if c.name != "id"]
    # df_cons = df_cons.reindex(columns=valid_cols)

    # df_cons.to_sql(consolidated_table_name, con=engine, if_exists="append", index=False)

    df.to_sql(table_name, con=engine, if_exists="append", index=False)

    df["month"] = month
    df["year"] = year

    df = df.apply(
        lambda x: pd.to_numeric(x, errors="ignore") if x.dtype == "object" else x
    )

    # Numeric conversion must not turn refund credits into charges.
    if "selling_fees" in df.columns:
        df["selling_fees"] = pd.to_numeric(
            df["selling_fees"],
            errors="coerce"
        ).fillna(0)
    # ---------------------------
    # SAFE CURRENCY HANDLING (your block kept)
    # ---------------------------
    if country.lower() == "uk":
        currency1 = "gbp"
    elif country.lower() == "us":
        currency1 = "usd"
    elif country.lower() == "canada":
        currency1 = "cad"
    else:
        currency1 = "usd"

    with engine1.connect() as conn:
        currency_query = text("""
            SELECT conversion_rate
            FROM currency_conversion 
            WHERE lower(user_currency) = :currency1
            AND lower(selected_currency) = 'usd'
            AND lower(country) = 'us'
            AND lower(month) = :month 
            AND year = :year
            LIMIT 1
        """)
        result = conn.execute(currency_query, {
            "currency1": currency1,
            "month": month.lower(),
            "year": year
        }).fetchone()

    currency_rate = float(result[0]) if result and result[0] not in [None, 0, ""] else None

    df_usd = df.copy()

    if currency_rate:
        monetary_columns = [
            "product_sales", "product_sales_tax", "postage_credits",
            "shipping_credits_tax", "gift_wrap_credits", "giftwrap_credits_tax",
            "promotional_rebates", "promotional_rebates_tax", "sales_tax_collected",
            "marketplace_facilitator_tax", "selling_fees", "fba_fees",
            "other_transaction_fees", "other", "total", "price_in_gbp",
            "cost_of_unit_sold"
        ]
        for col in monetary_columns:
            if col in df_usd.columns:
                df_usd[col] = pd.to_numeric(df_usd[col], errors="coerce") * currency_rate

    for col in df_usd.columns:
        if df_usd[col].dtype == "object" and col not in [
            "date_time","transaction_release_date","settlement_id","type","order_id","sku","description",
            "marketplace","fulfilment","order_city","order_state","order_postal",
            "tax_collection_model","month","year","country","product_name"
        ]:
            df_usd[col] = pd.to_numeric(df_usd[col], errors="coerce")

    df_usd = df_usd.fillna({c: 0.0 for c in df_usd.select_dtypes(include=["float64"]).columns})
    df_usd = df_usd.fillna({c: 0 for c in df_usd.select_dtypes(include=["int64"]).columns})
    df_usd = df_usd.fillna("")

    with engine.begin() as conn:
        conn.execute(user_global_table.insert(), df_usd.to_dict(orient="records"))

    # ---------------------------
    # CONSOLIDATED BASE DF (before modifications)
    # ---------------------------
    df_cons = df.copy()
    df_cons["month"] = month
    df_cons["year"] = year


    # apply modifications
    df_modified = apply_modifications_fatch(df_cons, country)

    # Force Shipment-only COGS after apply_modifications_fatch()
    if "price_in_gbp" in df_modified.columns:
        df_modified["cost_of_unit_sold"] = df_modified.apply(
            lambda row: (
                row["price_in_gbp"] * abs(float(row["quantity"]))
                if (
                    str(row.get("type", "")).strip().lower() == "shipment"
                    and pd.notnull(row.get("price_in_gbp"))
                    and pd.notnull(row.get("quantity"))
                )
                else 0.0
            ),
            axis=1,
        )

    if "selling_fees" in df_modified.columns:
        df_modified["selling_fees"] = pd.to_numeric(
            df_modified["selling_fees"],
            errors="coerce"
        ).fillna(0)

    # preserve product_sales_tax after apply_modifications_fatch
    original_product_sales_tax = pd.to_numeric(
        df_cons.get("product_sales_tax", 0.0),
        errors="coerce"
    ).fillna(0.0)

    if "product_sales_tax" not in df_modified.columns:
        df_modified["product_sales_tax"] = original_product_sales_tax
    else:
        df_modified["product_sales_tax"] = pd.to_numeric(
            df_modified["product_sales_tax"],
            errors="coerce"
        ).fillna(0.0)

        df_modified["product_sales_tax"] = df_modified["product_sales_tax"].where(
            df_modified["product_sales_tax"] != 0,
            original_product_sales_tax
        )

    df_modified["product_sales_tax"] = pd.to_numeric(
        df_modified["product_sales_tax"],
        errors="coerce"
    ).fillna(0.0)

    # ✅ Ensure month/year exist in df_modified
    df_modified["month"] = month
    df_modified["year"] = year

    # ✅ Normalize column names (safety)
    if "ErrorStatus" in df_modified.columns and "errorstatus" not in df_modified.columns:
        df_modified.rename(columns={"ErrorStatus": "errorstatus"}, inplace=True)

    # ✅ Ensure all required new cols exist (if apply_modifications_fatch missed any)
    for col in ["answer", "difference", "errorstatus", "fbaanswer", "fbaerrorstatus", "total_value", "referral_fee"]:
        if col not in df_modified.columns:
            df_modified[col] = "" if col in ["errorstatus", "fbaerrorstatus"] else 0.0

    # ✅ Only insert columns that consolidated table supports
    valid_cols = [c.name for c in user_consolidated_data.columns if c.name != "id"]
    df_merge_insert = df_modified.reindex(columns=valid_cols)

    for col in numeric_columns:
        if col in df_modified.columns:
            df_modified[col] = pd.to_numeric(df_modified[col], errors="coerce")

    df_modified.to_sql(table_name, con=engine, if_exists="replace", index=False, method="multi")

    excel_output = io.BytesIO()
    df_modified.to_excel(excel_output, index=False)
    excel_output.seek(0)

    # ✅ ensure month/year in df_modified too
    df_modified["month"] = month
    df_modified["year"] = year

    # ✅ remove old month/year records from merge table (already doing earlier, ok)
    # ✅ now append modified data to consolidated merge table
    df_modified.to_sql(consolidated_table_name, con=engine, if_exists='append', index=False, method='multi')


    # -------- your analytics remain as-is ----------
    quarter_mapping = {
        "january": "Q1","february":"Q1","march":"Q1","april":"Q2","may":"Q2","june":"Q2",
        "july":"Q3","august":"Q3","september":"Q3","october":"Q4","november":"Q4","december":"Q4"
    }
    quarter = quarter_mapping[month]

    if country == "uk":
        total_cous, total_amazon_fee, cm2_profit, rembursement_fee, platform_fee, total_expense, total_profit, total_fba_fees, advertising_total, taxncredit, reimbursement_vs_sales, cm2_margins, acos, rembursment_vs_cm2_margins, total_sales, unit_sold, total_product_sales = \
            process_skuwise_data(user_id, country, month, year)
        ytd_pie_chart = process_yearly_skuwise_data(user_id, country, year)
        qtd_pie_chart = process_quarterly_skuwise_data(user_id, country, month, year, quarter, db_url)
    else:
        platform_fee, rembursement_fee, total_cous, total_amazon_fee, total_profit, total_expense, total_fba_fees, cm2_profit, cm2_margins, acos, rembursment_vs_cm2_margins, advertising_total, reimbursement_vs_sales, unit_sold, total_sales, otherwplatform, taxncredit, total_product_sales = \
            process_skuwise_us_data(user_id, country, month, year)
        ytd_pie_chart = process_us_yearly_skuwise_data(user_id, country, year)
        qtd_pie_chart = process_us_quarterly_skuwise_data(user_id, country, month, year, quarter, db_url)

    process_global_monthly_skuwise_data(user_id, country, year, month)
    process_global_quarterly_skuwise_data(user_id, country, month, year, quarter, db_url)
    process_global_yearly_skuwise_data(user_id, country, year)

    existing_entry = UploadHistory.query.filter_by(user_id=user_id, country=country, month=month, year=year).first()
    if existing_entry:
        db.session.delete(existing_entry)
        db.session.commit()

    new_upload = UploadHistory(
        user_id=user_id, year=year, month=month, country=country,
        file_name=f"amazon_settlement_{month}{year}.tsv",
        sales_chart_img=None, expense_chart_img=None,
        total_sales=float(total_sales), total_profit=float(total_profit),
        total_product_sales=float(total_product_sales),
        otherwplatform=platform_fee,
        taxncredit=float(taxncredit) if taxncredit is not None else 0.0,
        total_expense=float(total_expense),
        qtd_pie_chart=qtd_pie_chart, ytd_pie_chart=ytd_pie_chart,
        total_cous=float(total_cous), total_amazon_fee=float(total_amazon_fee),
        total_fba_fees=float(total_fba_fees), platform_fee=float(platform_fee),
        rembursement_fee=float(rembursement_fee), cm2_profit=float(cm2_profit),
        cm2_margins=float(cm2_margins), acos=float(acos),
        rembursment_vs_cm2_margins=float(rembursment_vs_cm2_margins),
        advertising_total=float(advertising_total),
        reimbursement_vs_sales=float(reimbursement_vs_sales),
        unit_sold=int(unit_sold)
    )
    db.session.add(new_upload)
    db.session.commit()

    def replace_nan_with_null(v):
        if isinstance(v, dict):
            return {k: replace_nan_with_null(x) for k, x in v.items()}
        if isinstance(v, list):
            return [replace_nan_with_null(x) for x in v]
        try:
            import math
            return None if (isinstance(v, float) and math.isnan(v)) else v
        except Exception:
            return v

    response_data = {
        "success": True,
        "total_sales": total_sales,
        "total_product_sales": total_product_sales,
        "total_profit": total_profit,
        "otherwplatform": platform_fee,
        "taxncredit": taxncredit,
        "total_expense": total_expense,
        "total_fba_fees": total_fba_fees,
        "excel_file": base64.b64encode(excel_output.getvalue()).decode(),
        "platform_fee": platform_fee,
    }
    return replace_nan_with_null(response_data)



# ------------------------------ SKUs (FBA inventory) ------------------------------
def _fetch_fba_skus_all(mp: str) -> list[str]:
    skus: list[str] = []

    params = {
        "granularityType": "Marketplace",
        "granularityId": mp,
        "marketplaceIds": [mp],
        "details": "false",
        "pageSize": 100
    }

    res = amazon_client.make_api_call("/fba/inventory/v1/summaries", "GET", params)
    if not res or "error" in res:
        return []

    payload = res.get("payload") or res
    summaries = (payload.get("inventorySummaries") or [])
    for s in summaries:
        sku = s.get("sellerSku")
        if sku:
            skus.append(sku)

    nxt = payload.get("pagination", {}).get("nextToken")
    while nxt:
        page = amazon_client.make_api_call(
            "/fba/inventory/v1/summaries", "GET",
            {"nextToken": nxt, "marketplaceIds": [mp]}
        )
        p2 = page.get("payload") or page
        for s in (p2.get("inventorySummaries") or []):
            sku = s.get("sellerSku")
            if sku:
                skus.append(sku)
        nxt = p2.get("pagination", {}).get("nextToken")

    return list(dict.fromkeys(skus))


def _upsert_products_to_db(skus_data, marketplace_id, user_id=None) -> int:
    """Build rows and upsert into products table on (sku, marketplace_id)."""
    if not skus_data:
        return 0

    rows = []
    for sku in skus_data:
        if not sku:
            continue
        rows.append({
            "user_id": user_id,
            "sku": sku,
            "marketplace_id": marketplace_id,
            "status": "Active",
            "product_type": "FBA",
            "synced_at": datetime.utcnow(),
        })

    stmt = insert(Product).values(rows)
    # IMPORTANT: reference the *existing* unique constraint
    stmt = stmt.on_conflict_do_update(
        constraint='uq_products_sku_mkt',
        set_={
            "user_id": stmt.excluded.user_id,
            "status": stmt.excluded.status,
            "product_type": stmt.excluded.product_type,
            "synced_at": stmt.excluded.synced_at,
            "updated_at": datetime.utcnow(),
        },
    )

    try:
        db.session.execute(stmt)
        db.session.commit()
        return len(rows)
    except Exception as e:
        db.session.rollback()
        raise


# -------------------------------------------------------
# 1) Get sellerId (Correct way for your account)
# -------------------------------------------------------
def _get_seller_id() -> str | None:
    """
    Correct sellerId fetch:
    GET /sellers/v1/sellers
    Response shape (typical):
      {"payload":[{"sellerId":"A1XXXX", ...}]}
    """
    res = amazon_client.make_api_call("/sellers/v1/sellers", "GET")

    if not res or "error" in res:
        return None

    payload = res.get("payload")
    if isinstance(payload, list) and payload:
        seller_id = payload[0].get("sellerId")
        if seller_id:
            return seller_id

    # fallback: sometimes payload can be dict
    if isinstance(payload, dict):
        seller_id = payload.get("sellerId")
        if seller_id:
            return seller_id

    return None


# -------------------------------------------------------
# 2) Fetch createdDate using getListingsItem
# -------------------------------------------------------
def _fetch_listings_open_dates_by_sku(
    skus: list[str],
    marketplace_id: str
) -> dict[str, dict]:
    """
    Returns:
      { sku: {"asin": "...", "createdDate": "..."} }
    """
    seller_id = _get_seller_id()
    if not seller_id:
        return {}

    out: dict[str, dict] = {}

    for sku in skus:
        if not sku:
            continue

        sku_encoded = urllib.parse.quote(sku, safe="")
        endpoint = f"/listings/2021-08-01/items/{seller_id}/{sku_encoded}"
        params = {
            "marketplaceIds": marketplace_id,
            "includedData": "summaries",
        }

        resp = amazon_client.make_api_call(endpoint, "GET", params=params)

        if not resp or "error" in resp:
            continue

        summaries = resp.get("summaries") or []
        s0 = summaries[0] if summaries else {}

        out[sku] = {
            "asin": s0.get("asin"),
            "createdDate": s0.get("createdDate"),
        }

    return out


# -------------------------------------------------------
# 3) Upsert + store Product.open_date
# -------------------------------------------------------
def _upsert_products_to_db_with_open_date(
    skus: list[str],
    marketplace_id: str,
    user_id: int | None
) -> int:
    if not skus:
        return 0

    listings_map = _fetch_listings_open_dates_by_sku(skus, marketplace_id)

    saved = 0
    for sku in skus:
        listing = listings_map.get(sku, {})
        created_date_str = listing.get("createdDate")

        open_date = None
        if created_date_str:
            try:
                open_date = parser.isoparse(created_date_str)
            except Exception:
                open_date = None

        product = Product.query.filter_by(sku=sku, marketplace_id=marketplace_id).first()
        if not product:
            product = Product(
                sku=sku,
                marketplace_id=marketplace_id,
                user_id=user_id,
                status="Active",
                product_type="FBA",
            )

        asin = listing.get("asin")
        if asin:
            product.asin = asin

        product.open_date = open_date
        product.synced_at = datetime.utcnow()
        product.updated_at = datetime.utcnow()

        db.session.add(product)
        saved += 1

    db.session.commit()
    return saved



# =========================================================
# DATE RANGE
# =========================================================
def _month_date_range_utc(year: int, month: int, timezone_name: str = "UTC") -> Tuple[str, str]:
    local_timezone = ZoneInfo(timezone_name)
    start = datetime(year, month, 1, 0, 0, 0, tzinfo=local_timezone)
    if month == 12:
        end = datetime(year + 1, 1, 1, 0, 0, 0, tzinfo=local_timezone)
    else:
        end = datetime(year, month + 1, 1, 0, 0, 0, tzinfo=local_timezone)

    def iso_z(dt: datetime) -> str:
        return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    return iso_z(start), iso_z(end)

def _month_date_range_us_pacific_utc(year: int, month: int) -> tuple[str, str]:
    """
    US marketplace month range using Pacific local month boundary,
    converted to UTC for Amazon SP-API.

    Example May 2026:
      2026-05-01 00:00 PDT -> 2026-05-01T07:00:00Z
      2026-06-01 00:00 PDT -> 2026-06-01T07:00:00Z
    """
    us_tz = ZoneInfo("America/Los_Angeles")

    start_local = datetime(year, month, 1, 0, 0, 0, tzinfo=us_tz)

    if month == 12:
        end_local = datetime(year + 1, 1, 1, 0, 0, 0, tzinfo=us_tz)
    else:
        end_local = datetime(year, month + 1, 1, 0, 0, 0, tzinfo=us_tz)

    def iso_z(dt: datetime) -> str:
        return (
            dt.astimezone(timezone.utc)
            .replace(microsecond=0)
            .isoformat()
            .replace("+00:00", "Z")
        )

    return iso_z(start_local), iso_z(end_local)


# =========================================================
# BASIC HELPERS
# =========================================================
def _extract_order_id_from_related_identifiers(
    related_identifiers: Optional[List[Dict[str, Any]]]
) -> Optional[str]:
    if not related_identifiers:
        return None
    for rid in related_identifiers:
        name = (rid or {}).get("relatedIdentifierName")
        val = (rid or {}).get("relatedIdentifierValue")
        if name == "ORDER_ID" and val:
            return str(val)
    return None


def _extract_sku_and_qty_from_contexts(
    contexts: Optional[List[Dict[str, Any]]]
) -> Tuple[Optional[str], Optional[float]]:
    if not contexts:
        return None, None
    for ctx in contexts:
        if (ctx or {}).get("contextType") == "ProductContext":
            sku = ctx.get("sku")
            qty = ctx.get("quantityShipped")
            try:
                qty_f = float(qty) if qty is not None else None
            except (TypeError, ValueError):
                qty_f = None
            return sku, qty_f
    return None, None


SKU_VALUE_KEYS = {"sku", "sellersku", "merchantsku"}
QUANTITY_VALUE_KEYS = {"quantity", "quantityshipped", "shippedquantity", "itemquantity"}


def _norm_payload_key(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(value or "").lower())


def _clean_payload_scalar(value: Any) -> Optional[str]:
    if value is None or isinstance(value, (dict, list, tuple)):
        return None
    text = str(value).strip()
    if not text or text.lower() in {"0", "none", "null"}:
        return None
    return text


def _extract_first_key_value(value: Any, allowed_keys: set[str]) -> Optional[str]:
    if isinstance(value, dict):
        for key, item in value.items():
            if _norm_payload_key(key) in allowed_keys:
                cleaned = _clean_payload_scalar(item)
                if cleaned:
                    return cleaned
        for item in value.values():
            found = _extract_first_key_value(item, allowed_keys)
            if found:
                return found
    elif isinstance(value, list):
        for item in value:
            found = _extract_first_key_value(item, allowed_keys)
            if found:
                return found
    return None


def _extract_sku_from_related_identifiers(
    related_identifiers: Optional[List[Dict[str, Any]]]
) -> Optional[str]:
    for rid in related_identifiers or []:
        name = _norm_payload_key((rid or {}).get("relatedIdentifierName"))
        if name in SKU_VALUE_KEYS:
            cleaned = _clean_payload_scalar((rid or {}).get("relatedIdentifierValue"))
            if cleaned:
                return cleaned
    return None


def _extract_sku_from_payload(value: Any) -> Optional[str]:
    return _extract_first_key_value(value, SKU_VALUE_KEYS)


def _extract_quantity_from_payload(value: Any) -> Optional[float]:
    raw = _extract_first_key_value(value, QUANTITY_VALUE_KEYS)
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


# =========================================================
# BREAKDOWN WALK + CLASSIFIERS
# =========================================================
def _walk_leaf_breakdowns(breakdowns: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    """
    Return ONLY leaf breakdown nodes (no children) from a breakdown tree.
    Using leaf nodes avoids double counting when Amazon nests totals.
    """
    leaves: List[Dict[str, Any]] = []

    def walk(nodes: List[Dict[str, Any]]):
        for b in nodes or []:
            children = b.get("breakdowns")
            has_children = isinstance(children, list) and len(children) > 0
            if not has_children:
                leaves.append(b)
            else:
                walk(children)

    walk(breakdowns or [])
    return leaves


def _walk_all_breakdowns_with_path(
    breakdowns: Optional[List[Dict[str, Any]]]
) -> List[Tuple[Dict[str, Any], str, List[str]]]:
    """
    Walk all breakdown nodes (including parents) and return:
      (node, normalized_node_type, path_types_including_node)
    The path is a list of normalized breakdownType strings from root->node.
    """
    out: List[Tuple[Dict[str, Any], str, List[str]]] = []

    def walk(nodes: List[Dict[str, Any]], path: List[str]):
        for b in nodes or []:
            t = _btype(b)
            new_path = path + [t]
            out.append((b, t, new_path))
            children = b.get("breakdowns")
            if isinstance(children, list) and children:
                walk(children, new_path)

    walk(breakdowns or [], [])
    return out


def _amt(b: Dict[str, Any]) -> float:
    v = ((b.get("breakdownAmount") or {}).get("currencyAmount")) or 0
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _btype(b: Dict[str, Any]) -> str:
    return str(b.get("breakdownType", "")).lower().replace(" ", "")


def _contains_any(s: str, needles: List[str]) -> bool:
    return any(n in s for n in needles)


# Selling fees keywords (EU often uses "referralfee", "variableclosingfee", etc.)
SELLING_FEE_KEYS = [
    "referral", "commission", "sellingfee",
    "variableclosing", "closingfee", "fixedclosing",
    "peritem", "subscription", "platformfee"
]

# FBA fee keywords (catch the ones that were leaking into other_transaction_fees)
FBA_FEE_KEYS = [
    "fba", "fulfillment", "fulfilment", "pickpack", "pick_pack",
    "outbound", "inbound", "transport", "transportation",
    "storage", "longtermstorage", "ltstorage",
    "removal", "disposal", "returnsprocessing", "returnprocessing",
    "prep", "label", "repack", "warehouse", "handling"
]

# ✅ ServiceFee / storage billing keywords that should NOT be counted as FBA fees
SERVICE_FEE_EXCLUDE_KEYS = [
    "storagebilling", "fbastoragebilling", "storagefee", "inventorystorage",
    "agedinventory", "longtermstorage", "ltstorage", "storage"
]

# Withheld/facilitator tax keywords (marketplace withheld)
WITHHELD_TAX_KEYS = [
    "withheld", "marketplacewithheld", "withheldtax", "taxwithheld"
]

FACILITATOR_TAX_KEYS = [
    "facilitator", "marketplacefacilitator"
]

# Promo keys
PROMO_KEYS = ["promotion", "discount", "rebate", "coupon"]


def _sum_where(
    leaves: List[Dict[str, Any]],
    pred,
) -> float:
    total = 0.0
    for b in leaves:
        t = _btype(b)
        if pred(t):
            total += _amt(b)
    return total

# =========================================================
# FLATTEN TRANSACTION (FULL MTD SCHEMA)
# =========================================================
def _flatten_transaction_to_row_core(
    tx: Dict[str, Any],
    selected_item: Optional[Dict[str, Any]] = None,
    use_transaction_breakdowns: bool = True,
) -> Dict[str, Any]:
    posted_date = tx.get("postedDate")
    ttype = tx.get("transactionType")
    tstatus = tx.get("transactionStatus")
    desc = tx.get("description")

    # -----------------------------
    # total amount (tx-level)
    # -----------------------------
    total_amount_raw = (tx.get("totalAmount") or {}).get("currencyAmount")
    try:
        total_amount = float(total_amount_raw) if total_amount_raw is not None else 0.0
    except (TypeError, ValueError):
        total_amount = 0.0

    marketplace_details = tx.get("marketplaceDetails") or {}
    marketplace = marketplace_details.get("marketplaceName") or marketplace_details.get("marketplaceId")
    is_uk_marketplace = (
        marketplace_details.get("marketplaceId") == "A1F83G8C2ARO7P"
        or tx.get("marketplaceId") == "A1F83G8C2ARO7P"
        or (tx.get("sellingPartnerMetadata") or {}).get("marketplaceId") == "A1F83G8C2ARO7P"
        or str(marketplace or "").lower() == "amazon.co.uk"
    )

    order_id = _extract_order_id_from_related_identifiers(tx.get("relatedIdentifiers") or [])

    # ---------- item level ----------
    sku = None
    quantity = None
    item_breakdowns: List[Dict[str, Any]] = []
    items = tx.get("items") or []
    if selected_item is not None:
        item0 = selected_item or {}
        sku, quantity = _extract_sku_and_qty_from_contexts(item0.get("contexts") or [])
        sku = (
            sku
            or _extract_sku_from_related_identifiers(item0.get("relatedIdentifiers") or [])
            or _extract_sku_from_payload(item0)
        )
        if quantity is None:
            quantity = _extract_quantity_from_payload(item0)
        if isinstance(item0.get("breakdowns"), list):
            item_breakdowns = item0["breakdowns"]
    elif items:
        item0 = items[0] or {}
        sku, quantity = _extract_sku_and_qty_from_contexts(item0.get("contexts") or [])
        sku = (
            sku
            or _extract_sku_from_related_identifiers(item0.get("relatedIdentifiers") or [])
            or _extract_sku_from_payload(item0)
        )
        if quantity is None:
            quantity = _extract_quantity_from_payload(item0)
        if isinstance(item0.get("breakdowns"), list):
            item_breakdowns = item0["breakdowns"]

    sku = (
        sku
        or _extract_sku_from_related_identifiers(tx.get("relatedIdentifiers") or [])
        or _extract_sku_from_payload(tx)
    )
    if quantity is None:
        quantity = _extract_quantity_from_payload(tx)

    # ---------- tx level ----------
    tx_breakdowns: List[Dict[str, Any]] = (
        tx.get("breakdowns") or []
    ) if use_transaction_breakdowns else []

    # ---------- leaves ----------
    item_leaves = _walk_leaf_breakdowns(item_breakdowns)
    tx_leaves = _walk_leaf_breakdowns(tx_breakdowns)

    eps = 1e-9
    ttype_norm = (ttype or "").lower().replace(" ", "")
    desc_norm = (desc or "").lower().replace(" ", "")
    is_us_refund = ttype_norm == "refund" and (
        marketplace_details.get("marketplaceId") == "ATVPDKIKX0DER"
        or tx.get("marketplaceId") == "ATVPDKIKX0DER"
        or (tx.get("sellingPartnerMetadata") or {}).get("marketplaceId") == "ATVPDKIKX0DER"
        or str(marketplace or "").lower() == "amazon.com"
    )

    # =========================================================
    # DEFAULT OUTPUTS
    # =========================================================
    product_sales = 0.0
    product_sales_tax = 0.0
    postage_credits = 0.0
    shipping_credits = 0.0
    shipping_credits_tax = 0.0
    promotional_rebates = 0.0
    promotional_rebates_tax = 0.0
    selling_fees = 0.0
    fba_fees = 0.0
    other_transaction_fees = 0.0
    marketplace_withheld_tax = 0.0
    marketplace_facilitator_tax = 0.0
    sales_tax_collected = 0.0
    other = 0.0

    def _node_has_children(n: Dict[str, Any]) -> bool:
        ch = n.get("breakdowns")
        return isinstance(ch, list) and len(ch) > 0

    has_any_breakdowns = bool(tx_breakdowns) or bool(item_breakdowns)

    # =========================================================
    # ✅ SPECIAL CASES (NO BREAKDOWN / NON-SALES TYPES)
    # =========================================================

    # ProductAdsPayment => fee
    if ttype_norm == "productadspayment":
        other_transaction_fees = -abs(total_amount) if abs(total_amount) > eps else 0.0
        total_calc = other_transaction_fees
        return {
            "date_time": posted_date, "settlement_id": None, "type": ttype,
            "order_id": order_id, "sku": sku, "description": desc, "quantity": quantity,
            "marketplace": marketplace, "fulfilment": None, "order_city": None,
            "order_state": None, "order_postal": None, "tax_collection_model": None,
            "product_sales": 0.0, "product_sales_tax": 0.0, "postage_credits": 0.0,
            "shipping_credits": 0.0, "shipping_credits_tax": 0.0,
            "gift_wrap_credits": 0.0, "giftwrap_credits_tax": 0.0,
            "promotional_rebates": 0.0, "promotional_rebates_tax": 0.0,
            "sales_tax_collected": 0.0, "marketplace_withheld_tax": 0.0,
            "marketplace_facilitator_tax": 0.0,
            "selling_fees": 0.0, "fba_fees": 0.0,
            "other_transaction_fees": other_transaction_fees, "other": 0.0,
            "regulatory_fee": 0.0, "tax_on_regulatory_fee": 0.0, "account_type": None,
            "total": total_calc, "bucket": tstatus,
        }

    # Liquidation proceeds use the signed net settlement, including its fees.
    # They are inventory recovery, not ordinary product sales.
    is_liquidation = (
        ttype_norm == "removalshipment"
        and desc_norm == "recommerceaftermarketplaceshipmentitem"
    )
    if (
        ttype_norm == "transfer" or is_liquidation
        or (is_uk_marketplace and ttype_norm == "fbainventoryreimbursement")
    ):
        other = total_amount
        total_calc = other
        return {
            "date_time": posted_date, "settlement_id": None, "type": ttype,
            "order_id": order_id, "sku": sku, "description": desc, "quantity": quantity,
            "marketplace": marketplace, "fulfilment": None, "order_city": None,
            "order_state": None, "order_postal": None, "tax_collection_model": None,
            "product_sales": 0.0, "product_sales_tax": 0.0, "postage_credits": 0.0,
            "shipping_credits": 0.0, "shipping_credits_tax": 0.0,
            "gift_wrap_credits": 0.0, "giftwrap_credits_tax": 0.0,
            "promotional_rebates": 0.0, "promotional_rebates_tax": 0.0,
            "sales_tax_collected": 0.0, "marketplace_withheld_tax": 0.0,
            "marketplace_facilitator_tax": 0.0,
            "selling_fees": 0.0, "fba_fees": 0.0,
            "other_transaction_fees": 0.0, "other": other,
            "regulatory_fee": 0.0, "tax_on_regulatory_fee": 0.0, "account_type": None,
            "total": total_calc, "bucket": tstatus,
        }

    # ServiceFee => NOT FBA fulfillment fees (usually storage/aged inventory/etc)
    if ttype_norm == "servicefee":
        other_transaction_fees = total_amount  # keep signed amount
        total_calc = other_transaction_fees
        return {
            "date_time": posted_date, "settlement_id": None, "type": ttype,
            "order_id": order_id, "sku": sku, "description": desc, "quantity": quantity,
            "marketplace": marketplace, "fulfilment": None, "order_city": None,
            "order_state": None, "order_postal": None, "tax_collection_model": None,
            "product_sales": 0.0, "product_sales_tax": 0.0, "postage_credits": 0.0,
            "shipping_credits": 0.0, "shipping_credits_tax": 0.0,
            "gift_wrap_credits": 0.0, "giftwrap_credits_tax": 0.0,
            "promotional_rebates": 0.0, "promotional_rebates_tax": 0.0,
            "sales_tax_collected": 0.0, "marketplace_withheld_tax": 0.0,
            "marketplace_facilitator_tax": 0.0,
            "selling_fees": 0.0, "fba_fees": 0.0,
            "other_transaction_fees": other_transaction_fees, "other": 0.0,
            "regulatory_fee": 0.0, "tax_on_regulatory_fee": 0.0, "account_type": None,
            "total": total_calc, "bucket": tstatus,
        }

    # ✅ DebtRecovery / DebtPayment => map to selling_fees (so UI column shows it)
    if ttype_norm in ("debtrecovery", "debt") or desc_norm == "debtpayment":
        # Selling fees in your reports are expected negative (a cost)
        selling_fees = -abs(total_amount) if abs(total_amount) > eps else 0.0
        total_calc = selling_fees

        return {
            "date_time": posted_date, "settlement_id": None, "type": ttype,
            "order_id": order_id, "sku": sku, "description": desc, "quantity": quantity,
            "marketplace": marketplace, "fulfilment": None, "order_city": None,
            "order_state": None, "order_postal": None, "tax_collection_model": None,

            "product_sales": 0.0, "product_sales_tax": 0.0, "postage_credits": 0.0,
            "shipping_credits": 0.0, "shipping_credits_tax": 0.0,
            "gift_wrap_credits": 0.0, "giftwrap_credits_tax": 0.0,
            "promotional_rebates": 0.0, "promotional_rebates_tax": 0.0,

            "sales_tax_collected": 0.0,
            "marketplace_withheld_tax": 0.0,
            "marketplace_facilitator_tax": 0.0,

            "selling_fees": selling_fees,   # ✅ will show here
            "fba_fees": 0.0,
            "other_transaction_fees": 0.0,
            "other": 0.0,

            "regulatory_fee": 0.0, "tax_on_regulatory_fee": 0.0, "account_type": None,
            "total": total_calc, "bucket": tstatus,
        }


    # SellerDealPayment => put in other
    if ttype_norm == "sellerdealpayment":
        other = total_amount
        total_calc = other
        return {
            "date_time": posted_date, "settlement_id": None, "type": ttype,
            "order_id": order_id, "sku": sku, "description": desc, "quantity": quantity,
            "marketplace": marketplace, "fulfilment": None, "order_city": None,
            "order_state": None, "order_postal": None, "tax_collection_model": None,
            "product_sales": 0.0, "product_sales_tax": 0.0, "postage_credits": 0.0,
            "shipping_credits": 0.0, "shipping_credits_tax": 0.0,
            "gift_wrap_credits": 0.0, "giftwrap_credits_tax": 0.0,
            "promotional_rebates": 0.0, "promotional_rebates_tax": 0.0,
            "sales_tax_collected": 0.0, "marketplace_withheld_tax": 0.0,
            "marketplace_facilitator_tax": 0.0,
            "selling_fees": 0.0, "fba_fees": 0.0,
            "other_transaction_fees": 0.0, "other": other,
            "regulatory_fee": 0.0, "tax_on_regulatory_fee": 0.0, "account_type": None,
            "total": total_calc, "bucket": tstatus,
        }

    # =========================================================
    # NORMAL FLOW
    # =========================================================

    # ------------------- PRODUCT / SHIPPING / TAX KEYS -------------------
    sales_like_types = {"shipment", "refund", "chargebackrefund", "guaranteeclaim"}

    WITHHELD_KEYS_STRONG = [
        "marketplacewithheld", "marketplacewithheldtax",
        "withheldtax", "taxwithheld", "withheld"
    ]

    FACILITATOR_KEYS_STRONG = [
        "marketplacefacilitator", "marketplacefacilitatortax",
        "facilitator"
    ]

    SHIPPING_KEYS = [
        "shipping",
        "shipcharge",
        "shippingcharge",
        "shippingcharges",
        "delivery",
        "postage",
    ]

    PRODUCT_KEYS = [
        "principal",
        "itemprice",
        "itempriceprincipal",
        "baseprice",
    ]

    # ------------------- PRODUCT SALES -------------------
    product_sales = 0.0
    product_sales_tax = 0.0

    def _accumulate_product_from_breakdowns(breakdowns):
        nonlocal product_sales, product_sales_tax

        for node, t, path in _walk_all_breakdowns_with_path(breakdowns):
            children = node.get("breakdowns")
            if isinstance(children, list) and children:
                continue

            amt = _amt(node)
            if abs(amt) < 1e-12:
                continue

            path_str = "".join(path)

            is_product = _contains_any(path_str, PRODUCT_KEYS)
            is_tax = "tax" in t or "tax" in path_str
            is_shipping = _contains_any(path_str, SHIPPING_KEYS)
            is_promo = _contains_any(path_str, PROMO_KEYS)
            is_withheld_or_facilitator = (
                _contains_any(path_str, WITHHELD_KEYS_STRONG)
                or _contains_any(path_str, FACILITATOR_KEYS_STRONG)
            )

            if not is_product:
                continue

            if is_shipping or is_promo or is_withheld_or_facilitator:
                continue

            if is_tax:
                product_sales_tax += amt
            else:
                product_sales += amt

    _accumulate_product_from_breakdowns(item_breakdowns)

    # fallback to tx level only if item level has no product values
    if abs(product_sales) < eps and abs(product_sales_tax) < eps:
        _accumulate_product_from_breakdowns(tx_breakdowns)

    # product tax fallback:
    # sometimes product tax appears as Tax leaf without principal/itemprice in path
    if abs(product_sales_tax) < eps:
        def _accumulate_product_tax_fallback(breakdowns):
            nonlocal product_sales_tax

            for node, t, path in _walk_all_breakdowns_with_path(breakdowns):
                children = node.get("breakdowns")
                if isinstance(children, list) and children:
                    continue

                amt = _amt(node)
                if abs(amt) < 1e-12:
                    continue

                path_str = "".join(path)

                is_tax = "tax" in t or "tax" in path_str
                is_shipping = _contains_any(path_str, SHIPPING_KEYS)
                is_promo = _contains_any(path_str, PROMO_KEYS)
                is_withheld_or_facilitator = (
                    _contains_any(path_str, WITHHELD_KEYS_STRONG)
                    or _contains_any(path_str, FACILITATOR_KEYS_STRONG)
                )

                if is_tax and not is_shipping and not is_promo and not is_withheld_or_facilitator:
                    product_sales_tax += amt

        _accumulate_product_tax_fallback(item_breakdowns)

        if abs(product_sales_tax) < eps:
            _accumulate_product_tax_fallback(tx_breakdowns)

    # IMPORTANT:
    # Do NOT use total_amount as product_sales.
    # total_amount includes shipping/tax/fees and causes product_sales to become too high.

    # ------------------- SHIPPING / POSTAGE -------------------
    shipping_credits = 0.0
    shipping_credits_tax = 0.0

    def _accumulate_shipping_from_breakdowns(breakdowns):
        nonlocal shipping_credits, shipping_credits_tax

        for node, t, path in _walk_all_breakdowns_with_path(breakdowns):
            children = node.get("breakdowns")
            if isinstance(children, list) and children:
                continue

            amt = _amt(node)
            if abs(amt) < 1e-12:
                continue

            path_str = "".join(path)

            is_shipping = _contains_any(path_str, SHIPPING_KEYS)
            is_tax = "tax" in t or "tax" in path_str
            is_promo = _contains_any(path_str, PROMO_KEYS)
            is_withheld_or_facilitator = (
                _contains_any(path_str, WITHHELD_KEYS_STRONG)
                or _contains_any(path_str, FACILITATOR_KEYS_STRONG)
            )

            if not is_shipping:
                continue

            if "chargeback" in path_str:
                continue

            if is_promo or is_withheld_or_facilitator:
                continue

            if is_tax:
                shipping_credits_tax += amt
            else:
                shipping_credits += amt

    _accumulate_shipping_from_breakdowns(item_breakdowns)
    if abs(shipping_credits) < eps and abs(shipping_credits_tax) < eps:
        _accumulate_shipping_from_breakdowns(tx_breakdowns)

    postage_credits = shipping_credits 

    

    # ------------------- PROMOTIONS -------------------
    promotional_rebates = _sum_where(item_leaves, lambda t: _contains_any(t, PROMO_KEYS) and ("tax" not in t))
    promotional_rebates_tax = _sum_where(item_leaves, lambda t: _contains_any(t, PROMO_KEYS) and ("tax" in t))

    # ------------------- FEES + WITHHELD / FACILITATOR TAX -------------------
    marketplace_withheld_tax = 0.0
    marketplace_facilitator_tax = 0.0
    selling_fees = 0.0
    fba_fees = 0.0
    other_transaction_fees = 0.0

    
    def _accumulate_withheld_and_facilitator(breakdowns: List[Dict[str, Any]]):
        nonlocal marketplace_withheld_tax, marketplace_facilitator_tax

        for node, t, path in _walk_all_breakdowns_with_path(breakdowns):
            # leaf only
            children = node.get("breakdowns")
            if isinstance(children, list) and children:
                continue

            amt = _amt(node)
            if abs(amt) < 1e-12:
                continue

            path_str = "".join(path)
            if _contains_any(path_str, WITHHELD_KEYS_STRONG):
                marketplace_withheld_tax += amt
            elif _contains_any(path_str, FACILITATOR_KEYS_STRONG):
                marketplace_facilitator_tax += amt

    _accumulate_withheld_and_facilitator(tx_breakdowns)
    if not is_uk_marketplace or (
        abs(marketplace_withheld_tax) < eps and abs(marketplace_facilitator_tax) < eps
    ):
        _accumulate_withheld_and_facilitator(item_breakdowns)

    fee_components_seen = set()

    def _accumulate_fees_from_breakdowns(breakdowns: List[Dict[str, Any]]):
        nonlocal selling_fees, fba_fees, other_transaction_fees

        for node, t, path in _walk_all_breakdowns_with_path(breakdowns):
            if _node_has_children(node):
                continue

            amt = _amt(node)
            if abs(amt) < 1e-12:
                continue

            path_str = "".join(path)
            is_tax = ("tax" in t) or ("tax" in path_str)

            # skip withheld/facilitator
            if _contains_any(path_str, WITHHELD_KEYS_STRONG) or _contains_any(path_str, FACILITATOR_KEYS_STRONG):
                continue

            is_selling_fee = _contains_any(path_str, SELLING_FEE_KEYS)
            is_fba_fee = _contains_any(path_str, FBA_FEE_KEYS)
            is_shipping_chargeback_fee = (
                "chargeback" in path_str
                and _contains_any(path_str, SHIPPING_KEYS)
            )
            is_service_fee_like = (ttype_norm == "servicefee") or _contains_any(path_str, SERVICE_FEE_EXCLUDE_KEYS)

            if is_selling_fee and (not is_tax) and (not is_fba_fee):
                fee_components_seen.add("selling")
                selling_fees += amt
                continue

            if (
                (is_fba_fee or is_shipping_chargeback_fee)
                and (not is_tax)
                and (not is_service_fee_like)
            ):
                fee_components_seen.add("fba")
                fba_fees += amt
                continue

    # Existing single-row flow uses tx-level fees. Item-split flow uses the
    # selected item's breakdowns so multi-SKU orders do not duplicate tx totals.
    if use_transaction_breakdowns:
        _accumulate_fees_from_breakdowns(tx_breakdowns)
        if (is_us_refund or (is_uk_marketplace and ttype_norm == "refund")) and items:
            # Refund item summaries contain returned commission/fulfilment
            # fees. Prefer them per component; never add duplicate tx totals.
            transaction_selling, transaction_fba = selling_fees, fba_fees
            selling_fees = fba_fees = 0.0
            fee_components_seen.clear()
            for fee_item in items:
                _accumulate_fees_from_breakdowns(fee_item.get("breakdowns") or [])
            if "selling" not in fee_components_seen:
                selling_fees = transaction_selling
            if "fba" not in fee_components_seen:
                fba_fees = transaction_fba
        elif is_uk_marketplace and abs(selling_fees) < eps and abs(fba_fees) < eps:
            transaction_other_fees = other_transaction_fees
            other_transaction_fees = 0.0
            for fee_item in items:
                _accumulate_fees_from_breakdowns(fee_item.get("breakdowns") or [])
            if abs(transaction_other_fees) > eps:
                other_transaction_fees = transaction_other_fees
    else:
        _accumulate_fees_from_breakdowns(item_breakdowns)

    # Refunds contain signed fee credits, including negative admin charges.
    if not is_uk_marketplace and not is_us_refund:
        selling_fees = -abs(pd.to_numeric(selling_fees, errors="coerce") or 0)
    if fba_fees > 0 and not is_uk_marketplace and not is_us_refund:
        fba_fees = -abs(fba_fees)
    if marketplace_withheld_tax > 0 and not is_uk_marketplace:
        marketplace_withheld_tax = -abs(marketplace_withheld_tax)
    if marketplace_facilitator_tax > 0 and not is_uk_marketplace:
        marketplace_facilitator_tax = -abs(marketplace_facilitator_tax)

    sales_tax_collected = marketplace_withheld_tax

    total_calc = (
        product_sales
        + postage_credits
        - promotional_rebates
        - promotional_rebates_tax
        + selling_fees
        + fba_fees
        + other_transaction_fees
        + marketplace_withheld_tax
        + marketplace_facilitator_tax
        - sales_tax_collected
    )

    # ✅ fallback even if breakdowns exist (safety)
    if abs(total_calc) < eps and abs(total_amount) > eps and ttype_norm not in sales_like_types:
        other = total_amount
        total_calc = other

    # The UK settlement total is authoritative, including VAT and fee credits.
    if is_uk_marketplace and use_transaction_breakdowns and total_amount_raw is not None:
        total_calc = total_amount

    return {
        "date_time": posted_date,
        "settlement_id": None,
        "type": ttype,
        "order_id": order_id,
        "sku": sku,
        "description": desc,
        "quantity": quantity,
        "marketplace": marketplace,

        "fulfilment": None,
        "order_city": None,
        "order_state": None,
        "order_postal": None,
        "tax_collection_model": None,

        "product_sales": product_sales,
        "product_sales_tax": product_sales_tax,
        "postage_credits": postage_credits,
        "shipping_credits": shipping_credits,
        "shipping_credits_tax": shipping_credits_tax,
        "gift_wrap_credits": 0.0,
        "giftwrap_credits_tax": 0.0,

        "promotional_rebates": promotional_rebates,
        "promotional_rebates_tax": promotional_rebates_tax,

        "sales_tax_collected": sales_tax_collected,
        "marketplace_withheld_tax": marketplace_withheld_tax,
        "marketplace_facilitator_tax": marketplace_facilitator_tax,

        "selling_fees": selling_fees,
        "fba_fees": fba_fees,
        "other_transaction_fees": other_transaction_fees,
        "other": other,

        "regulatory_fee": 0.0,
        "tax_on_regulatory_fee": 0.0,
        "account_type": None,

        "total": total_calc,
        "bucket": tstatus,
    }



def _format_release_datetime(value: Any, marketplace_id: Optional[str] = None) -> Optional[str]:
    """Format an Amazon release timestamp with the marketplace timezone."""
    if value is None or not str(value).strip():
        return None

    raw = str(value).strip()
    try:
        parsed = pd.to_datetime(raw, utc=True, errors="coerce")
        if pd.isna(parsed):
            return raw

        marketplace_id = str(marketplace_id or amazon_client.marketplace_id or "").strip()
        timezone_name = {
            "ATVPDKIKX0DER": "America/Los_Angeles",
            "A2EUQ1WTGCTBG2": "America/Toronto",
            "A1F83G8C2ARO7P": "Europe/London",
        }.get(marketplace_id, "UTC")

        return parsed.tz_convert(ZoneInfo(timezone_name)).strftime("%Y-%m-%d %H:%M:%S %Z")
    except Exception:
        return raw


def _find_release_date_recursively(value: Any) -> Optional[Any]:
    """Find release-date values even when Amazon nests them in another object."""
    if isinstance(value, dict):
        preferred_keys = (
            "transactionReleaseDate",
            "transactionReleasedDate",
            "releaseDate",
            "releasedDate",
            "deferredReleaseDate",
            "transaction_release_date",
            "transaction-release-date",
        )
        for key in preferred_keys:
            candidate = value.get(key)
            if candidate is not None and str(candidate).strip():
                return candidate

        for key, candidate in value.items():
            normalized_key = re.sub(r"[^a-z0-9]", "", str(key).lower())
            if "release" in normalized_key and "date" in normalized_key:
                if candidate is not None and str(candidate).strip():
                    return candidate

        for candidate in value.values():
            found = _find_release_date_recursively(candidate)
            if found is not None:
                return found

    elif isinstance(value, list):
        for candidate in value:
            found = _find_release_date_recursively(candidate)
            if found is not None:
                return found

    return None


def _extract_transaction_release_date(tx: Dict[str, Any]) -> Optional[str]:
    """
    Return an explicit Amazon-side release timestamp when one is available.

    The Finances v2024-06-19 Transaction schema exposes ``postedDate`` and
    ``transactionStatus``, but does not define a separate release-date field.
    Some report/payload variants do include a release timestamp, so accept only
    that explicit value. ``postedDate`` must not be used as a substitute because
    Seller Central's Transaction Release Date can be several days later.
    Missing release dates remain NULL and must never become numeric zero.
    """
    if not isinstance(tx, dict):
        return None

    value = _find_release_date_recursively(tx)
    if value is None or not str(value).strip():
        return None

    marketplace_details = tx.get("marketplaceDetails") or {}
    selling_partner_metadata = tx.get("sellingPartnerMetadata") or {}
    marketplace_id = tx.get("marketplaceId")
    if not marketplace_id and isinstance(marketplace_details, dict):
        marketplace_id = marketplace_details.get("marketplaceId")
    if not marketplace_id and isinstance(selling_partner_metadata, dict):
        marketplace_id = selling_partner_metadata.get("marketplaceId")

    return _format_release_datetime(value, marketplace_id)

def _flatten_transaction_to_row(tx: Dict[str, Any]) -> Dict[str, Any]:
    row = _flatten_transaction_to_row_core(tx)
    row["transaction_release_date"] = _extract_transaction_release_date(tx)
    return row


def _flatten_transaction_to_rows(tx: Dict[str, Any]) -> List[Dict[str, Any]]:
    items = [
        item
        for item in (tx.get("items") or [])
        if isinstance(item, dict)
    ]

    if len(items) <= 1:
        return [_flatten_transaction_to_row(tx)]

    release_date = _extract_transaction_release_date(tx)
    transaction_row = _flatten_transaction_to_row(tx)
    rows: List[Dict[str, Any]] = []

    marketplace = tx.get("marketplaceDetails") or {}
    is_uk = (
        marketplace.get("marketplaceId") == "A1F83G8C2ARO7P"
        or tx.get("marketplaceId") == "A1F83G8C2ARO7P"
        or (tx.get("sellingPartnerMetadata") or {}).get("marketplaceId") == "A1F83G8C2ARO7P"
        or str(marketplace.get("marketplaceName") or "").lower() == "amazon.co.uk"
    )
    row_type = str(tx.get("transactionType") or "").strip().casefold()
    is_uk_inventory = is_uk and (
        row_type == "fbainventoryreimbursement"
        or (row_type == "servicefee" and "fbadisposal" in str(tx.get("description") or "").casefold())
    )
    if is_uk_inventory:
        try:
            item_amounts = [Decimal(str(item["totalAmount"]["currencyAmount"])) for item in items]
            transaction_amount = Decimal(str(tx["totalAmount"]["currencyAmount"]))
            item_totals_match = (
                transaction_amount.is_finite()
                and all(amount.is_finite() for amount in item_amounts)
                and abs(sum(item_amounts) - transaction_amount) <= Decimal("0.01")
            )
        except (KeyError, TypeError, ValueError, InvalidOperation):
            item_totals_match = False

        if not item_totals_match:
            # Keep an unallocated account-level amount once rather than
            # inventing SKU allocations or repeating the full transaction.
            transaction_row["sku"] = None
            transaction_row["quantity"] = None
            return [transaction_row]

    for item_index, item in enumerate(items):
        item_transaction = (
            {**tx, "totalAmount": item["totalAmount"]} if is_uk_inventory else tx
        )
        row = _flatten_transaction_to_row_core(
            item_transaction,
            selected_item=item,
            use_transaction_breakdowns=False,
        )
        row["transaction_release_date"] = release_date
        row["__item_index"] = item_index
        rows.append(row)

    def _num(value: Any) -> float:
        try:
            return float(value or 0.0)
        except (TypeError, ValueError):
            return 0.0

    transaction_fba_fees = _num(transaction_row.get("fba_fees"))
    item_fba_fees = sum(_num(row.get("fba_fees")) for row in rows)
    fba_delta = transaction_fba_fees - item_fba_fees

    if abs(transaction_fba_fees) > 1e-9 and abs(fba_delta) > 1e-9:
        weights = [_num(row.get("fba_fees")) for row in rows]
        weight_total = sum(abs(value) for value in weights)

        if weight_total <= 1e-9:
            weights = [_num(row.get("product_sales")) for row in rows]
            weight_total = sum(abs(value) for value in weights)

        if weight_total <= 1e-9:
            weights = [_num(row.get("quantity")) for row in rows]
            weight_total = sum(abs(value) for value in weights)

        if weight_total <= 1e-9:
            weights = [1.0 for _ in rows]
            weight_total = float(len(rows))

        for row, weight in zip(rows, weights):
            allocated_delta = fba_delta * (abs(weight) / weight_total)
            row["fba_fees"] = _num(row.get("fba_fees")) + allocated_delta
            row["total"] = _num(row.get("total")) + allocated_delta

    return rows

def _month_to_num(mname: str) -> int:
    m = mname.strip().lower()
    for i in range(1, 13):
        if calendar.month_name[i].lower() == m or calendar.month_abbr[i].lower() == m:
            return i
    raise ValueError("Invalid month")





def _month_to_date_range_utc_safe(now_utc: datetime, safety_minutes: int = 3) -> Tuple[str, str]:
    """
    Amazon rule: postedBefore must be <= (current_time - 2 minutes).
    We subtract 3 minutes by default to avoid edge timing issues.
    """
    start = datetime(now_utc.year, now_utc.month, 1, 0, 0, 0, tzinfo=timezone.utc)
    end = now_utc - timedelta(minutes=safety_minutes)

    # if system clock weird / very early month edge, keep end >= start
    if end < start:
        end = start

    def iso_z(dt: datetime) -> str:
        # strip microseconds (cleaner and avoids weird formats)
        dt = dt.replace(microsecond=0)
        return dt.isoformat().replace("+00:00", "Z")

    return iso_z(start), iso_z(end)

# ---------------------------------------------------------- Live data fetching ----------------------------------------------------------


# ---------------------------------------------------------
# UTILS
# ---------------------------------------------------------
def _parse_amz_dt(s: str):
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).astimezone(timezone.utc)
    except Exception:
        return None

def _f(v):
    try:
        return float(v) if v is not None else 0.0
    except Exception:
        return 0.0

def _i(v):
    try:
        return int(v) if v is not None else None
    except Exception:
        return None

def _month_name_lower(month_num: int) -> str:
    return calendar.month_name[int(month_num)].lower()

def _month_to_date_range_utc_safe(now_utc: datetime, safety_minutes: int = 3) -> Tuple[str, str]:
    start = datetime(now_utc.year, now_utc.month, 1, 0, 0, 0, tzinfo=timezone.utc)
    end = now_utc - timedelta(minutes=safety_minutes)
    if end < start:
        end = start

    def iso_z(dt: datetime) -> str:
        dt = dt.replace(microsecond=0)
        return dt.isoformat().replace("+00:00", "Z")

    return iso_z(start), iso_z(end)


# ---------------------------------------------------------
# SKU PRICE MAP (PHORMULA DB)
# ---------------------------------------------------------
def fetch_sku_price_map(user_id: int, country: str) -> Dict[str, float]:
    """
    Reads from: public."sku_{user_id}_data_table"
    Returns {sku: price}
    Uses sku_uk if country=uk, sku_us if country=us.
    """
    uid = int(user_id)
    country = (country or "").strip().lower()

    table = f'public."sku_{uid}_data_table"'
    sql = text(f"SELECT sku_uk, sku_us, price FROM {table}")

    mp: Dict[str, float] = {}
    use_uk = (country == "uk")
    use_us = (country == "us")

    with PHORMULA_ENGINE.connect() as conn:
        rows = conn.execute(sql).fetchall()

    for sku_uk, sku_us, price in rows:
        if price is None:
            continue
        try:
            p = float(price)
        except Exception:
            continue

        if use_uk and sku_uk:
            mp.setdefault(str(sku_uk).strip(), p)
        elif use_us and sku_us:
            mp.setdefault(str(sku_us).strip(), p)
        else:
            if sku_uk:
                mp.setdefault(str(sku_uk).strip(), p)
            if sku_us:
                mp.setdefault(str(sku_us).strip(), p)

    return mp


# ---------------------------------------------------------
# CONVERSION RATE (ADMIN DB)
# ---------------------------------------------------------
def fetch_conversion_rate(country: str, year: int, month_name: str,
                          user_currency: str, selected_currency: str) -> float:
    sql = text("""
        SELECT conversion_rate
        FROM public.currency_conversion
        WHERE lower(country) = lower(:country)
          AND year = :year
          AND lower(month) = lower(:month)
          AND lower(user_currency) = lower(:user_currency)
          AND lower(selected_currency) = lower(:selected_currency)
        ORDER BY id DESC
        LIMIT 1
    """)

    params = {
        "country": (country or "").strip(),
        "year": int(year),
        "month": (month_name or "").strip(),
        "user_currency": (user_currency or "").strip(),
        "selected_currency": (selected_currency or "").strip(),
    }

    with ADMIN_ENGINE.connect() as conn:
        row = conn.execute(sql, params).fetchone()

    if not row or row[0] is None:
        return 1.0

    return float(row[0])


# ---------------------------------------------------------
# TOTALS (includes cogs)
# ---------------------------------------------------------
TOTAL_FIELDS = [
    "quantity",
    "product_sales",
    "gross_sales",
    "product_sales_tax",
    "postage_credits",
    "shipping_credits",
    "shipping_credits_tax",
    "gift_wrap_credits",
    "giftwrap_credits_tax",
    "promotional_rebates",
    "promotional_rebates_tax",
    "marketplace_facilitator_tax",
    "selling_fees",
    "fba_fees",
    "platform_fees",        # ✅ add (if present in rows)
    "advertising_cost",     # ✅ add (if present in rows)
    "cogs",                   # ✅ include cogs in totals
    "profit",
    "other_transaction_fees",
    "other",
    "total",
    "tax_and_credits",

]

def compute_totals(rows: List[Dict[str, Any]]) -> Dict[str, float]:
    out = {k: 0.0 for k in TOTAL_FIELDS}
    for r in rows or []:
        for k in TOTAL_FIELDS:
            if k == "quantity":
                out[k] += float(_i(r.get(k)) or 0)
            else:
                out[k] += float(_f(r.get(k)))
    return out

def add_profit_column_from_uk_profit(rows: List[Dict[str, Any]], country: str) -> None:
    """
    Adds row["profit"] for each row by:
      - computing sku-level profit using uk_profit(df, want_breakdown=True)
      - converting to per-unit profit
      - assigning profit per row = per_unit_profit * row_qty
    Mutates rows in-place.
    """
    if not rows:
        return

    df = pd.DataFrame(rows)

    if df.empty or "sku" not in df.columns:
        for r in rows:
            r["profit"] = 0.0
        return

    # normalize sku + qty
    df["sku"] = df["sku"].astype(str).str.strip()
    df["quantity"] = df.get("quantity", 0).apply(lambda x: float(_i(x) or 0))

    # uk_profit() expects cost_of_unit_sold, so map your cogs into that
    # (Your cogs is already qty*price*conversion_rate per row)
    df["cost_of_unit_sold"] = safe_num(df.get("cogs", 0.0)).abs()

    # compute sku-level profit breakdown
    profit_total, profit_by_sku, _ = uk_profit(df, country=country, want_breakdown=True)

    # profit_by_sku has columns: sku, __metric__ (=profit per sku)
    if profit_by_sku is None or profit_by_sku.empty:
        for r in rows:
            r["profit"] = 0.0
        return

    profit_map = {str(s).strip(): float(p) for s, p in zip(profit_by_sku["sku"], profit_by_sku["__metric__"])}

    # qty by sku (for per-unit allocation)
    qty_by_sku = df.groupby("sku", as_index=True)["quantity"].sum().to_dict()

    per_unit_profit = {}
    for sku, sku_profit in profit_map.items():
        q = float(qty_by_sku.get(sku, 0.0) or 0.0)
        per_unit_profit[sku] = (sku_profit / q) if q else 0.0

    # assign row-profit
    for r in rows:
        sku = str((r.get("sku") or "")).strip()
        qty = float(_i(r.get("quantity")) or 0)
        r["profit"] = float(per_unit_profit.get(sku, 0.0)) * qty

def build_tx_key(r: dict) -> str:
    dt = (r.get("date_time") or "").strip()
    t  = (r.get("type") or "").strip()
    oid = (r.get("order_id") or "").strip()
    sku = (r.get("sku") or "").strip()
    qty = str(_i(r.get("quantity")) or 0)
    total = f"{_f(r.get('total')):.2f}"
    desc = (r.get("description") or "").strip()
    return f"{dt}|{t}|{oid}|{sku}|{qty}|{total}|{desc}"


# ---------------------------------------------------------
# UPSERT WITH COGS
# ---------------------------------------------------------
def upsert_liveorders_from_rows(rows, user_id: int, country: str, now_utc: datetime):
    if not rows:
        return {"inserted": 0, "updated": 0, "conversion_rate": 1.0}

    country = (country or "").strip().lower()

    sku_price_map = fetch_sku_price_map(user_id=user_id, country=country)

    month_name = _month_name_lower(now_utc.month)
    user_currency = DEFAULT_SKU_PRICE_CURRENCY
    selected_currency = COUNTRY_TO_SELECTED_CURRENCY.get(country, user_currency)

    conversion_rate = fetch_conversion_rate(
        country=country,
        year=now_utc.year,
        month_name=month_name,
        user_currency=user_currency,
        selected_currency=selected_currency
    )


    # ✅ build tx_key for every row (INCLUDING order_id=None rows)
    for r in rows:
        r["tx_key"] = build_tx_key(r)

    tx_keys = [r["tx_key"] for r in rows if r.get("tx_key")]

    # ✅ load existing rows by tx_key (not amazon_order_id)
    existing = Liveorder.query.filter(
        and_(Liveorder.user_id == user_id, Liveorder.tx_key.in_(tx_keys))
    ).all()
    existing_map = {e.tx_key: e for e in existing}

    inserted = 0
    updated = 0

    for r in rows:
        tx_key = r.get("tx_key")
        if not tx_key:
            continue

        obj = existing_map.get(tx_key)
        if obj is None:
            obj = Liveorder(user_id=user_id, tx_key=tx_key)
            db.session.add(obj)
            existing_map[tx_key] = obj
            inserted += 1
        else:
            updated += 1

        # ✅ order_id can be NULL now
        obj.amazon_order_id = (r.get("order_id") or None)

        obj.purchase_date = _parse_amz_dt(r.get("date_time"))
        obj.order_status = (r.get("bucket") or "")
        obj.sku = (r.get("sku") or "").strip() or None
        obj.quantity = _i(r.get("quantity")) or 0

        # ✅ correct cogs
        price = sku_price_map.get(obj.sku) if obj.sku else None
        if price is None or obj.quantity <= 0:
            obj.cogs = 0.0
        else:
            obj.cogs = float(obj.quantity) * float(price) * float(conversion_rate)

        obj.profit = _f(r.get("profit"))

        obj.type = r.get("type")
        obj.description = r.get("description")
        obj.marketplace = r.get("marketplace")

        obj.product_sales = _f(r.get("product_sales"))
        obj.product_sales_tax = _f(r.get("product_sales_tax"))
        obj.postage_credits = _f(r.get("postage_credits"))
        obj.shipping_credits = _f(r.get("shipping_credits"))
        obj.shipping_credits_tax = _f(r.get("shipping_credits_tax"))
        obj.gift_wrap_credits = _f(r.get("gift_wrap_credits"))
        obj.giftwrap_credits_tax = _f(r.get("giftwrap_credits_tax"))
        obj.promotional_rebates = _f(r.get("promotional_rebates"))
        obj.promotional_rebates_tax = _f(r.get("promotional_rebates_tax"))
        # ✅ NEW: gross_sales
        obj.gross_sales = (
            obj.product_sales
        )
        obj.marketplace_facilitator_tax = _f(r.get("marketplace_facilitator_tax"))
        obj.selling_fees = _f(r.get("selling_fees"))
        obj.fba_fees = _f(r.get("fba_fees"))
        obj.other_transaction_fees = _f(r.get("other_transaction_fees"))
        obj.other = _f(r.get("other"))
        obj.total = _f(r.get("total"))
        obj.bucket = r.get("bucket")

    db.session.commit()

    return {
        "inserted": inserted,
        "updated": updated,
        "conversion_rate": conversion_rate,
        "month": month_name,
        "year": now_utc.year,
        "country": country,
        "pair": f"{user_currency}->{selected_currency}"
    }



def previous_month_mtd_range(now_utc: datetime) -> tuple[date, date]:
    """
    Previous-month MTD range (inclusive, same day number as today if possible).

    Example:
      now_utc = 2025-12-17
      -> prev_start = 2025-11-01
      -> prev_end   = 2025-11-17
    """
    today_day = int(now_utc.day)

    # previous month/year
    if now_utc.month == 1:
        py, pm = now_utc.year - 1, 12
    else:
        py, pm = now_utc.year, now_utc.month - 1

    prev_start = date(py, pm, 1)
    last_day_prev_month = calendar.monthrange(py, pm)[1]

    # ✅ inclusive MTD: end at the same day number (clamped to month length)
    prev_end_day = min(today_day, last_day_prev_month)

    prev_end = date(py, pm, prev_end_day)
    return prev_start, prev_end




def _safe_sql_identifier_table(name: str) -> str:
    """
    Allow only safe SQL identifiers for table names.
    Prevents SQL injection when using dynamic table names.
    """
    if not name:
        raise ValueError("Table name is empty")

    # Allow: letters, numbers, underscore, dot, double quotes, hyphen
    if not re.fullmatch(r'[A-Za-z0-9_."-]+', name):
        raise ValueError(f"Unsafe table name: {name}")

    return name


def _extract_other_component_totals_from_transactions(df: pd.DataFrame) -> dict[str, float]:
    if df is None or df.empty:
        return {
            "misc_transaction": 0.0,
            "lost_total": 0.0,
            "platform_fee_inventory_storage": 0.0,
            "platformfeenew": 0.0,
            "storage_fee": 0.0,
            "short_term_storage_fee": 0.0,
            "long_term_storage_fee": 0.0,
            "awd_storage_fee": 0.0,
            "shipping_charges": 0.0,
            "shipment_fees": 0.0,
            "placement_fee": 0.0,
            "customs_fee": 0.0,
            "platform_management_fees": 0.0,
            "fba_disposal": 0.0,
            "other_adjustment": 0.0,
            "dealsvouchar_ads": 0.0,
        }

    work = df.copy()
    for col, default in [
        ("description", ""),
        ("total", 0.0),
        ("sku", ""),
        ("type", ""),
        ("transaction_type", ""),
    ]:
        if col not in work.columns:
            work[col] = default

    work["description"] = work["description"].fillna("").astype(str).str.strip()
    work["sku"] = work["sku"].fillna("").astype(str).str.strip()
    work["total"] = pd.to_numeric(work["total"], errors="coerce").fillna(0.0)
    desc_all = work["description"]

    def keywords_need_account_fee_duplicate_guard(keywords: list[str]) -> bool:
        normalized = [str(keyword or "").strip().casefold() for keyword in keywords]
        return any(
            fee_keyword in keyword or keyword in fee_keyword
            for keyword in normalized
            for fee_keyword in _DUPLICATE_PRONE_ACCOUNT_FEE_KEYWORDS
            if keyword
        )

    def dedupe_duplicate_prone_account_fee_rows(fee_rows: pd.DataFrame) -> pd.DataFrame:
        dedupe_cols = [
            col
            for col in [
                "date_time",
                "settlement_id",
                "type",
                "transaction_type",
                "order_id",
                "sku",
                "description",
                "quantity",
                "total",
            ]
            if col in fee_rows.columns
        ]
        if not dedupe_cols:
            return fee_rows
        return fee_rows.drop_duplicates(subset=dedupe_cols)

    def sum_total_where_desc_contains(keywords: list[str]) -> float:
        pattern = "|".join(re.escape(keyword) for keyword in keywords)
        mask = desc_all.str.contains(pattern, case=False, na=False, regex=True)
        matched = work.loc[mask].copy()
        if keywords_need_account_fee_duplicate_guard(keywords):
            matched = dedupe_duplicate_prone_account_fee_rows(matched)
        return float(matched["total"].sum())

    platformfeenew_total = sum_total_where_desc_contains(["Subscription"])
    platform_fee_inventory_storage_total = sum_total_where_desc_contains([
        "FBA Return Fee",
        "FBA Long-Term Storage Fee",
        "FBA storage fee",
        "FBADisposal",
        "FBAStorageBilling",
        "FBALongTermStorageBilling",
        "STARStorageBilling",
        "INCORRECT_FEES_NON_ITEMIZED",
        "StorageReservationBilling",
    ])

    lost_descriptions = {
        "REVERSAL_REIMBURSEMENT",
        "WAREHOUSE_LOST",
        "WAREHOUSE_DAMAGE",
        "MISSING_FROM_INBOUND",
        "MISSING_FROM_INBOUND_CLAWBACK",
        "COMPENSATED_CLAWBACK",
        "FREE_REPLACEMENT_REFUND_ITEMS",
    }
    lost_mask = work["description"].isin(lost_descriptions)
    lost_rows = work.loc[
        lost_mask
        & (work["sku"] != "")
        & (work["sku"] != "0")
        & (work["sku"].str.lower() != "none"),
        ["sku", "total"],
    ].copy()
    if lost_rows.empty:
        lost_total = abs(float(work.loc[lost_mask, "total"].sum()))
    else:
        lost_total = float(
            lost_rows.groupby("sku", as_index=False)["total"]
            .sum()["total"]
            .abs()
            .sum()
        )

    def norm_key(value):
        return re.sub(r"\s+", " ", str(value or "").strip()).casefold()

    type_norm = work["type"].fillna("").astype(str).str.strip()
    transaction_type = work["transaction_type"].fillna("").astype(str).str.strip()
    type_norm = type_norm.where(type_norm != "", transaction_type)

    desc_key = work["description"].map(norm_key)
    type_key = type_norm.map(norm_key)

    exclude_descriptions = {
        "Cost of Advertising",
        "Coupon Redemption Fee",
        "Deals",
        "Lightning Deal",
        "ProductAdsPayment",
        "CouponPerformanceEvent",
        "CouponParticipationEvent",
        "SellerDealComplete",
        "VineCharge",
        "SellerPoweredCoupon",
        "DealParticipationEvent",
        "DealPerformanceEvent",
        "FBA Return Fee",
        "FBA Long-Term Storage Fee",
        "FBA storage fee",
        "FBADisposal",
        "FBAStorageBilling",
        "FBALongTermStorageBilling",
        "STARStorageBilling",
        "INCORRECT_FEES_NON_ITEMIZED",
        "StorageReservationBilling",
        "FBAStorageFeeAdjustment",
        "Subscription",
        "PaidServicesCharge",
        "FBAInboundConvenience",
        "AWDProcessingFee",
        "AWDTransportationFee",
        "AGSGlobalInboundTransportation",
        "Order Payment",
        "Refund",
        "Disbursement",
        "DebtPayment",
        "REVERSAL_REIMBURSEMENT",
        "WAREHOUSE_LOST",
        "WAREHOUSE_DAMAGE",
        "MISSING_FROM_INBOUND",
        "MISSING_FROM_INBOUND_CLAWBACK",
        "COMPENSATED_CLAWBACK",
        "FREE_REPLACEMENT_REFUND_ITEMS",
    }
    exclude_types = {"Transfer", "Refund"}
    exclude_desc_keys = {norm_key(item) for item in exclude_descriptions}
    exclude_type_keys = {norm_key(item) for item in exclude_types}

    misc_mask = (
        ~desc_key.isin(exclude_desc_keys)
        & ~desc_key.str.contains("starstoragebilling", case=False, regex=False, na=False)
        & ~type_key.isin(exclude_type_keys)
        & (work["sku"] != "")
        & (work["sku"] != "0")
        & (work["sku"].str.lower() != "none")
    )
    misc_transaction_total = float(work.loc[misc_mask, "total"].sum())

    unassigned_misc_mask = (
        ~desc_key.isin(exclude_desc_keys)
        & ~desc_key.str.contains("starstoragebilling", case=False, regex=False, na=False)
        & ~type_key.isin(exclude_type_keys)
        & ~misc_mask
    )

    return {
        "storage_fee": (
            abs(sum_total_where_desc_contains(["FBAStorageBilling"]))
            + abs(sum_total_where_desc_contains(["FBALongTermStorageBilling"]))
            + abs(sum_total_where_desc_contains(["STARStorageBilling"]))
        ),
        "short_term_storage_fee": abs(
            sum_total_where_desc_contains(["FBAStorageBilling"])
        ),
        "long_term_storage_fee": abs(
            sum_total_where_desc_contains(["FBALongTermStorageBilling"])
        ),

        "awd_storage_fee": abs(
            sum_total_where_desc_contains(["STARStorageBilling"])
        ),
        "shipping_charges": (
            abs(sum_total_where_desc_contains(["FBAInboundConvenience", "AWDProcessingFee"]))
            + abs(sum_total_where_desc_contains(["AGSGlobalInboundTransportation"]))
            + abs(sum_total_where_desc_contains(["AWDTransportationFee"]))
        ),
        "placement_fee": abs(
            sum_total_where_desc_contains(["FBAInboundConvenience", "AWDProcessingFee"])
        ),
        "customs_fee": abs(
            sum_total_where_desc_contains(["AGSGlobalInboundTransportation"])
        ),
        "shipment_fees": abs(
            sum_total_where_desc_contains(["AWDTransportationFee"])
        ),
        "dealsvouchar_ads": abs(sum_total_where_desc_contains([
            "Cost of Advertising",
            "Coupon Redemption Fee",
            "Deals",
            "Lightning Deal",
            "CouponPerformanceEvent",
            "CouponParticipationEvent",
            "SellerDealComplete",
            "VineCharge",
            "SellerPoweredCoupon",
            "DealParticipationEvent",
            "DealPerformanceEvent",
        ])),
        "platform_management_fees": abs(sum_total_where_desc_contains([
            "PaidServicesCharge", "Subscription",
        ])),
        "fba_disposal": abs(sum_total_where_desc_contains(["FBADisposal"])),
        "other_adjustment": (
            abs(sum_total_where_desc_contains(["FBAStorageFeeAdjustment"]))
            + abs(float(work.loc[unassigned_misc_mask, "total"].sum()))
        ),
        "misc_transaction": misc_transaction_total,
        "lost_total": lost_total,
        "platform_fee_inventory_storage": platform_fee_inventory_storage_total,
        "platformfeenew": platformfeenew_total,
    }


def fetch_previous_period_data(user_id, country, prev_start: date, prev_end: date):
    """
    Return:
      sku_metrics: list (per-SKU metrics)
      prev_totals: {
        quantity, gross_sales, net_sales, profit, asp,
        profit_percentage, platform_fee, advertising_fees, cm2_profit,
        previous_net_reimbursement,
        cogs, amazon_fee, tax_and_credits
      }
      daily_series: list of {date, quantity, net_sales} (optional for chart)
    """

    table_name = construct_prev_table_name(
        user_id=user_id,
        country=country,
        month=prev_start.month,
        year=prev_start.year,
    )
    table_name = _safe_sql_identifier_table(table_name)

    query = text(f"""
        SELECT *
        FROM (
            SELECT
                *,
                NULLIF(NULLIF(date_time, '0'), '')::timestamp AS date_ts
            FROM {table_name}
        ) t
        WHERE date_ts >= :start_ts
          AND date_ts < :end_ts_excl
    """)

    params = {
        "start_ts": datetime.combine(prev_start, datetime.min.time()),
        "end_ts_excl": datetime.combine(prev_end + timedelta(days=1), datetime.min.time()),
    }

    with engine_hist.connect() as conn:
        result = conn.execute(query, params)
        rows = result.fetchall()

        if not rows:
            return [], {
                "quantity": 0.0,
                "return_quantity": 0.0,
                "total_quantity": 0.0,
                "gross_sales": 0.0,
                "refund_sales": 0.0,
                "refund_units_version": 3,
                "net_sales": 0.0,
                "profit": 0.0,
                "asp": 0.0,
                "profit_percentage": 0.0,
                "platform_fee": 0.0,
                "misc_transaction": 0.0,
                "lost_total": 0.0,
                "platform_fee_inventory_storage": 0.0,
                "storage_fee": 0.0,
                "short_term_storage_fee": 0.0,
                "long_term_storage_fee": 0.0,
                "awd_storage_fee": 0.0,
                "platformfeenew": 0.0,
                "advertising_fees": 0.0,
                "cm2_profit": 0.0,
                "promotional_rebates": 0.0,
                "promotional_rebates_percentage": 0.0,
                "previous_net_reimbursement": 0.0,
                "cogs": 0.0,
                "amazon_fees": 0.0,
                "tax_and_credits": 0.0,
            }, []

        df = pd.DataFrame(rows, columns=result.keys())
        if str(country).lower() == "us":
            from app.utils.us_process_utils import annotate_historical_us_return_units
            df = annotate_historical_us_return_units(
                conn, df, user_id, country, calendar.month_name[prev_start.month].lower(), prev_start.year
            )

    sku_metrics, totals, daily = previous_period_metrics_from_df(df, country)
    apply_complete_month_cm2(user_id, country, prev_start, prev_end, totals)
    return sku_metrics, totals, daily


def apply_complete_month_cm2(user_id, country, start, end, totals):
    """Use the persisted P&L CM2 only when the window covers the entire recorded month."""
    if country not in {"uk", "us"} or start.day != 1 or (start.year, start.month) != (end.year, end.month):
        return
    table = f"skuwisemonthly_{int(user_id)}_{country}_{calendar.month_name[start.month].lower()}{start.year}"
    raw_table = _safe_sql_identifier_table(construct_prev_table_name(user_id=user_id, country=country, month=start.month, year=start.year))
    try:
        with engine_hist.connect() as conn:
            if end.day < calendar.monthrange(start.year, start.month)[1]:
                later = conn.execute(text(f"""SELECT EXISTS (SELECT 1 FROM {raw_table}
                    WHERE NULLIF(NULLIF(date_time, '0'), '')::timestamp >= :end_exclusive)"""),
                    {"end_exclusive": datetime.combine(end + timedelta(days=1), datetime.min.time())}).scalar()
                if later:
                    return
            if not conn.execute(text("SELECT to_regclass(:name)"), {"name": f"public.{table}"}).scalar():
                return
            row = conn.execute(text(f'''SELECT * FROM public."{table}"
                WHERE UPPER(TRIM(sku::text)) IN ('TOTAL', 'GRAND_TOTAL')
                   OR LOWER(TRIM(product_name::text)) IN ('total', 'grand total') LIMIT 1''')).mappings().first()
        if not row or row.get("total_cm2_profit") is None:
            return
        # A stale or differently filtered monthly report must not override the window.
        if abs(float(row["net_sales"]) - float(totals["net_sales"])) > 0.02 or float(row["total_quantity"]) != float(totals["total_quantity"]):
            return
        cm2 = float(row["total_cm2_profit"])
        totals.update(cm2_profit=cm2, total_cm2_profit=cm2, monthly_cm2_authoritative=True,
                      profit_percentage=cm2 / totals["net_sales"] * 100 if totals["net_sales"] else 0.0)
    except Exception:
        # Raw-period calculation remains available when a historical report is absent.
        return


def previous_period_metrics_from_df(df: pd.DataFrame, country: str, *, sku_metrics=None, include_daily=True):
    """Finance comparison totals shared by country and Global dashboards."""
    df = df.copy()
    # -------------------------
    # Per-SKU metrics (existing)
    # -------------------------
    if sku_metrics is None:
        sku_metrics = compute_sku_metrics_from_df(df, country=country) or []

    # -------------------------
    # Totals (NOT day-wise)
    # -------------------------
    # quantity means gross sold units only. Do not include refund/return rows.
    for col in ["type", "transaction_type", "description"]:
        if col not in df.columns:
            df[col] = ""

    type_normalized = (
        df["type"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.lower()
    )

    # Preserve gross Shipment units separately; the KPI uses net units.
    # Reimbursement/other rows must not contribute to sold or returned units.
    shipment_mask = type_normalized.eq("shipment")
    refund_mask = type_normalized.eq("refund")

    raw_quantity = safe_num(df.get("quantity", 0.0)).abs()
    sales_quantity = raw_quantity.where(shipment_mask, 0.0)
    return_quantity = raw_quantity.where(refund_mask, 0.0)
    if "__historical_return_quantity" in df.columns:
        return_quantity = safe_num(df["__historical_return_quantity"]).where(refund_mask, 0.0)

    quantity_total = float(sales_quantity.sum())
    total_quantity = quantity_total - float(return_quantity.sum())

    # Build series (your existing logic)
    ps   = safe_num(df.get("product_sales", 0.0))
    pst  = safe_num(df.get("product_sales_tax", 0.0))
    pc   = safe_num(df.get("postage_credits", 0.0))
    gwc  = safe_num(df.get("gift_wrap_credits", 0.0))
    sct  = safe_num(df.get("shipping_credits_tax", 0.0))
    gwt  = safe_num(df.get("giftwrap_credits_tax", 0.0))
    pr   = safe_num(df.get("promotional_rebates", 0.0))
    prt  = safe_num(df.get("promotional_rebates_tax", 0.0))

    mft  = safe_num(df.get("marketplace_facilitator_tax", 0.0))  # ✅ for tax_and_credits

    # Match the historical P&L: gross sales exclude refund rows entirely.
    # Otherwise negative refund sales are deducted here and again in net sales.
    gross_sales_total = float(ps.loc[~refund_mask].sum())

    # Refund sales use the same refund/return mask created above.
    refund_sales_total = float(ps.loc[refund_mask].abs().sum())

    promotional_rebates_total = float(pr.sum())
    net_sales_total = (
        gross_sales_total
        - refund_sales_total
        - abs(promotional_rebates_total)
    )
    promotional_rebates_percentage = (
        promotional_rebates_total / net_sales_total * 100.0
    ) if net_sales_total else 0.0

    # Profit total from sku_metrics (keeps your current logic)
    profit_total = sum(float(x.get("profit", 0.0) or 0.0) for x in sku_metrics)

    asp = (net_sales_total / total_quantity) if total_quantity else 0.0

    # Keep the total aligned with the same per-SKU COGS calculation exposed by the API.
    cogs_total = sum(float(row.get("cogs", 0.0) or 0.0) for row in sku_metrics)

    # -------------------------
    # ✅ NEW: Amazon fee (selling_fees + fba_fees) with signs preserved
    # -------------------------
    selling_fees_total = float(safe_num(df.get("selling_fees", 0.0)).sum())
    fba_fees_total = float(safe_num(df.get("fba_fees", 0.0)).sum())
    amazon_fee_total = abs(selling_fees_total) + abs(fba_fees_total)  # keeps negatives

    # -------------------------
    # ✅ NEW: Tax and credits (your exact definition)
    # -------------------------
    postage_credits_total = float(pc.sum())
    gift_wrap_credits_total = float(gwc.sum())
    product_sales_tax_total = float(pst.sum())
    shipping_credits_tax_total = float(sct.sum())
    promotional_rebates_tax_total = float(prt.sum())
    marketplace_facilitator_tax_total = float(mft.sum())

    tax_and_credits_total = (
        postage_credits_total
        + gift_wrap_credits_total
        + product_sales_tax_total
        + shipping_credits_tax_total
        + promotional_rebates_tax_total
        + marketplace_facilitator_tax_total
    )

    # -------------------------
    # Platform + Advertising totals (existing)
    # -------------------------
    for col, default in [
        ("description", ""),
        ("total", 0.0),
        ("platform_fees", 0.0),
        ("advertising_cost", 0.0),
    ]:
        if col not in df.columns:
            df[col] = default

    platform_fee_total = 0.0
    advertising_fee_total = 0.0

    if not df.empty:
        platform_fee_total, _, _ = uk_platform_fee(df, country=country, want_breakdown=False)
        advertising_fee_total, _, _ = uk_advertising(df, country=country, want_breakdown=False)

    platform_fee_total = float(platform_fee_total or 0.0)
    advertising_fee_total = float(advertising_fee_total or 0.0)

    # Preserve the total-only components used to explain Other Transactions.
    # Older previous-period raw tables do not have these derived columns, so
    # classify the raw transactions with the same buckets used by current MTD.
    def sum_first_available(*column_names):
        for column_name in column_names:
            if column_name in df.columns:
                return float(safe_num(df[column_name]).sum())
        return 0.0

    classified_other_components = _extract_other_component_totals_from_transactions(df)

    def component_total(key, *column_names):
        explicit_total = sum_first_available(*column_names)
        return explicit_total if explicit_total != 0 else classified_other_components[key]

    misc_transaction_total = component_total(
        "misc_transaction",
        "misc_transaction",
        "misc_transactions",
    )
    lost_total = component_total("lost_total", "lost_total")
    inventory_storage_fee_total = component_total(
        "platform_fee_inventory_storage",
        "platform_fee_inventory_storage",
        "platform_storage_fee",
    )
    subscription_fee_total = component_total(
        "platformfeenew",
        "platformfeenew",
        "platform_fee_new",
    )

    if str(country).lower() == "us":
        # Same account-level cost blocks as the historical P&L, not a generic
        # platform-fee bucket that omits shipping/storage or repeats other fees.
        cm2_profit = (float(profit_total) - abs(advertising_fee_total)
                      - abs(component_total("shipping_charges", "shipping_charges"))
                      - abs(component_total("storage_fee", "storage_fee"))
                      + abs(lost_total) - abs(component_total("fba_disposal", "fba_disposal"))
                      - abs(component_total("platform_management_fees", "platform_management_fees"))
                      + component_total("other_adjustment", "other_adjustment"))
    else:
        signed_platform = (-abs(component_total("storage_fee", "storage_fee"))
                           - abs(component_total("fba_disposal", "fba_disposal"))
                           + abs(lost_total) + abs(misc_transaction_total) - abs(subscription_fee_total))
        cm2_profit = float(profit_total) - abs(advertising_fee_total) + signed_platform
    profit_percentage = (cm2_profit / net_sales_total * 100) if net_sales_total else 0.0

    previous_net_reimbursement = compute_net_reimbursement_from_df(df)
    debt_and_disbursement = compute_debt_payment_disbursement_from_df(df)

    prev_totals = {
        **{
            key: round(component_total(key, key), 2)
            for key in (
                "storage_fee", "shipping_charges", "platform_management_fees",
                "fba_disposal", "other_adjustment",
                "short_term_storage_fee", "long_term_storage_fee", "awd_storage_fee", "shipment_fees",
                "placement_fee", "customs_fee", "dealsvouchar_ads",
            )
        },
        **debt_and_disbursement,
        "quantity": round(quantity_total, 2),
        "return_quantity": round(float(return_quantity.sum()), 2),
        "total_quantity": round(total_quantity, 2),
        "gross_sales": round(gross_sales_total, 2),
        "refund_sales": round(refund_sales_total, 2),
        "refund_units_version": 3,
        "net_sales": round(net_sales_total, 2),
        "profit": round(profit_total, 2),
        "asp": round(asp, 2),

        "platform_fee": round(platform_fee_total, 2),
        "misc_transaction": round(misc_transaction_total, 2),
        "lost_total": round(lost_total, 2),
        "platform_fee_inventory_storage": round(inventory_storage_fee_total, 2),
        "platformfeenew": round(subscription_fee_total, 2),
        "platform_fee_new": round(subscription_fee_total, 2),
        "advertising_fees": round(advertising_fee_total, 2),
        "cm2_profit": round(cm2_profit, 2),
        "total_cm2_profit": round(cm2_profit, 2),
        "profit_percentage": round(profit_percentage, 2),
        "promotional_rebates": round(promotional_rebates_total, 2),
        "promotional_rebates_percentage": round(promotional_rebates_percentage, 2),

        "previous_net_reimbursement": round(previous_net_reimbursement, 2),

        # ✅ NEW fields
        "cogs": round(cogs_total, 2),
        "amazon_fees": round(amazon_fee_total, 2),
        "tax_and_credits": round(tax_and_credits_total, 2),
    }

    # -------------------------
    # Optional daily series
    # -------------------------
    daily_series = []
    date_col = "date_ts" if "date_ts" in df.columns else ("date_time" if "date_time" in df.columns else None)

    if date_col and include_daily:
        tmp = df.copy()
        tmp["date_only"] = pd.to_datetime(tmp[date_col], errors="coerce").dt.date

        tmp["quantity"] = safe_num(tmp.get("quantity", 0.0)).abs()
        tmp["product_sales"] = safe_num(tmp.get("product_sales", 0.0))
        tmp["promotional_rebates"] = safe_num(tmp.get("promotional_rebates", 0.0))
        for col in ["type", "transaction_type", "description"]:
            if col not in tmp.columns:
                tmp[col] = ""
        tmp_type_normalized = (
            tmp["type"]
            .fillna("")
            .astype(str)
            .str.strip()
            .str.lower()
        )
        tmp_refund_mask = tmp_type_normalized.eq("refund")
        tmp_shipment_mask = tmp_type_normalized.eq("shipment")
        tmp["sales_quantity"] = tmp["quantity"].where(tmp_shipment_mask, 0.0)
        tmp["return_quantity"] = tmp["quantity"].where(tmp_refund_mask, 0.0)
        if "__historical_return_quantity" in tmp.columns:
            tmp["return_quantity"] = safe_num(tmp["__historical_return_quantity"]).where(tmp_refund_mask, 0.0)
        tmp["net_quantity"] = tmp["sales_quantity"] - tmp["return_quantity"]
        tmp["refund_sales"] = tmp["product_sales"].where(tmp_refund_mask, 0.0).abs()
        tmp["gross_sales"] = tmp["product_sales"].where(~tmp_refund_mask, 0.0)
        # Keep promotion reversals signed so daily sales reconcile to the
        # period-wide absolute promotion deduction above.
        promotion_direction = 1 if promotional_rebates_total >= 0 else -1
        tmp["net_sales"] = (
            tmp["gross_sales"]
            - tmp["refund_sales"]
            - tmp["promotional_rebates"] * promotion_direction
        )

        g = tmp.groupby("date_only", as_index=False).agg(
            quantity=("net_quantity", "sum"),
            net_sales=("net_sales", "sum"),
        )

        for d, qd, ns in zip(g["date_only"], g["quantity"], g["net_sales"]):
            if pd.isna(d):
                continue
            daily_series.append({
                "date": d.isoformat(),
                "quantity": float(qd),
                "net_sales": float(ns),
            })

    return sku_metrics, prev_totals, daily_series


def get_previous_month_mtd_payload(
    user_id: int,
    country: str,
    now_utc: datetime,
    *,
    as_of=None,
    start_day=None,
    end_day=None,
) -> dict:
    # Compare against the same selected day window used by the dashboard.
    # Without this, a dashboard capped at its latest available day (for example
    # Nov 1–20) was compared with the calendar MTD window (Oct 1–24).
    if as_of:
        try:
            anchor_day = datetime.strptime(str(as_of), "%Y-%m-%d").date()
        except (TypeError, ValueError):
            anchor_day = now_utc.date()
    else:
        anchor_day = now_utc.date()

    if start_day is not None or end_day is not None:
        prev_year = anchor_day.year - 1 if anchor_day.month == 1 else anchor_day.year
        prev_month = 12 if anchor_day.month == 1 else anchor_day.month - 1
        last_prev_day = calendar.monthrange(prev_year, prev_month)[1]
        selected_start = max(1, min(int(start_day or 1), last_prev_day))
        selected_end = max(selected_start, min(int(end_day or anchor_day.day), last_prev_day))
        prev_start = date(prev_year, prev_month, selected_start)
        prev_end = date(prev_year, prev_month, selected_end)
    else:
        prev_start, prev_end = previous_month_mtd_range(
            datetime.combine(anchor_day, datetime.min.time(), tzinfo=timezone.utc)
        )

    sku_metrics, prev_totals, _daily_series = fetch_previous_period_data(
        user_id=user_id,
        country=country,
        prev_start=prev_start,
        prev_end=prev_end,
    )

    # ✅ Full previous month range (ONLY for reimbursement)
    full_start, full_end = previous_month_full_range(now_utc)
    full_month_reimbursement = fetch_net_reimbursement_for_period(
        user_id=user_id,
        country=country,
        start_d=full_start,
        end_d=full_end,
    )

    # ✅ override only this field
    prev_totals["previous_net_reimbursement"] = round(full_month_reimbursement, 2)

    return {
        "prev_start": prev_start.isoformat(),
        "prev_end": prev_end.isoformat(),
        "reimbursement_start": full_start.isoformat(),
        "reimbursement_end": full_end.isoformat(),
        "totals": prev_totals,
        "sku_metrics": sku_metrics,
    }


def compute_net_reimbursement_from_df(df: pd.DataFrame) -> float:
    """
    Net reimbursement = sum(Transfer/Disbursement totals) - abs(sum(DebtRecovery totals))
    Adjust if your DebtRecovery totals are already negative (then abs() is still safe).
    """
    if df is None or df.empty:
        return 0.0

    tmp = df.copy()

    # ensure cols exist
    for col, default in [("type", ""), ("description", ""), ("total", 0.0)]:
        if col not in tmp.columns:
            tmp[col] = default

    t = tmp["type"].astype(str).str.strip().str.lower()
    d = tmp["description"].astype(str).str.strip().str.lower()
    tot = safe_num(tmp["total"])

    disb = float(tot[(t == "transfer") & (d == "disbursement")].sum())

    # If you only want DebtRecovery/DebtPayment specifically, add (d=="debtpayment") too
    debt = float(tot[t == "debtrecovery"].sum())

    net = disb - abs(debt)
    return float(net or 0.0)

def compute_debt_payment_disbursement_from_df(df: pd.DataFrame) -> dict:
    """
    Separate TOTAL-only values:
    debt_payment = abs(sum total where description = DebtPayment)
    disbursement = abs(sum total where description = Disbursement)
    """
    if df is None or df.empty:
        return {
            "debt_payment": 0.0,
            "disbursement": 0.0,
        }

    tmp = df.copy()

    for col, default in [("type", ""), ("description", ""), ("total", 0.0)]:
        if col not in tmp.columns:
            tmp[col] = default

    t = tmp["type"].astype(str).str.strip().str.lower()
    d = tmp["description"].astype(str).str.strip().str.lower()
    total = safe_num(tmp["total"])

    debt_payment = float(
        total[
            (d == "debtpayment")
            | ((t == "debtrecovery") & (d == "debtpayment"))
        ].sum()
    )

    disbursement = float(
        total[
            (d == "disbursement")
            | ((t == "transfer") & (d == "disbursement"))
        ].sum()
    )

    return {
        "debt_payment": abs(debt_payment),
        "disbursement": abs(disbursement),
    }

def previous_month_full_range(now_utc: datetime) -> tuple[date, date]:
    # previous month/year
    if now_utc.month == 1:
        py, pm = now_utc.year - 1, 12
    else:
        py, pm = now_utc.year, now_utc.month - 1

    start = date(py, pm, 1)
    end = date(py, pm, calendar.monthrange(py, pm)[1])
    return start, end

def fetch_net_reimbursement_for_period(user_id, country, start_d: date, end_d: date) -> float:
    table_name = construct_prev_table_name(
        user_id=user_id,
        country=country,
        month=start_d.month,
        year=start_d.year,
    )
    table_name = _safe_sql_identifier_table(table_name)

    query = text(f"""
        SELECT type, description, total
        FROM (
            SELECT
                type,
                description,
                total,
                NULLIF(NULLIF(date_time, '0'), '')::timestamp AS date_ts
            FROM {table_name}
        ) t
        WHERE date_ts >= :start_ts
        AND date_ts < :end_ts_excl
    """)


    params = {
        "start_ts": datetime.combine(start_d, datetime.min.time()),
        "end_ts_excl": datetime.combine(end_d + timedelta(days=1), datetime.min.time()),
    }

    with engine_hist.connect() as conn:
        result = conn.execute(query, params)
        rows = result.fetchall()
        if not rows:
            return 0.0
        df = pd.DataFrame(rows, columns=result.keys())

    return float(compute_net_reimbursement_from_df(df) or 0.0)
