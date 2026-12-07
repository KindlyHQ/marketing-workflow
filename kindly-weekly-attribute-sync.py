#!/usr/bin/env python3
"""
Weekly Email Attribute Sync for Kindly (v2.4)
Supabase epos_sales_staging -> calculate metrics -> Supabase (original fields) -> Brevo (by email)
Run every Sunday.

v2.4: sales read from epos_sales_staging (already loaded, both stores) instead of
      fetching EPOS every run. No EPOS call, no EPOS parsing.
v2.3: Brevo matched by EMAIL (identifierType=email_id); no-email and not-in-Brevo
      customers skipped and counted; parallel Brevo writes with retry; failures exit red.
"""

import os
import re
import time
import logging
from collections import defaultdict, Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional, Tuple
from urllib.parse import quote
from zoneinfo import ZoneInfo

import requests
from google.oauth2 import service_account
from googleapiclient.discovery import build

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# ======================
# CONFIGURATION
# ======================

AUTOMATION_PROJECT_ID = "auzygauiqkcueetajysq"
SUPABASE_URL = os.getenv("SUPABASE_URL", f"https://{AUTOMATION_PROJECT_ID}.supabase.co")
SUPABASE_SERVICE_ROLE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY")

BREVO_API_KEY = os.getenv("BREVO_API_KEY")
BREVO_API_URL = "https://api.brevo.com/v3"
BREVO_WORKERS = 5
BREVO_MAX_RETRIES = 3

# Live company-wide plastic figure (Kindly TV Display Master, Dashboard tab, cell B2)
PLASTIC_SHEET_ID = "1tx9ZHbIi5koE_sCauoxaqguhFeKebaEgsFUK-uTwpVA"
PLASTIC_SHEET_RANGE = "Dashboard!B2"
GOOGLE_SERVICE_ACCOUNT_FILE = os.getenv("GOOGLE_SERVICE_ACCOUNT_FILE", "service-account.json")

# Sales window read from staging. Staging starts 28 Nov 2025, so tenure is capped by that.
DAYS_BACK = 400
STAGING_PAGE = 1000

LONDON = ZoneInfo("Europe/London")

# ASSUMPTION: loyalty tier thresholds on annual spend (GBP). Confirm before go-live.
TIER_GOLD = 300.0
TIER_SILVER = 150.0

REFILL_KEYWORDS = ("refill", "loose")
FRESH_KEYWORDS = ("fresh", "produce")

# Only these fields are written to Supabase. Add columns in Supabase before adding more.
SUPABASE_FIELDS = [
    "weekly_visits", "annual_visits", "weekly_spend", "annual_spend", "aov",
    "preferred_day", "top_product_1", "top_product_2", "top_product_3",
    "refill_pct", "trend", "calculated_at",
]

BREVO_METRIC_MAPPING = {
    "weekly_visits": "WEEKLY_VISITS",
    "annual_visits": "ANNUAL_VISITS",
    "weekly_spend": "WEEKLY_SPEND",
    "annual_spend": "ANNUAL_SPEND",
    "aov": "AOV",
    "preferred_day": "PREFERRED_DAY",
    "top_product_1": "TOP_PRODUCT_1",
    "top_product_2": "TOP_PRODUCT_2",
    "top_product_3": "TOP_PRODUCT_3",
    "refill_pct": "REFILL_PCT",
    "trend": "TREND",
}

# ======================
# 0. LIVE COMPANY PLASTIC FIGURE
# ======================

def get_company_plastic_units() -> int:
    creds = service_account.Credentials.from_service_account_file(
        GOOGLE_SERVICE_ACCOUNT_FILE,
        scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"],
    )
    service = build("sheets", "v4", credentials=creds, cache_discovery=False)
    result = service.spreadsheets().values().get(
        spreadsheetId=PLASTIC_SHEET_ID,
        range=PLASTIC_SHEET_RANGE,
        valueRenderOption="UNFORMATTED_VALUE",
    ).execute()
    raw = result["values"][0][0]
    return int(round(float(raw)))

# ======================
# 1. READ SALES FROM STAGING
# ======================

def _parse_sold_at(value: str) -> datetime:
    """Supabase returns e.g. 2026-12-05T18:58:25.553+00:00 (or +00). Return naive London time."""
    s = value
    if re.search(r"[+-]\d{2}$", s):
        s += ":00"
    dt = datetime.fromisoformat(s)
    return dt.astimezone(LONDON).replace(tzinfo=None)


def fetch_staging_sales(since: datetime) -> Dict[str, List[Dict]]:
    """Read sales from epos_sales_staging since the given date, grouped by customer_id."""
    headers = {
        "apikey": SUPABASE_SERVICE_ROLE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
    }
    since_utc = since.replace(tzinfo=LONDON).isoformat()
    customer_txns: Dict[str, List[Dict]] = defaultdict(list)
    offset = 0
    rows_read = 0
    while True:
        response = requests.get(
            f"{SUPABASE_URL}/rest/v1/epos_sales_staging",
            params={
                "select": "id,customer_id,sold_at,amount,product,category",
                "customer_id": "not.is.null",
                "sold_at": f"gte.{since_utc}",
                "order": "id",
                "limit": STAGING_PAGE,
                "offset": offset,
            },
            headers=headers,
            timeout=60,
        )
        if response.status_code != 200:
            raise RuntimeError(f"Staging read failed: {response.status_code} {response.text[:200]}")
        rows = response.json()
        for row in rows:
            try:
                customer_txns[str(row["customer_id"])].append({
                    "date": _parse_sold_at(row["sold_at"]),
                    "amount": float(row["amount"] or 0),
                    "product": row.get("product") or "",
                    "category": row.get("category") or "",
                })
            except Exception as e:
                logger.error(f"Could not read staging row {row.get('id')}: {e}")
        rows_read += len(rows)
        if len(rows) < STAGING_PAGE:
            break
        offset += STAGING_PAGE
    logger.info(f"Read {rows_read} sales rows from staging for {len(customer_txns)} customers")
    return customer_txns

# ======================
# 2. CALCULATE METRICS
# ======================

def _is_refill(category: str) -> bool:
    return any(k in category.lower() for k in REFILL_KEYWORDS)


def _is_fresh(category: str) -> bool:
    return any(k in category.lower() for k in FRESH_KEYWORDS)


def _loyalty_tier(annual_spend: float) -> Optional[str]:
    if annual_spend >= TIER_GOLD:
        return "Gold"
    if annual_spend >= TIER_SILVER:
        return "Silver"
    if annual_spend > 0:
        return "Bronze"
    return None


def calculate_metrics(txns: List[Dict], now: datetime) -> Dict[str, Any]:
    week_start = now - timedelta(days=now.weekday())
    year_ago = now - timedelta(days=365)
    ninety_ago = now - timedelta(days=90)
    month_ago = now - timedelta(days=30)
    two_months_ago = now - timedelta(days=60)

    annual = [t for t in txns if t["date"] >= year_ago]
    tx90 = [t for t in txns if t["date"] >= ninety_ago]
    all_dates = [t["date"] for t in txns]

    m: Dict[str, Any] = {"calculated_at": now.isoformat()}

    m["weekly_visits"] = len({t["date"].date() for t in txns if t["date"] >= week_start})
    m["annual_visits"] = len({t["date"].date() for t in annual})
    m["weekly_spend"] = round(sum(t["amount"] for t in txns if t["date"] >= week_start), 2)
    m["annual_spend"] = round(sum(t["amount"] for t in annual), 2)

    days90 = len({t["date"].date() for t in tx90})
    m["aov"] = round(sum(t["amount"] for t in tx90) / days90, 2) if days90 else 0.0
    m["preferred_day"] = Counter(t["date"].strftime("%A") for t in tx90).most_common(1)[0][0] if tx90 else None

    spend_by_product = defaultdict(float)
    for t in tx90:
        if t["product"]:
            spend_by_product[t["product"]] += t["amount"]
    top_products = [p for p, _ in sorted(spend_by_product.items(), key=lambda x: x[1], reverse=True)[:3]]
    for i in range(3):
        m[f"top_product_{i+1}"] = top_products[i] if i < len(top_products) else None

    total90 = sum(t["amount"] for t in tx90)
    refill90 = sum(t["amount"] for t in tx90 if _is_refill(t["category"]))
    m["refill_pct"] = round(refill90 / total90 * 100, 1) if total90 > 0 else 0.0

    last30 = len({t["date"].date() for t in txns if month_ago <= t["date"] < now})
    prev30 = len({t["date"].date() for t in txns if two_months_ago <= t["date"] < month_ago})
    if last30 > prev30:
        m["trend"] = "increasing"
    elif last30 < prev30 and prev30 > 0:
        m["trend"] = "decreasing"
    else:
        m["trend"] = "stable"

    m["tenure_months"] = int((now - min(all_dates)).days // 30) if all_dates else None
    m["days_since_last_purchase"] = (now - max(all_dates)).days if all_dates else None

    if annual:
        m["refill_adoption_score"] = round(sum(1 for t in annual if _is_refill(t["category"])) / len(annual) * 100, 1)
        m["plastic_units_diverted"] = sum(1 for t in annual if _is_refill(t["category"]) or _is_fresh(t["category"]))
    else:
        m["refill_adoption_score"] = None
        m["plastic_units_diverted"] = 0

    cat_spend = defaultdict(float)
    for t in annual:
        if t["category"]:
            cat_spend[t["category"]] += t["amount"]
    m["category_affinity_1"] = max(cat_spend.items(), key=lambda x: x[1])[0] if cat_spend else None

    m["loyalty_tier"] = _loyalty_tier(m["annual_spend"])
    return m

# ======================
# 3. DISPLAY LINES (with fallbacks)
# ======================

def _plural(n: int, word: str) -> str:
    return f"{n} {word}" + ("" if n == 1 else "s")


def build_display_lines(m: Dict[str, Any], company_plastic: int) -> Dict[str, str]:
    lines: Dict[str, str] = {}

    tenure = m.get("tenure_months")
    lines["TENURE_LINE"] = (
        f"You've been with us for {_plural(tenure, 'month')}."
        if tenure and tenure >= 1
        else "You've been with us for a long time."
    )

    days = m.get("days_since_last_purchase")
    lines["LAST_PURCHASE_LINE"] = (
        f"Your last visit was {_plural(days, 'day')} ago."
        if days and days >= 1
        else ""
    )

    picks = [p for p in (m.get("top_product_1"), m.get("top_product_2"), m.get("top_product_3")) if p]
    if len(picks) == 3:
        lines["PICKS_LINE"] = f"You might like {picks[0]}, {picks[1]} or {picks[2]}."
    elif len(picks) == 2:
        lines["PICKS_LINE"] = f"You might like {picks[0]} or {picks[1]}."
    elif len(picks) == 1:
        lines["PICKS_LINE"] = f"You might like {picks[0]}."
    else:
        lines["PICKS_LINE"] = "Take a look at this week's picks in store."

    cat = m.get("category_affinity_1")
    lines["CATEGORY_LINE"] = f"Our {cat.lower()} range is well stocked this week." if cat else ""

    day = m.get("preferred_day")
    lines["DAY_LINE"] = f"Your usual day with us is {day}." if day else ""

    spend = m.get("annual_spend") or 0
    lines["SPEND_LINE"] = (
        f"You've spent £{spend:,.0f} with us in the past year."
        if spend >= 1
        else "Thank you for shopping with us this year."
    )

    refill = m.get("refill_adoption_score")
    lines["REFILL_LINE"] = (
        f"Refills make up {refill:.0f}% of your shopping with us."
        if refill and refill >= 1
        else "Every refill counts."
    )

    plastic = m.get("plastic_units_diverted") or 0
    lines["PLASTIC_LINE"] = (
        f"You've kept {plastic:,} single-use plastic items out of the waste system."
        if plastic >= 1
        else "Every refill helps keep plastic out of the waste system."
    )

    lines["COMPANY_PLASTIC_LINE"] = (
        f"Together, our shoppers have kept {company_plastic:,} single-use plastic items out of the waste system."
        if company_plastic >= 1
        else ""
    )

    tier = m.get("loyalty_tier")
    lines["LOYALTY_LINE"] = (
        f"As a {tier} member, you get exclusive offers."
        if tier
        else "As one of our loyal customers, you get exclusive offers."
    )

    return lines

# ======================
# 4. EMAIL LOOKUP (customer_id -> email) FROM SUPABASE
# ======================

def fetch_customer_emails() -> Dict[str, str]:
    headers = {
        "apikey": SUPABASE_SERVICE_ROLE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
    }
    page = 1000
    offset = 0
    emails: Dict[str, str] = {}
    while True:
        response = requests.get(
            f"{SUPABASE_URL}/rest/v1/epos_customer_contacts",
            params={
                "select": "customer_id,email_norm",
                "email_norm": "not.is.null",
                "order": "customer_id",
                "limit": page,
                "offset": offset,
            },
            headers=headers,
            timeout=60,
        )
        if response.status_code != 200:
            raise RuntimeError(f"Email lookup failed: {response.status_code} {response.text[:200]}")
        rows = response.json()
        for row in rows:
            if row.get("email_norm"):
                emails[str(row["customer_id"])] = row["email_norm"]
        if len(rows) < page:
            break
        offset += page
    logger.info(f"Loaded {len(emails)} customer emails")
    return emails

# ======================
# 5. STORE IN SUPABASE
# ======================

def upsert_attributes_to_supabase(metrics: Dict[str, Dict[str, Any]]) -> bool:
    headers = {
        "apikey": SUPABASE_SERVICE_ROLE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates",
    }
    rows = [
        {"customer_id": cid, **{k: m.get(k) for k in SUPABASE_FIELDS}}
        for cid, m in metrics.items()
    ]
    if not rows:
        logger.warning("No attributes to upsert")
        return False
    try:
        logger.info(f"Upserting {len(rows)} customer attributes to Supabase")
        response = requests.post(
            f"{SUPABASE_URL}/rest/v1/customer_calculated_attributes",
            json=rows,
            headers=headers,
            params={"on_conflict": "customer_id"},
            timeout=60,
        )
        if response.status_code in (200, 201):
            return True
        logger.error(f"Supabase error: {response.status_code} - {response.text}")
        return False
    except Exception as e:
        logger.error(f"Error upserting to Supabase: {str(e)}")
        return False

# ======================
# 6. PUSH TO BREVO (by email, parallel)
# ======================

def _brevo_update(email: str, attrs: Dict[str, Any]) -> Tuple[str, str]:
    headers = {"api-key": BREVO_API_KEY, "Content-Type": "application/json", "Accept": "application/json"}
    url = f"{BREVO_API_URL}/contacts/{quote(email, safe='@.+-_')}"
    last = ""
    for attempt in range(BREVO_MAX_RETRIES):
        try:
            r = requests.put(
                url,
                params={"identifierType": "email_id"},
                json={"attributes": attrs},
                headers=headers,
                timeout=30,
            )
        except requests.RequestException as e:
            last = str(e)
            time.sleep(2 ** attempt)
            continue
        if r.status_code in (200, 204):
            return "ok", ""
        if r.status_code == 404:
            return "not_in_brevo", ""
        last = f"{r.status_code} {r.text[:200]}"
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        break
    return "failed", last


def push_attributes_to_brevo(metrics: Dict[str, Dict[str, Any]], emails: Dict[str, str], company_plastic: int) -> Tuple[int, int, int, int]:
    """Returns (updated, not_in_brevo, failed, no_email)."""
    jobs: List[Tuple[str, Dict[str, Any]]] = []
    no_email = 0
    for customer_id, m in metrics.items():
        email = emails.get(customer_id)
        if not email:
            no_email += 1
            continue
        attrs: Dict[str, Any] = {}
        for our_field, brevo_field in BREVO_METRIC_MAPPING.items():
            value = m.get(our_field)
            if value is not None:
                attrs[brevo_field] = str(value)
        attrs.update(build_display_lines(m, company_plastic))
        jobs.append((email, attrs))

    updated = not_in_brevo = failed = 0
    with ThreadPoolExecutor(max_workers=BREVO_WORKERS) as pool:
        results = list(pool.map(lambda job: _brevo_update(job[0], job[1]), jobs))
    for (email, _), (result, detail) in zip(jobs, results):
        if result == "ok":
            updated += 1
        elif result == "not_in_brevo":
            not_in_brevo += 1
        else:
            failed += 1
            logger.error(f"Brevo update failed for {email}: {detail}")

    logger.info(
        f"Brevo push complete: {updated} updated, {not_in_brevo} not in Brevo (skipped), "
        f"{no_email} with no email (skipped), {failed} failed"
    )
    return updated, not_in_brevo, failed, no_email

# ======================
# 7. MAIN
# ======================

def main() -> bool:
    logger.info("Starting weekly email attribute sync (v2.4)")

    if not all([SUPABASE_SERVICE_ROLE_KEY, BREVO_API_KEY]):
        logger.error("Missing required environment variables (SUPABASE_SERVICE_ROLE_KEY, BREVO_API_KEY)")
        return False

    try:
        now = datetime.now(LONDON).replace(tzinfo=None)

        logger.info("Step 1: Reading sales from staging...")
        customer_txns = fetch_staging_sales(since=now - timedelta(days=DAYS_BACK))
        if not customer_txns:
            logger.error("No sales read from staging")
            return False

        logger.info("Step 2: Calculating metrics...")
        metrics = {cid: calculate_metrics(txns, now) for cid, txns in customer_txns.items() if txns}
        if not metrics:
            logger.error("No metrics calculated")
            return False
        logger.info(f"Calculated metrics for {len(metrics)} customers")

        logger.info("Step 3: Storing attributes in Supabase...")
        if not upsert_attributes_to_supabase(metrics):
            logger.error("Failed to upsert to Supabase")
            return False

        logger.info("Step 4: Loading customer emails...")
        emails = fetch_customer_emails()

        try:
            company_plastic = get_company_plastic_units()
            logger.info(f"Live company plastic figure: {company_plastic:,}")
        except Exception as e:
            logger.error(f"Could not read plastic figure from sheet, stopping before Brevo push: {e}")
            return False

        logger.info("Step 5: Pushing attributes and display lines to Brevo (by email)...")
        updated, not_in_brevo, failed, no_email = push_attributes_to_brevo(metrics, emails, company_plastic)

        if failed > 0:
            logger.error(f"Sync finished with {failed} Brevo failures. See errors above.")
            return False

        logger.info(f"Sync completed: {updated} updated, {not_in_brevo} not in Brevo, {no_email} no email")
        return True

    except Exception as e:
        logger.error(f"Fatal error during sync: {str(e)}")
        return False


if __name__ == "__main__":
    raise SystemExit(0 if main() else 1)
