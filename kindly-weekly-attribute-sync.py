#!/usr/bin/env python3
"""
Weekly Email Attribute Sync for Kindly
Fetches EPOS data via Edge Functions → Calculates attributes → Stores in Supabase → Pushes to Brevo
Run every Sunday 10 AM UTC
"""

import os
import json
import requests
from datetime import datetime, timedelta
from typing import List, Dict, Any
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# ======================
# CONFIGURATION
# ======================

# Supabase
SUPABASE_URL = os.getenv("SUPABASE_URL", "https://auzygauiqkcueetajysq.supabase.co")
SUPABASE_ANON_KEY = os.getenv("SUPABASE_ANON_KEY")
SUPABASE_SERVICE_ROLE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY")

# Edge Functions (in automation project)
AUTOMATION_PROJECT_ID = "auzygauiqkcueetajysq"
EPOS_DAILY_SALES_URL = f"https://{AUTOMATION_PROJECT_ID}.supabase.co/functions/v1/epos-daily-sales"
EXPORT_SALES_URL = f"https://{AUTOMATION_PROJECT_ID}.supabase.co/functions/v1/export-sales"

# Brevo
BREVO_API_KEY = os.getenv("BREVO_API_KEY")
BREVO_API_URL = "https://api.brevo.com/v3"

# Store locations
LOCATIONS = {
    "York Place": "50898",
    "Dyke Road": "26537",
}

# ======================
# 1. FETCH EPOS DATA
# ======================

def fetch_epos_bookkeeping_data(location_id: str, from_date: str, to_date: str, service_role_key: str) -> List[Dict]:
    """
    Fetch raw BookKeeping data from EPOS via edge function.
    Edge function authenticates to EPOS using stored secrets.

    Args:
        location_id: EPOS LocationID
        from_date: Start date (format: YYYY-MM-DD)
        to_date: End date (format: YYYY-MM-DD)
        service_role_key: Supabase service role key for edge function auth

    Returns:
        List of transaction records
    """
    params = {
        "report": "Reports/BookkeepingReport",
        "location": location_id,
        "from": from_date,
        "to": to_date,
    }

    headers = {
        "Authorization": f"Bearer {service_role_key}",
        "Content-Type": "application/json",
    }

    try:
        logger.info(f"Fetching EPOS data for location {location_id} from {from_date} to {to_date}")
        response = requests.get(EPOS_DAILY_SALES_URL, params=params, headers=headers, timeout=30)
        response.raise_for_status()

        data = response.json()
        logger.info(f"Fetched {len(data)} EPOS records")
        return data
    except Exception as e:
        logger.error(f"Error fetching EPOS data: {str(e)}")
        raise

def fetch_all_epos_data(service_role_key: str, days_back: int = 90) -> List[Dict]:
    """
    Fetch EPOS data for all locations and date range.

    Args:
        service_role_key: Supabase service role key
        days_back: Number of days to fetch (default 90)

    Returns:
        Combined list of all transactions
    """
    to_date = datetime.now().strftime("%Y-%m-%d")
    from_date = (datetime.now() - timedelta(days=days_back)).strftime("%Y-%m-%d")

    all_data = []
    for location_name, location_id in LOCATIONS.items():
        try:
            data = fetch_epos_bookkeeping_data(location_id, from_date, to_date, service_role_key)
            all_data.extend(data)
        except Exception as e:
            logger.warning(f"Failed to fetch data for {location_name}: {str(e)}")
            continue

    return all_data

# ======================
# 2. CALCULATE ATTRIBUTES
# ======================

def calculate_attributes(epos_data: List[Dict]) -> Dict[str, Dict[str, Any]]:
    """
    Calculate email personalization attributes from EPOS data.

    Returns:
        Dict mapping customer_id -> attributes
    """
    from collections import defaultdict

    attributes = defaultdict(lambda: {
        "weekly_visits": 0,
        "annual_visits": 0,
        "weekly_spend": 0.0,
        "annual_spend": 0.0,
        "aov": 0.0,
        "preferred_day": None,
        "top_product_1": None,
        "top_product_2": None,
        "top_product_3": None,
        "refill_pct": 0.0,
        "trend": "stable",
        "calculated_at": datetime.now().isoformat(),
    })

    now = datetime.now()
    week_start = now - timedelta(days=now.weekday())
    year_ago = now - timedelta(days=365)
    month_ago = now - timedelta(days=30)
    two_months_ago = now - timedelta(days=60)

    # Organize data by customer
    customer_transactions = defaultdict(list)

    for record in epos_data:
        customer_id = record.get("CustID")
        if not customer_id:
            continue

        try:
            # Parse transaction date
            tx_date = datetime.fromisoformat(record.get("DateTime"))
            amount = float(record.get("TotalSales") or 0)
            product = record.get("Product") or ""
            category = record.get("Category") or ""

            customer_transactions[customer_id].append({
                "date": tx_date,
                "amount": amount,
                "product": product,
                "category": category,
            })
        except Exception as e:
            logger.debug(f"Error parsing record: {str(e)}")
            continue

    # Calculate attributes for each customer
    for customer_id, transactions in customer_transactions.items():
        if not transactions:
            continue

        # 1. WEEKLY_VISITS: distinct days this week
        weekly_visits = len(set(t["date"].date() for t in transactions if t["date"] >= week_start))
        attributes[customer_id]["weekly_visits"] = weekly_visits

        # 2. ANNUAL_VISITS: distinct days in last 365 days
        annual_visits = len(set(t["date"].date() for t in transactions if t["date"] >= year_ago))
        attributes[customer_id]["annual_visits"] = annual_visits

        # 3. WEEKLY_SPEND: sum this week
        weekly_spend = sum(t["amount"] for t in transactions if t["date"] >= week_start)
        attributes[customer_id]["weekly_spend"] = round(weekly_spend, 2)

        # 4. ANNUAL_SPEND: sum last 365 days
        annual_spend = sum(t["amount"] for t in transactions if t["date"] >= year_ago)
        attributes[customer_id]["annual_spend"] = round(annual_spend, 2)

        # 5. AOV: average order value (90 days)
        tx_90days = [t for t in transactions if t["date"] >= (now - timedelta(days=90))]
        if tx_90days:
            distinct_days_90 = len(set(t["date"].date() for t in tx_90days))
            if distinct_days_90 > 0:
                aov = sum(t["amount"] for t in tx_90days) / distinct_days_90
                attributes[customer_id]["aov"] = round(aov, 2)

        # 6. PREFERRED_DAY: most common day of week (90 days)
        days_90 = [t["date"].strftime("%A") for t in tx_90days]
        if days_90:
            from collections import Counter
            day_counts = Counter(days_90)
            attributes[customer_id]["preferred_day"] = day_counts.most_common(1)[0][0]

        # 7-9. TOP_PRODUCTS: top 3 by spend (90 days)
        product_spend = defaultdict(float)
        for t in tx_90days:
            if t["product"]:
                product_spend[t["product"]] += t["amount"]

        sorted_products = sorted(product_spend.items(), key=lambda x: x[1], reverse=True)
        for i, (product, _) in enumerate(sorted_products[:3]):
            attributes[customer_id][f"top_product_{i+1}"] = product

        # 10. REFILL_PCT: % of spend on refill products (90 days)
        refill_spend = sum(t["amount"] for t in tx_90days if "refill" in t["category"].lower() or "loose" in t["category"].lower())
        total_spend_90 = sum(t["amount"] for t in tx_90days)

        if total_spend_90 > 0:
            refill_pct = (refill_spend / total_spend_90) * 100
            attributes[customer_id]["refill_pct"] = round(refill_pct, 1)

        # 11. TREND: increasing/decreasing/stable
        last_30_visits = len(set(t["date"].date() for t in transactions if month_ago <= t["date"] < now))
        prev_30_visits = len(set(t["date"].date() for t in transactions if two_months_ago <= t["date"] < month_ago))

        if last_30_visits > prev_30_visits:
            attributes[customer_id]["trend"] = "increasing"
        elif last_30_visits < prev_30_visits and prev_30_visits > 0:
            attributes[customer_id]["trend"] = "decreasing"
        else:
            attributes[customer_id]["trend"] = "stable"

    return dict(attributes)

# ======================
# 3. STORE IN SUPABASE
# ======================

def upsert_attributes_to_supabase(attributes: Dict[str, Dict[str, Any]]) -> bool:
    """
    Insert or update customer attributes in Supabase table.
    """
    headers = {
        "apikey": SUPABASE_SERVICE_ROLE_KEY,
        "Authorization": f"Bearer {SUPABASE_SERVICE_ROLE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "resolution=merge-duplicates",
    }

    # Prepare data for insert
    rows = []
    for customer_id, attrs in attributes.items():
        rows.append({
            "customer_id": customer_id,
            **attrs,
        })

    if not rows:
        logger.warning("No attributes to upsert")
        return False

    try:
        logger.info(f"Upserting {len(rows)} customer attributes to Supabase")

        # Use upsert endpoint
        url = f"{SUPABASE_URL}/rest/v1/customer_calculated_attributes"

        response = requests.post(
            url,
            json=rows,
            headers=headers,
            params={"on_conflict": "customer_id"},
            timeout=60,
        )

        if response.status_code in [200, 201]:
            logger.info(f"Successfully upserted {len(rows)} records to Supabase")
            return True
        else:
            logger.error(f"Supabase error: {response.status_code} - {response.text}")
            return False

    except Exception as e:
        logger.error(f"Error upserting to Supabase: {str(e)}")
        return False

# ======================
# 4. PUSH TO BREVO
# ======================

def push_attributes_to_brevo(attributes: Dict[str, Dict[str, Any]]) -> bool:
    """
    Update Brevo contact attributes with calculated values.
    """
    headers = {
        "api-key": BREVO_API_KEY,
        "Content-Type": "application/json",
    }

    # Map our attributes to Brevo attribute names
    brevo_mapping = {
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

    success_count = 0
    fail_count = 0

    for customer_id, attrs in attributes.items():
        # Prepare Brevo contact update
        brevo_attrs = {}
        for our_field, brevo_field in brevo_mapping.items():
            value = attrs.get(our_field)
            if value is not None:
                brevo_attrs[brevo_field] = str(value)

        try:
            # Update contact via Brevo API
            url = f"{BREVO_API_URL}/contacts/{customer_id}"
            payload = {
                "attributes": brevo_attrs,
            }

            response = requests.put(url, json=payload, headers=headers, timeout=10)

            if response.status_code in [200, 204]:
                success_count += 1
            else:
                logger.debug(f"Brevo update failed for {customer_id}: {response.status_code}")
                fail_count += 1

        except Exception as e:
            logger.debug(f"Error updating {customer_id} in Brevo: {str(e)}")
            fail_count += 1

    logger.info(f"Brevo push complete: {success_count} succeeded, {fail_count} failed")
    return fail_count < (success_count + fail_count) / 2  # Success if >50% succeeded

# ======================
# 5. MAIN ORCHESTRATION
# ======================

def main():
    """
    Main sync job: EPOS → Supabase → Brevo
    """
    logger.info("Starting weekly email attribute sync")

    # Debug: Show what we received
    logger.info(f"SUPABASE_URL: {SUPABASE_URL}")
    logger.info(f"SUPABASE_SERVICE_ROLE_KEY (first 20 chars): {SUPABASE_SERVICE_ROLE_KEY[:20] if SUPABASE_SERVICE_ROLE_KEY else 'NOT SET'} (length: {len(SUPABASE_SERVICE_ROLE_KEY) if SUPABASE_SERVICE_ROLE_KEY else 0})")
    logger.info(f"BREVO_API_KEY (first 20 chars): {BREVO_API_KEY[:20] if BREVO_API_KEY else 'NOT SET'}")

    # Check environment variables
    if not all([SUPABASE_SERVICE_ROLE_KEY, BREVO_API_KEY]):
        logger.error("Missing required environment variables")
        return False

    try:
        # 1. Fetch EPOS data
        logger.info("Step 1: Fetching EPOS BookKeeping data...")
        epos_data = fetch_all_epos_data(SUPABASE_SERVICE_ROLE_KEY, days_back=90)

        if not epos_data:
            logger.error("No EPOS data fetched")
            return False

        # 2. Calculate attributes
        logger.info("Step 2: Calculating customer attributes...")
        attributes = calculate_attributes(epos_data)

        if not attributes:
            logger.error("No attributes calculated")
            return False

        logger.info(f"Calculated attributes for {len(attributes)} customers")

        # 3. Store in Supabase
        logger.info("Step 3: Storing attributes in Supabase...")
        if not upsert_attributes_to_supabase(attributes):
            logger.error("Failed to upsert to Supabase")
            return False

        # 4. Push to Brevo
        logger.info("Step 4: Pushing attributes to Brevo...")
        if not push_attributes_to_brevo(attributes):
            logger.warning("Some Brevo updates failed")
            # Don't fail entirely - partial success is better than nothing

        logger.info("Weekly sync completed successfully!")
        return True

    except Exception as e:
        logger.error(f"Fatal error during sync: {str(e)}")
        return False

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
