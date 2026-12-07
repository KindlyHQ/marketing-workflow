"""
Restore email marketing for contacts blocked by mistake.

1. Lists all Brevo contacts and keeps those with a real email (not the SMS-only placeholder)
   and emailBlacklisted = true. No email list is stored anywhere; it is built at run time.
2. For each one, reads the contact. If it has ANY customer (user) unsubscription in its
   statistics, it stays blocked.
3. Otherwise it sets emailBlacklisted = false (only with --apply), then reads it back to check.

Default is a DRY RUN: nothing is changed.

Env:
  BREVO_API_KEY (required)
Output: restore_report.csv (one row per candidate)
"""

import csv
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import requests

BREVO_API_URL = "https://api.brevo.com/v3"
API_KEY = os.getenv("BREVO_API_KEY", "")
HEADERS = {"api-key": API_KEY, "Accept": "application/json", "Content-Type": "application/json"}
REPORT_FILE = "restore_report.csv"
WORKERS = 5
RETRIES = 3
PAGE = 1000


def _request(method, url, **kwargs):
    last = None
    for attempt in range(RETRIES):
        try:
            r = requests.request(method, url, headers=HEADERS, timeout=30, **kwargs)
        except requests.RequestException as e:
            last = f"network: {e}"
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            last = str(r.status_code)
            time.sleep(2 ** attempt)
            continue
        return r
    raise RuntimeError(f"gave up after retries: {last}")


def list_blocked_candidates():
    """Page through all contacts and keep real-email contacts with email blocked."""
    candidates = []
    offset = 0
    total_seen = 0
    while True:
        r = _request("GET", f"{BREVO_API_URL}/contacts", params={"limit": PAGE, "offset": offset})
        if r.status_code != 200:
            raise RuntimeError(f"List failed at offset {offset}: {r.status_code} {r.text[:150]}")
        contacts = r.json().get("contacts", [])
        total_seen += len(contacts)
        for c in contacts:
            email = (c.get("email") or "").strip().lower()
            if not email or "@kindly.local.com" in email:
                continue
            if c.get("emailBlacklisted"):
                candidates.append(email)
        if len(contacts) < PAGE:
            break
        offset += PAGE
    print(f"Scanned {total_seen} contacts; {len(candidates)} real-email contacts are email-blocked.")
    return sorted(set(candidates))


def check_and_restore(email, apply_changes):
    url = f"{BREVO_API_URL}/contacts/{quote(email, safe='@.+-_')}"
    try:
        r = _request("GET", url, params={"identifierType": "email_id"})
    except RuntimeError as e:
        return [email, "error", str(e), "", ""]
    if r.status_code == 404:
        return [email, "not_in_brevo", "", "", ""]
    if r.status_code != 200:
        return [email, "error", f"GET {r.status_code}", "", ""]

    data = r.json()
    user_unsubs = (data.get("statistics", {}).get("unsubscriptions", {}) or {}).get("userUnsubscription", []) or []
    if user_unsubs:
        first = user_unsubs[0].get("eventTime", "")
        return [email, "kept_blocked_customer_unsubscribed", f"user unsubscription at {first}", data.get("modifiedAt", ""), ""]

    if not data.get("emailBlacklisted"):
        return [email, "already_subscribed", "", data.get("modifiedAt", ""), ""]

    if not apply_changes:
        return [email, "would_restore", "dry run", data.get("modifiedAt", ""), ""]

    put = _request("PUT", url, params={"identifierType": "email_id"}, json={"emailBlacklisted": False})
    if put.status_code not in (200, 204):
        return [email, "error", f"PUT {put.status_code} {put.text[:150]}", data.get("modifiedAt", ""), ""]

    check = _request("GET", url, params={"identifierType": "email_id"})
    now_blocked = check.json().get("emailBlacklisted") if check.status_code == 200 else None
    if now_blocked is False:
        return [email, "restored", "", data.get("modifiedAt", ""), "verified"]
    return [email, "error", f"read-back still blocked={now_blocked}", data.get("modifiedAt", ""), ""]


def main():
    apply_changes = "--apply" in sys.argv
    if not API_KEY:
        print("BREVO_API_KEY is missing")
        return 1

    print(f"Mode: {'APPLY' if apply_changes else 'DRY RUN'}")
    emails = list_blocked_candidates()
    if not emails:
        print("No candidates found.")
        return 0

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        results = list(pool.map(lambda e: check_and_restore(e, apply_changes), emails))

    with open(REPORT_FILE, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["email", "result", "detail", "modifiedAt", "verified"])
        w.writerows(results)

    counts = {}
    for row in results:
        counts[row[1]] = counts.get(row[1], 0) + 1
    print("Summary:")
    for k, v in sorted(counts.items()):
        print(f"  {k}: {v}")
    print(f"Report written to {REPORT_FILE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
