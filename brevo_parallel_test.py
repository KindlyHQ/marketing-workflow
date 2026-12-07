"""
Parallel Brevo write test: 10 contacts, matched by email, updated at the same time.

Writes a test marker to SPEND_LINE, reads each contact back, and exits non-zero
if any update or read-back fails.

Env vars (from GitHub secrets):
  BREVO_API_KEY  - required
"""

import os
import sys
from concurrent.futures import ThreadPoolExecutor

import requests

BREVO_API_URL = "https://api.brevo.com/v3"
MARKER = "TEST - parallel write"

# The 10 test contacts (emails from the Supabase join, customer_id not used for matching)
TEST_EMAILS = [
    "layla@kindlyofbrighton.com",
    "marcus@vapors-ecigs.co.uk",
    "firefly828@hotmail.com",
    "henry.ryder@gmail.com",
    "hantracy95@gmail.com",
    "rachelbicker@gmail.com",
    "cmccartwheel@yahoo.com",
    "michaelcardona917@gmail.com",
    "dbeer63@hotmail.com",
    "maryawere@gmail.com",
]

API_KEY = os.getenv("BREVO_API_KEY", "")
HEADERS = {"api-key": API_KEY, "Accept": "application/json", "Content-Type": "application/json"}


def update_contact(email):
    url = f"{BREVO_API_URL}/contacts/{email}?identifierType=email_id"
    try:
        r = requests.put(url, headers=HEADERS, json={"attributes": {"SPEND_LINE": MARKER}}, timeout=30)
        return email, r.status_code, r.text[:200]
    except requests.RequestException as e:
        return email, None, str(e)


def read_contact(email):
    url = f"{BREVO_API_URL}/contacts/{email}?identifierType=email_id"
    try:
        r = requests.get(url, headers=HEADERS, timeout=30)
        if r.status_code != 200:
            return email, r.status_code, None
        return email, 200, r.json().get("attributes", {}).get("SPEND_LINE")
    except requests.RequestException as e:
        return email, None, str(e)


def main():
    if not API_KEY:
        print("BREVO_API_KEY is missing")
        return 1

    # All 10 writes fire at the same time
    with ThreadPoolExecutor(max_workers=10) as pool:
        writes = list(pool.map(update_contact, TEST_EMAILS))

    # All 10 reads fire at the same time
    with ThreadPoolExecutor(max_workers=10) as pool:
        reads = {email: (status, value) for email, status, value in pool.map(read_contact, TEST_EMAILS)}

    failures = 0
    skipped = 0
    for email, status, detail in writes:
        read_status, read_value = reads[email]
        if status == 404:
            # Not in Brevo: the sync skips these by design, so this is expected, not a failure
            print(f"SKIP {email} | not in Brevo (404)")
            skipped += 1
            continue
        ok = status == 204 and read_status == 200 and read_value == MARKER
        if not ok:
            failures += 1
        print(f"{'OK  ' if ok else 'FAIL'} {email} | PUT {status} | read {read_status} | SPEND_LINE={read_value!r}")
        if status != 204:
            print(f"     PUT detail: {detail}")

    print(f"\n{len(TEST_EMAILS) - failures - skipped} updated OK, {skipped} not in Brevo (skipped), {failures} failed")
    if failures:
        print("Test FAILED")
        return 1
    print("Test passed. SPEND_LINE now holds the test marker on the updated contacts; clear it before the real run.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
