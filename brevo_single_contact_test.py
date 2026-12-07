#!/usr/bin/env python3
"""
Single-contact Brevo write test.

Reads the same environment variables as kindly-weekly-attribute-sync.py
(BREVO_API_KEY). Writes ONE test value to ONE Brevo contact, matched by email,
then reads it back. Touches nothing else.

Set in the workflow env (same as the sync):
  BREVO_API_KEY       (required)
  TARGET_EMAIL        (an existing Brevo contact's email)
  TEST_TEXT           (optional, defaults below)
"""

import os
import sys
import requests

BREVO_API_URL = "https://api.brevo.com/v3"
BREVO_API_KEY = os.getenv("BREVO_API_KEY")
TARGET_EMAIL = (os.getenv("TARGET_EMAIL") or "").strip().lower()
TEST_TEXT = os.getenv("TEST_TEXT") or "TEST - Brevo write works"
TEST_FIELD = "SPEND_LINE"


def main():
    if not BREVO_API_KEY:
        print("BREVO_API_KEY is not set")
        return 1
    if not TARGET_EMAIL:
        print("TARGET_EMAIL is not set")
        return 1

    print(f"Target contact: {TARGET_EMAIL}")
    url = f"{BREVO_API_URL}/contacts/{TARGET_EMAIL}"
    params = {"identifierType": "email_id"}
    headers = {"api-key": BREVO_API_KEY, "Content-Type": "application/json"}

    before = requests.get(url, params=params, headers=headers, timeout=20)
    if before.status_code == 404:
        print("Contact not found in Brevo (404). Nothing written.")
        return 1
    before.raise_for_status()
    print(f"{TEST_FIELD} before: {before.json().get('attributes', {}).get(TEST_FIELD)!r}")

    resp = requests.put(
        url,
        params=params,
        headers=headers,
        json={"attributes": {TEST_FIELD: TEST_TEXT}},
        timeout=20,
    )
    print(f"PUT status: {resp.status_code}")
    if resp.status_code not in (200, 204):
        print(resp.text)
        return 1

    after = requests.get(url, params=params, headers=headers, timeout=20)
    after.raise_for_status()
    print(f"{TEST_FIELD} after: {after.json().get('attributes', {}).get(TEST_FIELD)!r}")
    print("Done. Set the field back to its real value when you have checked it.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
