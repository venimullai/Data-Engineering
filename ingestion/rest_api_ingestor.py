"""
Challenge 3 — The Intake: Flaky REST API Source Ingestor
Simulates ingesting from Fabrikam's e-commerce API which:
- Returns 429 (rate limit) randomly
- Returns 500 (server error) randomly
- Returns partial JSON on occasion
- Paginates with cursor-based pagination

Two parts:
  1. rest_api_server.py  — FastAPI app simulating the flaky API
  2. This file           — the ingestor with retry / backoff logic
"""

import os
import json
import time
import random
import hashlib
import logging
import pandas as pd
from datetime import datetime, timezone
from typing import Optional

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_DIR = os.path.join(BASE, "data", "lake", "bronze")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("rest_ingestor")

# ─── Inline HTTP client (uses only stdlib + optional httpx) ──────────────────

try:
    import httpx
    _USE_HTTPX = True
except ImportError:
    import urllib.request
    import urllib.error
    _USE_HTTPX = False


def http_get(url: str, params: dict = None, timeout: int = 10):
    """Simple GET with optional httpx or stdlib fallback."""
    if params:
        qs = "&".join(f"{k}={v}" for k, v in params.items())
        url = f"{url}?{qs}"
    if _USE_HTTPX:
        resp = httpx.get(url, timeout=timeout)
        return resp.status_code, resp.text
    else:
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                return r.status, r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            return e.code, ""


# ─── Retry logic ─────────────────────────────────────────────────────────────

class APIIngestError(Exception):
    pass


def fetch_page(base_url: str, cursor: Optional[str], max_retries: int = 5) -> dict:
    """Fetch one page from the API with exponential backoff."""
    params = {"limit": 100}
    if cursor:
        params["cursor"] = cursor

    for attempt in range(max_retries):
        try:
            status, body = http_get(f"{base_url}/customers", params=params)

            if status == 200:
                try:
                    return json.loads(body)
                except json.JSONDecodeError as e:
                    log.warning(f"Partial JSON on attempt {attempt+1}: {e} — retrying")
                    time.sleep(2 ** attempt)
                    continue

            elif status == 429:
                wait = int(2 ** attempt)
                log.warning(f"Rate limited (429). Waiting {wait}s before retry {attempt+1}/{max_retries}")
                time.sleep(wait)
                continue

            elif status == 500:
                wait = int(2 ** attempt) + random.uniform(0, 1)
                log.warning(f"Server error (500). Waiting {wait:.1f}s before retry {attempt+1}/{max_retries}")
                time.sleep(wait)
                continue

            else:
                raise APIIngestError(f"Unexpected status {status} from API")

        except Exception as e:
            if attempt == max_retries - 1:
                raise APIIngestError(f"Failed after {max_retries} attempts: {e}") from e
            log.warning(f"Request error: {e} — retrying ({attempt+1}/{max_retries})")
            time.sleep(2 ** attempt)

    raise APIIngestError("Exhausted all retries")


def ingest_ecommerce_api(base_url: str = "http://localhost:8765"):
    """
    Paginate through the e-commerce API and land all records in Bronze.
    Handles: rate limits, server errors, partial JSON, pagination.
    """
    log.info(f"Starting e-commerce API ingestion from {base_url}")
    all_records = []
    cursor = None
    page = 0
    errors = []

    while True:
        page += 1
        try:
            result = fetch_page(base_url, cursor)
        except APIIngestError as e:
            log.error(f"Page {page} failed permanently: {e}")
            errors.append({"page": page, "cursor": cursor, "error": str(e)})
            break

        records = result.get("data", [])
        if not records:
            log.info(f"No more records at page {page}. Done.")
            break

        all_records.extend(records)
        log.info(f"Page {page}: fetched {len(records)} records (total: {len(all_records)})")

        cursor = result.get("next_cursor")
        if not cursor:
            break

        # polite rate limiting
        time.sleep(0.1)

    if not all_records:
        log.warning("No records ingested from API")
        return

    df = pd.DataFrame(all_records)
    df["_source"] = "ecommerce_api"
    df["_ingest_ts"] = datetime.now(timezone.utc).isoformat()
    df["_row_hash"] = df.apply(
        lambda row: hashlib.sha256("|".join(str(v) for v in row.values).encode()).hexdigest(),
        axis=1,
    )

    out_dir = os.path.join(BRONZE_DIR, "ecommerce", f"dt={datetime.utcnow().strftime('%Y-%m-%d')}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "customers.parquet")
    df.to_parquet(out, index=False)
    log.info(f"E-commerce API ingested: {len(df)} rows → {out}")

    if errors:
        err_path = os.path.join(out_dir, "errors.json")
        with open(err_path, "w") as f:
            json.dump(errors, f, indent=2)
        log.warning(f"{len(errors)} pages failed permanently. Logged to {err_path}")

    return df


# ─── Fallback: load from local JSON if API not running ───────────────────────

def ingest_ecommerce_file_fallback():
    """Use local JSON file if API server isn't running (dev convenience)."""
    src = os.path.join(BASE, "data", "sources", "ecommerce", "customers.json")
    if not os.path.exists(src):
        log.error(f"Neither API nor fallback file found: {src}")
        return

    log.info(f"[FALLBACK] Loading e-commerce data from file: {src}")
    with open(src, "r", encoding="utf-8") as f:
        records = json.load(f)

    df = pd.DataFrame(records)
    df["_source"] = "ecommerce_file"
    df["_ingest_ts"] = datetime.now(timezone.utc).isoformat()
    df["_source_file"] = os.path.basename(src)
    df["_row_hash"] = df.apply(
        lambda row: hashlib.sha256("|".join(str(v) for v in row.values).encode()).hexdigest(),
        axis=1,
    )

    out_dir = os.path.join(BRONZE_DIR, "ecommerce", f"dt={datetime.utcnow().strftime('%Y-%m-%d')}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "customers.parquet")
    df.to_parquet(out, index=False)
    log.info(f"E-commerce (file fallback) ingested: {len(df)} rows → {out}")
    return df


if __name__ == "__main__":
    import sys
    use_api = "--api" in sys.argv
    if use_api:
        ingest_ecommerce_api()
    else:
        log.info("API server not requested (use --api flag to target live API)")
        ingest_ecommerce_file_fallback()
