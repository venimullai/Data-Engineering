"""
Silver Layer Transform
Reads Bronze Parquet files → cleans, standardises, conforms → Silver Parquet.

Per source fixes:
  POS:     phones normalized, dates to ISO, boolean standardized, amounts cents→USD
  ECOM:    HTML entity decode, email validation, country normalization
  LOYALTY: Encoding already fixed at Bronze; normalize tier case, booleans
  CRM:     Epoch ms → ISO datetime, ALL CAPS columns renamed, literal NULL→None
"""

import os
import re
import html
import pandas as pd
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_DIR = os.path.join(BASE, "data", "lake", "bronze")
SILVER_DIR = os.path.join(BASE, "data", "lake", "silver")


# ─── Normalisation helpers ────────────────────────────────────────────────────

def normalize_phone(raw) -> str:
    """Extract last 10 digits, return as 'XXXXXXXXXX' or empty string."""
    if pd.isna(raw) or str(raw).strip() in ("", "NULL", "None"):
        return ""
    digits = re.sub(r"\D", "", str(raw))
    return digits[-10:] if len(digits) >= 10 else digits


def normalize_email(raw) -> str:
    """Lowercase, strip, remove HTML entities, flag obvious typos."""
    if pd.isna(raw) or str(raw).strip() in ("", "NULL"):
        return ""
    cleaned = html.unescape(str(raw).strip().lower())
    # Fix double-@ typos: user@@domain.com → user@domain.com
    cleaned = re.sub(r"@{2,}", "@", cleaned)
    return cleaned


def normalize_bool(raw) -> str:
    """Normalise multiple boolean representations to 'true'/'false'/''."""
    if pd.isna(raw):
        return ""
    s = str(raw).strip().upper()
    if s in ("1", "TRUE", "T", "YES", "Y"):
        return "true"
    if s in ("0", "FALSE", "F", "NO", "N"):
        return "false"
    return ""


def normalize_country(raw) -> str:
    """Normalise country to ISO 3166-1 alpha-2."""
    if pd.isna(raw):
        return ""
    s = str(raw).strip().upper()
    mapping = {"US": "US", "USA": "US", "UNITED STATES": "US",
               "U.S.": "US", "U.S.A.": "US"}
    return mapping.get(s, s)


def normalize_date(raw, formats=None) -> str:
    """Try multiple date formats, return ISO YYYY-MM-DD or ''."""
    if pd.isna(raw) or str(raw).strip() in ("", "NULL", "None"):
        return ""
    if formats is None:
        formats = ["%m/%d/%Y", "%Y-%m-%d", "%d-%m-%Y", "%Y/%m/%d"]
    for fmt in formats:
        try:
            return datetime.strptime(str(raw).strip(), fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return str(raw)  # return as-is if no format matched; flag downstream


def epoch_ms_to_iso(raw) -> str:
    """Convert epoch milliseconds to ISO 8601 UTC string."""
    try:
        ms = int(float(str(raw)))
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()
    except (ValueError, TypeError):
        return ""


def normalize_null(raw) -> str:
    """Treat literal string 'NULL' as None/empty."""
    if pd.isna(raw) or str(raw).strip() in ("NULL", "null", "None", "NONE"):
        return ""
    return str(raw).strip()


def latest_parquet(source_dir: str) -> str | None:
    """Find the most recently dated partition parquet file."""
    if not os.path.exists(source_dir):
        return None
    partitions = sorted([
        d for d in os.listdir(source_dir) if d.startswith("dt=")
    ], reverse=True)
    if not partitions:
        return None
    part_dir = os.path.join(source_dir, partitions[0])
    files = [f for f in os.listdir(part_dir) if f.endswith(".parquet")]
    return os.path.join(part_dir, files[0]) if files else None


# ─── Per-source transforms ────────────────────────────────────────────────────

def transform_pos() -> pd.DataFrame | None:
    src = latest_parquet(os.path.join(BRONZE_DIR, "pos"))
    if not src:
        print("[SILVER] POS bronze not found — skipping")
        return None

    df = pd.read_parquet(src)
    df["phone_normalized"] = df["phone"].apply(normalize_phone)
    df["dob_iso"] = df["dob"].apply(normalize_date)
    df["last_purchase_iso"] = df["last_purchase_date"].apply(normalize_date)
    df["total_spend_usd"] = pd.to_numeric(df["total_spend_cents"], errors="coerce") / 100
    df["loyalty_flag_bool"] = df["loyalty_flag"].apply(normalize_bool)
    df["fname_clean"] = df["fname"].apply(normalize_null)
    df["lname_clean"] = df["lname"].apply(normalize_null)

    out = _write_silver(df, "pos", "customers")
    print(f"[SILVER] POS: {len(df)} rows → {out}")
    return df


def transform_ecommerce() -> pd.DataFrame | None:
    src = latest_parquet(os.path.join(BRONZE_DIR, "ecommerce"))
    if not src:
        print("[SILVER] ECOM bronze not found — skipping")
        return None

    df = pd.read_parquet(src)

    # Decode HTML entities in full_name
    df["full_name_clean"] = df["full_name"].apply(
        lambda x: html.unescape(str(x)) if pd.notna(x) else ""
    )
    df["email_normalized"] = df["email_address"].apply(normalize_email)
    df["phone_normalized"] = df["phone_number"].apply(normalize_phone)
    df["country_iso"] = df["country"].apply(normalize_country)
    df["preferred_category_clean"] = df["preferred_category"].apply(
        lambda x: str(x).strip().lower() if pd.notna(x) and str(x) not in ("NULL", "") else ""
    )
    df["marketing_opt_in_bool"] = df["marketing_opt_in"].apply(normalize_bool)

    out = _write_silver(df, "ecommerce", "customers")
    print(f"[SILVER] ECOM: {len(df)} rows → {out}")
    return df


def transform_loyalty() -> pd.DataFrame | None:
    src = latest_parquet(os.path.join(BRONZE_DIR, "loyalty"))
    if not src:
        print("[SILVER] Loyalty bronze not found — skipping")
        return None

    df = pd.read_parquet(src)
    df["email_normalized"] = df["email"].apply(normalize_email)
    df["phone_normalized"] = df["phone"].apply(normalize_phone)
    df["tier_clean"] = df["tier"].apply(
        lambda x: str(x).capitalize() if pd.notna(x) else ""
    )
    df["opted_out_bool"] = df["opted_out"].apply(normalize_bool)
    df["join_date_iso"] = df["join_date"].apply(normalize_date)
    df["last_activity_iso"] = df["last_activity"].apply(normalize_date)
    df["first_name_clean"] = df["first_name"].apply(normalize_null)
    df["last_name_clean"] = df["last_name"].apply(normalize_null)

    out = _write_silver(df, "loyalty", "members")
    print(f"[SILVER] Loyalty: {len(df)} rows → {out}")
    return df


def transform_crm() -> pd.DataFrame | None:
    src = latest_parquet(os.path.join(BRONZE_DIR, "crm"))
    if not src:
        print("[SILVER] CRM bronze not found — skipping")
        return None

    df = pd.read_parquet(src)
    # Rename ALL CAPS columns to snake_case
    df.columns = [c.lower() for c in df.columns]

    df["email_normalized"] = df["email"].apply(normalize_email)
    df["phone_normalized"] = df["mobile"].apply(normalize_phone)
    df["created_at_iso"] = df["created_at_epoch_ms"].apply(epoch_ms_to_iso)
    df["updated_at_iso"] = df["updated_at_epoch_ms"].apply(epoch_ms_to_iso)
    df["account_status_clean"] = df["account_status"].apply(
        lambda x: str(x).lower().strip() if pd.notna(x) else ""
    )
    df["full_name_clean"] = df["full_name"].apply(normalize_null)
    # Title-case names that are ALL CAPS
    df["full_name_clean"] = df["full_name_clean"].apply(
        lambda x: x.title() if x.isupper() else x
    )

    out = _write_silver(df, "crm", "customers")
    print(f"[SILVER] CRM: {len(df)} rows → {out}")
    return df


def _write_silver(df: pd.DataFrame, source: str, table: str) -> str:
    out_dir = os.path.join(SILVER_DIR, source)
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, f"{table}.parquet")
    df.to_parquet(out, index=False)
    return out


if __name__ == "__main__":
    print("=" * 60)
    print("Silver Layer Transform")
    print("=" * 60)
    transform_pos()
    transform_ecommerce()
    transform_loyalty()
    transform_crm()
    print("\nSilver transforms complete. Check data/lake/silver/")
