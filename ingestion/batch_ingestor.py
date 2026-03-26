"""
Challenge 3 — The Intake: Batch File Ingestor
Reads POS CSV and Loyalty CSV (with Latin-1 encoding fix) into Bronze layer.
Adds metadata columns: _source, _ingest_ts, _source_file, _row_hash
"""

import os
import hashlib
import pandas as pd
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCES_DIR = os.path.join(BASE, "data", "sources")
BRONZE_DIR = os.path.join(BASE, "data", "lake", "bronze")


def add_metadata(df: pd.DataFrame, source: str, filepath: str) -> pd.DataFrame:
    """Attach audit metadata to every row."""
    df = df.copy()
    df["_source"] = source
    df["_ingest_ts"] = datetime.now(timezone.utc).isoformat()
    df["_source_file"] = os.path.basename(filepath)
    # Row hash for dedup detection downstream
    df["_row_hash"] = df.apply(
        lambda row: hashlib.sha256(
            "|".join(str(v) for v in row.values).encode()
        ).hexdigest(),
        axis=1,
    )
    return df


def ingest_pos():
    """Ingest POS customers.csv → Bronze parquet."""
    src = os.path.join(SOURCES_DIR, "pos", "customers.csv")
    if not os.path.exists(src):
        print(f"[BATCH] POS file not found: {src} — run generate_source_data.py first")
        return

    df = pd.read_csv(src, dtype=str)  # dtype=str: ingest everything as-is, no coercion
    df = add_metadata(df, "pos", src)

    out_dir = os.path.join(BRONZE_DIR, "pos", f"dt={datetime.utcnow().strftime('%Y-%m-%d')}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "customers.parquet")
    df.to_parquet(out, index=False)
    print(f"[BATCH] POS ingested: {len(df)} rows → {out}")
    return df


def ingest_loyalty():
    """
    Ingest Loyalty members.csv → Bronze parquet.
    KNOWN ISSUE: file is Latin-1 encoded.
    We detect and handle it here; flag rows that had encoding issues.
    """
    src = os.path.join(SOURCES_DIR, "loyalty", "members.csv")
    if not os.path.exists(src):
        print(f"[BATCH] Loyalty file not found: {src}")
        return

    # Try UTF-8 first (will fail), fall back to latin-1
    try:
        df = pd.read_csv(src, encoding="utf-8", dtype=str)
        df["_encoding_issue"] = False
    except UnicodeDecodeError:
        print("[BATCH] ⚠ Loyalty file is not UTF-8 — retrying with latin-1 (encoding fix applied)")
        df = pd.read_csv(src, encoding="latin-1", dtype=str)
        df["_encoding_issue"] = True  # flag for Silver layer to review

    df = add_metadata(df, "loyalty", src)

    out_dir = os.path.join(BRONZE_DIR, "loyalty", f"dt={datetime.utcnow().strftime('%Y-%m-%d')}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "members.parquet")
    df.to_parquet(out, index=False)
    print(f"[BATCH] Loyalty ingested: {len(df)} rows → {out}")
    return df


def ingest_crm():
    """Ingest CRM customers.csv (AcmeCorp merger data) → Bronze parquet."""
    src = os.path.join(SOURCES_DIR, "crm", "customers.csv")
    if not os.path.exists(src):
        print(f"[BATCH] CRM file not found: {src}")
        return

    df = pd.read_csv(src, dtype=str)
    df = add_metadata(df, "crm", src)

    out_dir = os.path.join(BRONZE_DIR, "crm", f"dt={datetime.utcnow().strftime('%Y-%m-%d')}")
    os.makedirs(out_dir, exist_ok=True)
    out = os.path.join(out_dir, "customers.parquet")
    df.to_parquet(out, index=False)
    print(f"[BATCH] CRM ingested: {len(df)} rows → {out}")
    return df


if __name__ == "__main__":
    print("=" * 60)
    print("Batch Ingestor — Bronze Layer")
    print("=" * 60)
    ingest_pos()
    ingest_loyalty()
    ingest_crm()
    print("\nBatch ingestion complete. Check data/lake/bronze/")
