"""
Challenge 5 — The Tripwire: Data Quality Framework

Three categories of checks:
  1. Schema drift    — unexpected columns added/removed, type changes
  2. Null explosions — null rate exceeds threshold
  3. Volume anomalies — row count drops/spikes vs baseline

Rules:
  FAIL (break pipeline): schema column removal, critical field null rate > 50%
  WARN (alert only):     null rate > 10%, volume change > 30%, schema column added

Output:
  quality/reports/quality_report_<ts>.json
  Exits with code 1 if any FAIL checks triggered
"""

import os
import sys
import json
import pandas as pd
from datetime import datetime, timezone
from typing import Any

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SILVER_DIR = os.path.join(BASE, "data", "lake", "silver")
GOLD_DIR = os.path.join(BASE, "data", "lake", "gold")
REPORTS_DIR = os.path.join(BASE, "quality", "reports")
BASELINE_PATH = os.path.join(BASE, "quality", "baseline.json")

os.makedirs(REPORTS_DIR, exist_ok=True)


# ─── Check definitions ────────────────────────────────────────────────────────

def check_null_rates(df: pd.DataFrame, source: str, critical_fields: list[str]) -> list[dict]:
    results = []
    for col in df.columns:
        null_rate = df[col].isna().mean() + (df[col].astype(str) == "").mean()
        null_rate = min(null_rate, 1.0)
        is_critical = col in critical_fields
        threshold_fail = 0.50 if is_critical else 1.0
        threshold_warn = 0.10

        if null_rate > threshold_fail:
            level = "FAIL"
        elif null_rate > threshold_warn:
            level = "WARN"
        else:
            level = "PASS"

        results.append({
            "source": source, "check": "null_rate", "column": col,
            "null_rate": round(null_rate, 4), "level": level,
            "message": f"{col}: {null_rate:.1%} nulls{' (CRITICAL field)' if is_critical else ''}",
        })
    return results


def check_schema_drift(df: pd.DataFrame, source: str, expected_cols: list[str]) -> list[dict]:
    results = []
    actual_cols = set(df.columns)
    expected_set = set(expected_cols)

    for col in expected_set - actual_cols:
        results.append({
            "source": source, "check": "schema_drift", "column": col,
            "level": "FAIL", "message": f"Expected column '{col}' is MISSING from {source}",
        })
    for col in actual_cols - expected_set:
        results.append({
            "source": source, "check": "schema_drift", "column": col,
            "level": "WARN", "message": f"New column '{col}' found in {source} (schema addition)",
        })
    return results


def check_volume(df: pd.DataFrame, source: str, baseline_count: int | None) -> list[dict]:
    current = len(df)
    if baseline_count is None:
        return [{
            "source": source, "check": "volume", "column": None,
            "level": "INFO", "message": f"No baseline. Current count: {current}. Saving as baseline.",
            "current_count": current,
        }]
    change = abs(current - baseline_count) / max(baseline_count, 1)
    level = "FAIL" if change > 0.50 else "WARN" if change > 0.30 else "PASS"
    return [{
        "source": source, "check": "volume", "column": None,
        "level": level,
        "message": f"Row count: {current} (baseline: {baseline_count}, change: {change:.1%})",
        "current_count": current, "baseline_count": baseline_count, "pct_change": round(change, 4),
    }]


def check_duplicate_keys(df: pd.DataFrame, source: str, key_col: str) -> list[dict]:
    if key_col not in df.columns:
        return [{"source": source, "check": "duplicate_keys", "column": key_col,
                 "level": "WARN", "message": f"Key column '{key_col}' not found"}]
    dup_count = df[key_col].duplicated().sum()
    level = "FAIL" if dup_count > 0 else "PASS"
    return [{
        "source": source, "check": "duplicate_keys", "column": key_col,
        "level": level,
        "message": f"{dup_count} duplicate values in key column '{key_col}'",
        "duplicate_count": int(dup_count),
    }]


def check_email_format(df: pd.DataFrame, source: str, email_col: str) -> list[dict]:
    if email_col not in df.columns:
        return []
    import re
    pattern = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    non_empty = df[email_col].dropna()[df[email_col].dropna() != ""]
    if len(non_empty) == 0:
        return []
    invalid_rate = (~non_empty.astype(str).str.match(pattern)).mean()
    level = "FAIL" if invalid_rate > 0.10 else "WARN" if invalid_rate > 0.02 else "PASS"
    return [{
        "source": source, "check": "email_format", "column": email_col,
        "level": level,
        "message": f"{invalid_rate:.1%} of emails fail format check",
        "invalid_rate": round(invalid_rate, 4),
    }]


# ─── Run all checks ───────────────────────────────────────────────────────────

SCHEMA_EXPECTATIONS = {
    "pos": {
        "critical_fields": ["cust_id", "fname", "lname"],
        "expected_columns": ["cust_id", "fname", "lname", "phone", "dob", "store_id",
                             "last_purchase_date", "total_spend_cents", "loyalty_flag"],
        "key_col": "cust_id",
        "email_col": None,
    },
    "ecommerce": {
        "critical_fields": ["customer_uuid", "email_normalized"],
        "expected_columns": ["customer_uuid", "full_name_clean", "email_normalized",
                             "phone_normalized", "country_iso", "preferred_category_clean"],
        "key_col": "customer_uuid",
        "email_col": "email_normalized",
    },
    "loyalty": {
        "critical_fields": ["member_id", "email_normalized"],
        "expected_columns": ["member_id", "first_name_clean", "last_name_clean",
                             "email_normalized", "phone_normalized", "tier_clean", "join_date_iso"],
        "key_col": "member_id",
        "email_col": "email_normalized",
    },
    "crm": {
        "critical_fields": ["customer_id", "email_normalized"],
        "expected_columns": ["customer_id", "full_name_clean", "email_normalized",
                             "phone_normalized", "created_at_iso"],
        "key_col": "customer_id",
        "email_col": "email_normalized",
    },
}


def load_baseline() -> dict:
    if os.path.exists(BASELINE_PATH):
        with open(BASELINE_PATH) as f:
            return json.load(f)
    return {}


def save_baseline(baseline: dict):
    with open(BASELINE_PATH, "w") as f:
        json.dump(baseline, f, indent=2)


def run_quality_checks() -> dict:
    print("=" * 60)
    print("Challenge 5 — Data Quality Framework")
    print("=" * 60)

    baseline = load_baseline()
    all_results = []
    new_baseline = {}
    has_fail = False

    for source, spec in SCHEMA_EXPECTATIONS.items():
        path = os.path.join(SILVER_DIR, source, "customers.parquet")
        if source == "loyalty":
            path = os.path.join(SILVER_DIR, source, "members.parquet")
        if not os.path.exists(path):
            print(f"[QC] {source}: file not found, skipping")
            continue

        df = pd.read_parquet(path)
        print(f"\n[QC] {source}: {len(df)} rows, {len(df.columns)} columns")

        checks = []
        checks += check_null_rates(df, source, spec["critical_fields"])
        checks += check_schema_drift(df, source, spec["expected_columns"])
        checks += check_volume(df, source, baseline.get(source, {}).get("row_count"))
        checks += check_duplicate_keys(df, source, spec["key_col"])
        if spec.get("email_col"):
            checks += check_email_format(df, source, spec["email_col"])

        vol_check = next((c for c in checks if c["check"] == "volume"), None)
        new_baseline[source] = {"row_count": len(df)}

        fails = [c for c in checks if c["level"] == "FAIL"]
        warns = [c for c in checks if c["level"] == "WARN"]
        passes = [c for c in checks if c["level"] == "PASS"]

        for c in fails:
            print(f"  ❌ FAIL  {c['message']}")
            has_fail = True
        for c in warns:
            print(f"  ⚠  WARN  {c['message']}")
        print(f"  ✓  {len(passes)} checks passed")

        all_results.extend(checks)

    # Also check Gold layer
    golden_path = os.path.join(GOLD_DIR, "dim_customer.parquet")
    if os.path.exists(golden_path):
        gdf = pd.read_parquet(golden_path)
        print(f"\n[QC] dim_customer (gold): {len(gdf)} rows")
        gold_checks = []
        gold_checks += check_null_rates(gdf, "gold_dim_customer", ["golden_id", "email"])
        gold_checks += check_duplicate_keys(gdf, "gold_dim_customer", "golden_id")
        for c in gold_checks:
            if c["level"] == "FAIL":
                print(f"  ❌ FAIL  {c['message']}")
                has_fail = True
            elif c["level"] == "WARN":
                print(f"  ⚠  WARN  {c['message']}")
        all_results.extend(gold_checks)

    # Write report
    report = {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "overall": "FAIL" if has_fail else "PASS",
        "fail_count": sum(1 for r in all_results if r["level"] == "FAIL"),
        "warn_count": sum(1 for r in all_results if r["level"] == "WARN"),
        "pass_count": sum(1 for r in all_results if r["level"] == "PASS"),
        "results": all_results,
    }
    report_path = os.path.join(
        REPORTS_DIR,
        f"quality_report_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
    )
    with open(report_path, "w") as f:
        json.dump(report, f, indent=2)

    save_baseline(new_baseline)

    print(f"\n{'═'*60}")
    print(f"Quality check: {report['overall']}")
    print(f"  FAIL: {report['fail_count']}  WARN: {report['warn_count']}  PASS: {report['pass_count']}")
    print(f"  Report: {report_path}")

    return report


if __name__ == "__main__":
    report = run_quality_checks()
    sys.exit(1 if report["overall"] == "FAIL" else 0)
