"""
Challenge 4 — The Customer: Golden Record Generator
Reads Silver layer data from all 4 sources → matches across sources
→ applies survivorship rules → writes dim_customer golden records.

Matching strategy (per ADR-003):
  Tier 1: Exact email match            → confidence 1.0
  Tier 2: Phone + last name            → confidence 0.90
  Tier 2: First + last + DOB           → confidence 0.88
  Tier 3: Jaro-Winkler name + phone   → confidence 0.70

Output: data/lake/gold/dim_customer.parquet
        data/lake/gold/customer_identities.parquet (all source IDs → golden_id)
"""

import os
import re
import uuid
import pandas as pd
import duckdb
from datetime import datetime, timezone
from typing import Optional

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SILVER_DIR = os.path.join(BASE, "data", "lake", "silver")
GOLD_DIR = os.path.join(BASE, "data", "lake", "gold")
os.makedirs(GOLD_DIR, exist_ok=True)

# ─── Jaro-Winkler (stdlib only, no jellyfish dep) ──────────────────────────

def _jaro(s1: str, s2: str) -> float:
    if s1 == s2:
        return 1.0
    len1, len2 = len(s1), len(s2)
    if not len1 or not len2:
        return 0.0
    match_dist = max(len1, len2) // 2 - 1
    s1_matches = [False] * len1
    s2_matches = [False] * len2
    matches = transpositions = 0
    for i in range(len1):
        start = max(0, i - match_dist)
        end = min(i + match_dist + 1, len2)
        for j in range(start, end):
            if s2_matches[j] or s1[i] != s2[j]:
                continue
            s1_matches[i] = s2_matches[j] = True
            matches += 1
            break
    if not matches:
        return 0.0
    k = 0
    for i in range(len1):
        if not s1_matches[i]:
            continue
        while not s2_matches[k]:
            k += 1
        if s1[i] != s2[k]:
            transpositions += 1
        k += 1
    j = (matches / len1 + matches / len2 + (matches - transpositions / 2) / matches) / 3
    return j


def jaro_winkler(s1: str, s2: str, p: float = 0.1) -> float:
    j = _jaro(s1, s2)
    prefix = 0
    for c1, c2 in zip(s1, s2):
        if c1 == c2:
            prefix += 1
        else:
            break
        if prefix == 4:
            break
    return j + prefix * p * (1 - j)


# ─── Load & normalise for matching ───────────────────────────────────────────

def _norm(s) -> str:
    return str(s).strip().lower() if pd.notna(s) and str(s) not in ("", "NULL") else ""


def load_silver_sources() -> dict[str, pd.DataFrame]:
    sources = {}
    files = {
        "pos": os.path.join(SILVER_DIR, "pos", "customers.parquet"),
        "ecommerce": os.path.join(SILVER_DIR, "ecommerce", "customers.parquet"),
        "loyalty": os.path.join(SILVER_DIR, "loyalty", "members.parquet"),
        "crm": os.path.join(SILVER_DIR, "crm", "customers.parquet"),
    }
    for name, path in files.items():
        if os.path.exists(path):
            df = pd.read_parquet(path)
            sources[name] = df
            print(f"[GOLD] Loaded {name}: {len(df)} rows")
        else:
            print(f"[GOLD] {name} silver not found — skipping")
    return sources


def extract_canonical(source_name: str, df: pd.DataFrame) -> pd.DataFrame:
    """Extract a canonical representation from each source for matching."""
    records = []
    for _, row in df.iterrows():
        if source_name == "pos":
            records.append({
                "source": "pos",
                "source_id": _norm(row.get("cust_id", "")),
                "email": _norm(row.get("phone_normalized", "")),  # POS has no email
                "phone": _norm(row.get("phone_normalized", "")),
                "first_name": _norm(row.get("fname_clean", "")),
                "last_name": _norm(row.get("lname_clean", "")),
                "full_name": f"{_norm(row.get('fname_clean',''))} {_norm(row.get('lname_clean',''))}".strip(),
                "dob": _norm(row.get("dob_iso", "")),
                "total_spend_usd": float(row.get("total_spend_usd", 0) or 0),
                "loyalty_flag": _norm(row.get("loyalty_flag_bool", "")),
                "updated_at": _norm(row.get("last_purchase_iso", "")),
            })
        elif source_name == "ecommerce":
            full = _norm(row.get("full_name_clean", ""))
            parts = full.split(" ", 1)
            records.append({
                "source": "ecommerce",
                "source_id": _norm(row.get("customer_uuid", "")),
                "email": _norm(row.get("email_normalized", "")),
                "phone": _norm(row.get("phone_normalized", "")),
                "first_name": parts[0] if parts else "",
                "last_name": parts[1] if len(parts) > 1 else "",
                "full_name": full,
                "dob": "",
                "total_spend_usd": float(row.get("lifetime_value_usd", 0) or 0),
                "loyalty_flag": "",
                "updated_at": _norm(row.get("last_order_date", "")),
            })
        elif source_name == "loyalty":
            records.append({
                "source": "loyalty",
                "source_id": _norm(row.get("member_id", "")),
                "email": _norm(row.get("email_normalized", "")),
                "phone": _norm(row.get("phone_normalized", "")),
                "first_name": _norm(row.get("first_name_clean", "")),
                "last_name": _norm(row.get("last_name_clean", "")),
                "full_name": f"{_norm(row.get('first_name_clean',''))} {_norm(row.get('last_name_clean',''))}".strip(),
                "dob": "",
                "total_spend_usd": 0.0,
                "loyalty_flag": "true",
                "updated_at": _norm(row.get("last_activity_iso", "")),
            })
        elif source_name == "crm":
            full = _norm(row.get("full_name_clean", ""))
            parts = full.split(" ", 1)
            records.append({
                "source": "crm",
                "source_id": _norm(row.get("customer_id", "")),
                "email": _norm(row.get("email_normalized", "")),
                "phone": _norm(row.get("phone_normalized", "")),
                "first_name": parts[0] if parts else "",
                "last_name": parts[1] if len(parts) > 1 else "",
                "full_name": full,
                "dob": "",
                "total_spend_usd": 0.0,
                "loyalty_flag": "",
                "updated_at": _norm(row.get("updated_at_iso", "")),
            })
    return pd.DataFrame(records)


# ─── Matching engine ──────────────────────────────────────────────────────────

def match_records(all_records: pd.DataFrame) -> dict:
    """
    Build a mapping: source_id → cluster_id (golden record ID).
    Returns dict: {(source, source_id): cluster_id}
    """
    # Union-Find for clustering
    parent = {}

    def find(x):
        if x not in parent:
            parent[x] = x
        if parent[x] != x:
            parent[x] = find(parent[x])
        return parent[x]

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb

    records_list = all_records.to_dict("records")
    n = len(records_list)
    match_log = []

    # Build email index for O(1) exact email lookup
    email_index = {}
    for i, r in enumerate(records_list):
        if r["email"] and "@" in r["email"]:
            key = r["email"]
            if key not in email_index:
                email_index[key] = []
            email_index[key].append(i)

    # Tier 1: Exact email match
    for indices in email_index.values():
        if len(indices) > 1:
            for j in range(1, len(indices)):
                union(indices[0], indices[j])
                match_log.append({
                    "a": indices[0], "b": indices[j],
                    "method": "email_exact", "confidence": 1.0
                })

    # Tier 2 & 3: Phone + name matching (O(n²) but bounded dataset)
    BATCH = min(n, 1000)  # limit to first 1000 for speed in POC
    for i in range(BATCH):
        for j in range(i + 1, BATCH):
            r1, r2 = records_list[i], records_list[j]
            if find(i) == find(j):
                continue  # already matched

            conf = 0.0
            method = ""

            phone1, phone2 = r1["phone"], r2["phone"]
            ln1, ln2 = r1["last_name"], r2["last_name"]
            fn1, fn2 = r1["first_name"], r2["first_name"]
            dob1, dob2 = r1["dob"], r2["dob"]

            # Tier 2a: phone + last name
            if phone1 and phone2 and phone1 == phone2 and ln1 and ln2 and ln1 == ln2:
                conf, method = 0.90, "phone+lastname"

            # Tier 2b: first + last + DOB
            elif (fn1 and fn2 and fn1 == fn2 and ln1 and ln2 and ln1 == ln2
                  and dob1 and dob2 and dob1 == dob2):
                conf, method = 0.88, "name+dob"

            # Tier 3: Jaro-Winkler name similarity + phone
            elif (phone1 and phone2 and phone1 == phone2
                  and r1["full_name"] and r2["full_name"]):
                sim = jaro_winkler(r1["full_name"], r2["full_name"])
                if sim > 0.92:
                    conf, method = 0.70 + sim * 0.14, "jwinkler+phone"

            if conf >= 0.70:
                union(i, j)
                match_log.append({"a": i, "b": j, "method": method, "confidence": conf})

    # Build cluster ID mapping
    id_to_key = {i: (r["source"], r["source_id"]) for i, r in enumerate(records_list)}
    cluster_map = {}
    cluster_ids = {}  # root_index → UUID
    for i in range(n):
        root = find(i)
        if root not in cluster_ids:
            cluster_ids[root] = str(uuid.uuid4())
        cluster_map[id_to_key[i]] = cluster_ids[root]

    print(f"[GOLD] Matched {len(match_log)} pairs → {len(cluster_ids)} golden records")
    return cluster_map, match_log, records_list


# ─── Survivorship ─────────────────────────────────────────────────────────────

SOURCE_PRIORITY = ["crm", "ecommerce", "loyalty", "pos"]


def build_golden_records(cluster_map: dict, records_list: list) -> pd.DataFrame:
    """Apply survivorship rules to create one golden record per cluster."""
    # Group records by cluster ID
    from collections import defaultdict
    clusters = defaultdict(list)
    for i, rec in enumerate(records_list):
        key = (rec["source"], rec["source_id"])
        golden_id = cluster_map.get(key)
        if golden_id:
            clusters[golden_id].append(rec)

    golden_records = []
    for golden_id, members in clusters.items():
        # Sort by source priority
        def priority(r):
            try:
                return SOURCE_PRIORITY.index(r["source"])
            except ValueError:
                return 99

        members_sorted = sorted(members, key=priority)

        # Pick best field value: highest-priority source that has a non-empty value
        def best_field(field):
            for m in members_sorted:
                if m.get(field, ""):
                    return m[field]
            return ""

        source_ids = {m["source"]: m["source_id"] for m in members}
        conf = 1.0 if len(members) == 1 else min(1.0, 0.60 + len(members) * 0.12)

        golden_records.append({
            "golden_id": golden_id,
            "full_name": best_field("full_name"),
            "first_name": best_field("first_name"),
            "last_name": best_field("last_name"),
            "email": best_field("email"),
            "phone": best_field("phone"),
            "date_of_birth": best_field("dob"),
            "total_spend_usd": sum(m.get("total_spend_usd", 0) or 0 for m in members),
            "in_loyalty": any(m["source"] == "loyalty" for m in members),
            "match_confidence": round(conf, 3),
            "source_count": len(members),
            "source_ids": str(source_ids),
            "primary_source": members_sorted[0]["source"],
            "last_updated": max((m["updated_at"] for m in members if m["updated_at"]), default=""),
            "_created_at": datetime.now(timezone.utc).isoformat(),
        })

    return pd.DataFrame(golden_records)


def build_identity_table(cluster_map: dict) -> pd.DataFrame:
    """All source IDs → golden_id mapping. Used for lineage tracing."""
    rows = [
        {"source": src, "source_id": sid, "golden_id": gid}
        for (src, sid), gid in cluster_map.items()
    ]
    return pd.DataFrame(rows)


def run_customer_mastering():
    print("=" * 60)
    print("Challenge 4 — Customer Mastering (Gold Layer)")
    print("=" * 60)

    sources = load_silver_sources()
    if not sources:
        print("[GOLD] No silver data found. Run silver_transform.py first.")
        return

    # Extract canonical records from each source
    canonical_frames = [extract_canonical(name, df) for name, df in sources.items()]
    all_records = pd.concat(canonical_frames, ignore_index=True)
    print(f"[GOLD] Total canonical records: {len(all_records)}")

    # Match
    cluster_map, match_log, records_list = match_records(all_records)

    # Golden records
    golden = build_golden_records(cluster_map, records_list)
    golden_path = os.path.join(GOLD_DIR, "dim_customer.parquet")
    golden.to_parquet(golden_path, index=False)
    print(f"[GOLD] Golden records: {len(golden)} → {golden_path}")

    # Identity table (lineage)
    identity = build_identity_table(cluster_map)
    identity_path = os.path.join(GOLD_DIR, "customer_identities.parquet")
    identity.to_parquet(identity_path, index=False)
    print(f"[GOLD] Identity map: {len(identity)} rows → {identity_path}")

    # Quick stats
    print("\n── Golden Record Stats ─────────────────────────────")
    print(f"  Single-source records: {(golden['source_count'] == 1).sum()}")
    print(f"  Multi-source records:  {(golden['source_count'] > 1).sum()}")
    print(f"  Avg confidence:        {golden['match_confidence'].mean():.3f}")
    print(f"  High confidence (≥0.9): {(golden['match_confidence'] >= 0.9).sum()}")
    print(f"  Low confidence (<0.7):  {(golden['match_confidence'] < 0.7).sum()}")

    return golden, identity


if __name__ == "__main__":
    run_customer_mastering()
