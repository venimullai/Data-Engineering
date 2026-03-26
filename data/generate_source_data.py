"""
Challenge 1 — The Mess
Generate realistic "bad" source data from 4 of Fabrikam's 7 systems.

Intentional problems baked in:
- Different schemas per source (different column names for same concept)
- Conflicting customer IDs (4 different ID schemes)
- Encoding problem: loyalty data has Latin-1 encoded names with accented chars
- Non-obvious duplicates: same person, slightly different spellings
- Phone formats inconsistent (with/without dashes, country code, parentheses)
- Date formats inconsistent (MM/DD/YYYY vs YYYY-MM-DD vs epoch ms)
- Null handling: some sources use empty string, some use "NULL", some use None
- Amount precision varies (cents vs dollars)
- Merged company records: AcmeCorp customers mixed in with different ID prefix
"""

import os
import csv
import json
import random
import pandas as pd
from faker import Faker
from datetime import datetime, timedelta
import hashlib

fake = Faker()
Faker.seed(42)
random.seed(42)

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCES_DIR = os.path.join(BASE, "data", "sources")

os.makedirs(os.path.join(SOURCES_DIR, "pos"), exist_ok=True)
os.makedirs(os.path.join(SOURCES_DIR, "ecommerce"), exist_ok=True)
os.makedirs(os.path.join(SOURCES_DIR, "loyalty"), exist_ok=True)
os.makedirs(os.path.join(SOURCES_DIR, "crm"), exist_ok=True)


# ─────────────────────────────────────────────
# Shared customer pool — same people appear in
# multiple systems with slight variations
# ─────────────────────────────────────────────

def build_customer_pool(n=200):
    customers = []
    for i in range(n):
        first = fake.first_name()
        last = fake.last_name()
        email = fake.email()
        phone = fake.phone_number()
        dob = fake.date_of_birth(minimum_age=18, maximum_age=80)
        addr = fake.address().replace("\n", ", ")
        customers.append({
            "true_first": first,
            "true_last": last,
            "true_email": email,
            "true_phone": phone,
            "true_dob": dob,
            "true_addr": addr,
        })
    return customers


def mangle_name(name, severity=1):
    """Introduce realistic name variation."""
    if severity == 0:
        return name
    ops = [
        lambda s: s.upper(),
        lambda s: s.lower(),
        lambda s: s.replace("a", "á").replace("e", "é"),  # encoding bait
        lambda s: s + " Jr.",
        lambda s: s[:-1] if len(s) > 3 else s,           # truncation
        lambda s: s.replace("son", "sen"),                 # spelling drift
        lambda s: s,                                       # no change (duplicates)
    ]
    return random.choice(ops)(name)


def mangle_phone(phone):
    """Return same phone in wildly different formats."""
    digits = "".join(c for c in phone if c.isdigit())[-10:]
    formats = [
        f"({digits[:3]}) {digits[3:6]}-{digits[6:]}",
        f"{digits[:3]}-{digits[3:6]}-{digits[6:]}",
        f"+1{digits}",
        f"1{digits}",
        digits,
        f"{digits[:3]}.{digits[3:6]}.{digits[6:]}",
    ]
    return random.choice(formats)


# ─────────────────────────────────────────────
# SOURCE 1 — POS (Point of Sale)
# Schema: cust_id (numeric), fname/lname split,
# US phone, MM/DD/YYYY, amount in CENTS
# Problems: no email, phone mangles, some nulls
# ─────────────────────────────────────────────

def generate_pos(customers):
    rows = []
    for i, c in enumerate(customers):
        if random.random() < 0.15:  # 15% have no phone
            phone = ""
        else:
            phone = mangle_phone(c["true_phone"])

        birth = c["true_dob"].strftime("%m/%d/%Y")
        amount_cents = random.randint(100, 50000)

        rows.append({
            "cust_id": f"POS{i+1001:05d}",
            "fname": mangle_name(c["true_first"], severity=random.randint(0, 1)),
            "lname": mangle_name(c["true_last"], severity=random.randint(0, 1)),
            "phone": phone,
            "dob": birth,
            "store_id": random.randint(1, 50),
            "last_purchase_date": fake.date_between(start_date="-2y").strftime("%m/%d/%Y"),
            "total_spend_cents": amount_cents,
            "loyalty_flag": random.choice(["Y", "N", "y", "n", "", "NULL"]),  # inconsistent booleans
        })

    # Inject non-obvious duplicates (same person, different cust_id)
    dupes = random.sample(rows, 15)
    for d in dupes:
        new_row = d.copy()
        new_row["cust_id"] = f"POS{random.randint(9000, 9999):05d}"
        new_row["fname"] = mangle_name(d["fname"], severity=1)
        rows.append(new_row)

    path = os.path.join(SOURCES_DIR, "pos", "customers.csv")
    pd.DataFrame(rows).to_csv(path, index=False)
    print(f"[POS] {len(rows)} rows → {path}")
    return rows


# ─────────────────────────────────────────────
# SOURCE 2 — E-Commerce
# Schema: customer_uuid (UUID), full_name merged,
# email required, ISO 8601 dates, amount in USD float
# Problems: HTML entities in names, some email typos
# ─────────────────────────────────────────────

def generate_ecommerce(customers):
    rows = []
    for i, c in enumerate(customers):
        if random.random() < 0.08:
            email = c["true_email"].replace("@", "@@")  # typo
        else:
            email = c["true_email"]

        # HTML entity in name (encoding artifact from web form)
        full_name = f"{c['true_first']} {c['true_last']}"
        if random.random() < 0.10:
            full_name = full_name.replace("&", "&amp;").replace("<", "&lt;")

        rows.append({
            "customer_uuid": fake.uuid4(),
            "full_name": full_name,
            "email_address": email,
            "phone_number": mangle_phone(c["true_phone"]) if random.random() > 0.2 else None,
            "registration_date": fake.date_time_between(start_date="-3y").isoformat(),
            "last_order_date": fake.date_time_between(start_date="-1y").isoformat(),
            "lifetime_value_usd": round(random.uniform(10, 5000), 2),
            "preferred_category": random.choice(["Electronics", "Clothing", "Food", "HOME", "electronics", "NULL"]),
            "marketing_opt_in": random.choice([True, False, None]),
            "country": random.choice(["US", "USA", "United States", "us", "U.S."]),  # same country, 5 representations
        })

    # Overlap: inject 40 customers that ALSO appear in POS (same person, different UUID)
    overlap_customers = customers[:40]
    for c in overlap_customers:
        rows.append({
            "customer_uuid": fake.uuid4(),
            "full_name": f"{mangle_name(c['true_first'], 1)} {c['true_last']}",
            "email_address": c["true_email"],  # email matches → linkable
            "phone_number": mangle_phone(c["true_phone"]),
            "registration_date": fake.date_time_between(start_date="-3y").isoformat(),
            "last_order_date": fake.date_time_between(start_date="-1y").isoformat(),
            "lifetime_value_usd": round(random.uniform(10, 5000), 2),
            "preferred_category": random.choice(["Electronics", "Clothing", "Food"]),
            "marketing_opt_in": random.choice([True, False]),
            "country": "US",
        })

    path = os.path.join(SOURCES_DIR, "ecommerce", "customers.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(rows, f, indent=2, default=str)
    print(f"[ECOM] {len(rows)} rows → {path}")
    return rows


# ─────────────────────────────────────────────
# SOURCE 3 — Loyalty Program
# Schema: member_id (LYL-XXXXX), first/last,
# email, points, tier
# Problems: FILE IS LATIN-1 ENCODED (not UTF-8!)
#           Names have accented chars that break parsers
# ─────────────────────────────────────────────

def generate_loyalty(customers):
    rows = []
    for i, c in enumerate(customers):
        # Inject accented chars — file will be saved as latin-1
        first = c["true_first"]
        last = c["true_last"]
        if random.random() < 0.25:
            first = first.replace("a", "à").replace("e", "è").replace("o", "ô")

        rows.append({
            "member_id": f"LYL-{i+5000:05d}",
            "first_name": first,
            "last_name": last,
            "email": c["true_email"],
            "phone": mangle_phone(c["true_phone"]),
            "points_balance": random.randint(0, 50000),
            "tier": random.choice(["Bronze", "Silver", "Gold", "Platinum", "BRONZE", "silver"]),
            "join_date": fake.date_between(start_date="-5y").strftime("%Y-%m-%d"),
            "last_activity": fake.date_between(start_date="-1y").strftime("%Y-%m-%d"),
            "opted_out": random.choice(["0", "1", "false", "true", "FALSE", "TRUE"]),
        })

    path = os.path.join(SOURCES_DIR, "loyalty", "members.csv")
    df = pd.DataFrame(rows)
    # ← INTENTIONAL: write as latin-1 to create encoding problem
    df.to_csv(path, index=False, encoding="latin-1")
    print(f"[LOYALTY] {len(rows)} rows → {path}  ⚠ Encoded: latin-1")
    return rows


# ─────────────────────────────────────────────
# SOURCE 4 — CRM (from AcmeCorp merger)
# Schema: CUSTOMER_ID (ACM-XXXXXX), FULL_NAME,
# EMAIL, MOBILE, CREATED_AT (epoch ms!), ACCOUNT_STATUS
# Problems: epoch ms timestamps, ALL CAPS columns,
#           mixed NULL/"" handling, some records have
#           internal Acme IDs instead of real data
# ─────────────────────────────────────────────

def generate_crm(customers):
    rows = []
    base_epoch = int(datetime(2020, 1, 1).timestamp() * 1000)

    for i, c in enumerate(customers):
        ts_created = base_epoch + random.randint(0, 3 * 365 * 24 * 3600 * 1000)
        ts_updated = ts_created + random.randint(0, 365 * 24 * 3600 * 1000)

        full_name = f"{c['true_first']} {c['true_last']}"
        if random.random() < 0.1:
            full_name = "NULL"  # literal string NULL

        rows.append({
            "CUSTOMER_ID": f"ACM-{i+100000:06d}",
            "FULL_NAME": full_name.upper() if random.random() < 0.4 else full_name,
            "EMAIL": c["true_email"] if random.random() > 0.05 else "",
            "MOBILE": mangle_phone(c["true_phone"]),
            "CREATED_AT_EPOCH_MS": ts_created,
            "UPDATED_AT_EPOCH_MS": ts_updated,
            "ACCOUNT_STATUS": random.choice(["active", "ACTIVE", "Active", "inactive", "churned", "CHURNED"]),
            "SEGMENT": random.choice(["A", "B", "C", None, ""]),
            "ACME_INTERNAL_REF": f"ACME-{hashlib.md5(c['true_email'].encode()).hexdigest()[:8].upper()}",
        })

    # Customers who also appear in ecommerce (matching by email)
    overlap = customers[:50]
    for c in overlap:
        ts = base_epoch + random.randint(0, 2 * 365 * 24 * 3600 * 1000)
        rows.append({
            "CUSTOMER_ID": f"ACM-{random.randint(200000, 299999):06d}",
            "FULL_NAME": f"{c['true_first'].upper()} {c['true_last'].upper()}",
            "EMAIL": c["true_email"],
            "MOBILE": mangle_phone(c["true_phone"]),
            "CREATED_AT_EPOCH_MS": ts,
            "UPDATED_AT_EPOCH_MS": ts + 86400000,
            "ACCOUNT_STATUS": "active",
            "SEGMENT": random.choice(["A", "B"]),
            "ACME_INTERNAL_REF": f"ACME-{random.randint(10000,99999)}",
        })

    path = os.path.join(SOURCES_DIR, "crm", "customers.csv")
    pd.DataFrame(rows).to_csv(path, index=False)
    print(f"[CRM]    {len(rows)} rows → {path}")
    return rows


if __name__ == "__main__":
    print("=" * 60)
    print("Generating Fabrikam source data (intentionally messy)...")
    print("=" * 60)
    pool = build_customer_pool(200)
    generate_pos(pool)
    generate_ecommerce(pool)
    generate_loyalty(pool)
    generate_crm(pool)
    print("\nDone. Check data/sources/ for the mess.")
    print("\nKnown issues seeded:")
    print("  • POS:       Phone format chaos, boolean inconsistency, 15 dupes")
    print("  • ECOM:      Email typos, HTML entities, country representation chaos")
    print("  • LOYALTY:   ⚠ Latin-1 encoding — will break naive UTF-8 parsers")
    print("  • CRM:       Epoch ms timestamps, ALL CAPS columns, literal 'NULL' strings")
