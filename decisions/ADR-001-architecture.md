# ADR-001 — Medallion Lakehouse Architecture

**Status:** Accepted  
**Date:** 2026-03-26  
**Deciders:** Data Engineering Team  

## Context

Fabrikam Retail has seven source systems. None agree on schema, customer IDs, or even
what a "customer" is. The CDO wants a single source of truth in 90 days. We need an
architecture that:
- Accepts data from heterogeneous sources without transformation blocking ingestion
- Supports iterative refinement of cleansing logic without re-ingesting raw data
- Scales from POC (single box) to production (distributed) without design rewrites
- Enables lineage tracing from a corrupted report value back to the source row

## Options Considered

| Option | Pros | Cons |
|---|---|---|
| Data Warehouse (Snowflake) | Mature, SQL-first | Schema-on-write blocks messy ingestion |
| Data Mesh | Good for org scale | Too much overhead for 90-day deadline |
| **Medallion Lakehouse** | Flexible, incremental, portable | Slightly more pipeline code |
| Flat CSV landing zone | Simple | No lineage, no versioning, analytics dead end |

## Decision

**Medallion Lakehouse** — three layers:

```
┌─────────────────────────────────────────────────────────────────┐
│  SOURCES                                                        │
│  POS (CSV) │ E-Comm (JSON) │ Loyalty (CSV/Latin-1) │ CRM (CSV) │
└────────────┬───────────────────────────────────────────────────-┘
             ▼ ingestion (raw fan-in)
┌────────────────────────────────┐
│  BRONZE LAYER                  │
│  data/lake/bronze/             │
│  • Parquet, partitioned by     │
│    source + ingestion date     │
│  • Schema: as-received + meta  │
│    (_source, _ingest_ts, _file)│
│  • NEVER mutated               │
└────────────┬───────────────────┘
             ▼ silver transform (clean + conform)
┌────────────────────────────────┐
│  SILVER LAYER                  │
│  data/lake/silver/             │
│  • Parquet, conformed schema   │
│  • Deduped within source       │
│  • Encoding fixed              │
│  • Standardised fields         │
│    (phone, date, bool, country)│
│  • Data quality flags attached │
└────────────┬───────────────────┘
             ▼ gold / customer mastering
┌────────────────────────────────┐
│  GOLD LAYER                    │
│  data/lake/gold/ (DuckDB)      │
│  • dim_customer (golden record)│
│  • customer_identities         │
│    (ID mapping across sources) │
│  • fact_transactions           │
│  • confidence scores attached  │
└────────────────────────────────┘
```

## Access Control (Target State)

| Layer | Who Can Read | Who Can Write |
|---|---|---|
| Bronze | Data Engineers | Ingestion pipeline only |
| Silver | Data Engineers, Analysts (supervised) | Transform pipeline only |
| Gold | Analysts, Downstream consumers | Mastering pipeline only |
| Source systems | Ingestion pipeline | (read-only tap) |

## Consequences

**Good:**
- Raw data is always replayable — re-run transforms if logic changes
- Encoding and schema problems live in Silver, not Bronze
- DuckDB can query Parquet directly — no separate catalog service needed for POC

**Bad:**
- More pipeline stages to maintain
- Bronze storage grows indefinitely (add retention policy for prod)

## Follow-on Decisions Needed
- ADR-002: Stack selection (Python vs Spark vs dbt)
- ADR-003: Orchestration (cron vs Airflow vs Prefect)
- ADR-004: Customer matching strategy
