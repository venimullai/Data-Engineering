# Team Fabrikam Data Engineering

## Participants
- mullaiveni.t (Data Engineer, Architect, Tester, PM — all roles via Claude Code)

## Scenario
Scenario 3: Data Engineering — "The Swamp"

## What We Built

A working end-to-end Medallion Lakehouse pipeline for Fabrikam Retail's customer unification problem. Starting from zero, we generated realistic messy source data from 4 systems (POS, E-Commerce, Loyalty, CRM), ingested it through Bronze → Silver → Gold layers, and produced a unified customer golden record with confidence scoring.

The entire pipeline runs from a single command. Bronze ingestion handles encoding problems (Latin-1 Loyalty file), Silver transforms normalize 6 different phone formats, 5 country representations, epoch millisecond timestamps, HTML entities, and literal "NULL" strings. Gold customer mastering uses a 3-tier matching strategy (exact email → phone+name → Jaro-Winkler fuzzy) with explicit survivorship rules, producing 236 golden records from 905 source records.

Data contracts (Pydantic v2) enforce schema and business rules for two downstream consumers — the Analytics team and Marketing Automation. All 17 contract tests pass. A data quality framework catches schema drift, null explosions, and volume anomalies, with configurable FAIL vs WARN thresholds. An orchestrator wraps the whole pipeline with retry logic, SLA tracking, and alerting.

## Challenges Attempted

| # | Challenge | Status | Notes |
|---|---|---|---|
| 1 | The Mess | ✅ Done | 4 sources, latin-1 encoding, epoch timestamps, HTML entities, literal NULLs, 15 non-obvious dupes |
| 2 | The Blueprint | ✅ Done | Medallion Lakehouse, ADRs 001-003, access control table, production migration path |
| 3 | The Intake | ✅ Done | Batch CSV ingestor, CDC stream simulator (JSONL), flaky REST API server + ingestor with retry/backoff |
| 4 | The Customer | ✅ Done | 3-tier matching, Union-Find clustering, survivorship rules, confidence scores, identity mapping table |
| 5 | The Tripwire | ✅ Done | Schema drift, null explosion, volume anomaly checks; FAIL breaks pipeline, WARN alerts only |
| 6 | The Contract | ✅ Done | Pydantic v2 contracts for Analytics + Marketing consumers; 17/17 pytest tests pass |
| 7 | The Catalog | ✅ Done | `catalog/entities.md` — analyst-readable, field descriptions, trust guidance, freshness SLAs |
| 8 | The Clock | ✅ Done | Orchestrator with dependency ordering, retries, SLA tracking, alert logging |
| 9 | The Trace | ⏭ Stretch | `customer_identities.parquet` provides the lineage anchor; full trace query shown in catalog |
| 10 | The Backfill | ⏭ Stretch | Strategy documented in decisions; would partition by year and run in waves |

## Key Decisions

**Medallion Lakehouse over Data Warehouse** — Schema-on-read lets us ingest messy data now, fix it in Silver. Re-running Silver doesn't require re-ingestion. See [decisions/ADR-001-architecture.md](decisions/ADR-001-architecture.md).

**DuckDB over Spark** — POC runs on a single machine. Same SQL semantics, zero cluster setup. Swap to Databricks for production. See [decisions/ADR-002-stack.md](decisions/ADR-002-stack.md).

**Deterministic matching first, fuzzy second** — The hint says don't over-engineer Challenge 4. We did exact email match (tier 1), phone+lastname (tier 2), then Jaro-Winkler only as a fallback. No ML. Runs in seconds. See [decisions/ADR-003-customer-matching.md](decisions/ADR-003-customer-matching.md).

**FAIL vs WARN split** — Quality checks that would propagate bad data into Gold (missing key column, >50% null on critical field) break the pipeline. Everything else warns. This was a conscious trade-off between data freshness and data correctness.

## How to Run It

```bash
# 1. Clone / unzip the repo
# 2. Install dependencies (Python 3.11+, no Docker needed)
python -m pip install -r requirements.txt

# 3. Generate messy source data (Challenge 1)
python data/generate_source_data.py

# 4. Ingest to Bronze layer (Challenge 3)
python ingestion/batch_ingestor.py
python ingestion/rest_api_ingestor.py

# 5. Optional: CDC stream demo (Challenge 3)
python ingestion/cdc_simulator.py demo

# 6. Silver transforms (normalise, clean)
python pipeline/silver_transform.py

# 7. Customer mastering → Golden record (Challenge 4)
python pipeline/gold_customer.py

# 8. Data quality checks (Challenge 5)
python quality/data_quality.py

# 9. Contract tests (Challenge 6)
python -m pytest contracts/test_contracts.py -v

# Run everything via orchestrator (Challenge 8)
python orchestration/run_pipeline.py --skip-generate
```

No Docker required. No cloud. No cluster. Runs on a laptop.

To run the flaky REST API server (optional):
```bash
python -m pip install fastapi uvicorn
python ingestion/rest_api_server.py
# Then in another terminal:
python ingestion/rest_api_ingestor.py --api
```

## If We Had Another Day

1. **The Trace (Challenge 9)** — Wire `customer_identities.parquet` into a proper lineage CLI: given a report value, trace it back to source row + ingest timestamp
2. **The Backfill (Challenge 10)** — Partition 5 years of history by year, run in waves with pause-and-resume; rate-limit the CDC catch-up
3. **Real orchestration** — Replace the Python scheduler with an Airflow DAG; add proper sensors for file arrival
4. **Matching accuracy** — Add phonetic matching (Soundex/Metaphone) for names; run a precision/recall eval against known-good ground truth
5. **Production hardening** — Delta Lake for ACID transactions on Parquet; Unity Catalog for governance; proper secrets management

## How We Used Claude Code

Claude wrote all ~1,500 lines of pipeline code from natural-language descriptions of the problem. The most valuable uses:
- **Data generation**: describing the "bad data" characteristics in plain English and getting code that seeded exactly those problems
- **Jaro-Winkler from scratch**: asked for stdlib-only implementation, got a clean one with no external dependencies
- **Contract tests**: described "producers can't break consumers silently" and got Pydantic models + pytest fixtures that test against real data
- **CLAUDE.md**: used to teach conventions early so subsequent code was consistent throughout

Biggest time save: the Silver transform layer. Describing "fix epoch ms, ALL CAPS columns, Latin-1 encoding, HTML entities" in one prompt produced working, correct code faster than writing it by hand.
