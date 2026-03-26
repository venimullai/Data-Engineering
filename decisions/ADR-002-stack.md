# ADR-002 — Stack Selection

**Status:** Accepted  
**Date:** 2026-03-26  

## Context

Need to pick a processing stack that:
1. Any engineer can run locally with zero infrastructure
2. Is production-promotable (not just a notebook hack)
3. Handles the encoding, schema, and matching challenges in Scenario 3

## Decision

**Python + DuckDB + Parquet + Pydantic**

| Component | Choice | Rationale |
|---|---|---|
| Processing | Python + Pandas | Universal, readable, team knows it |
| Analytics Engine | DuckDB | SQL over Parquet, zero infra, Spark-compatible API surface |
| Storage format | Parquet | Columnar, compressed, works with every modern tool |
| Data contracts | Pydantic v2 | Type-safe, fast, generates JSON Schema |
| REST API sim | FastAPI | Realistic flaky API simulation |
| Orchestration | Python `schedule` (POC) → Airflow | Simple now, industry standard later |
| Quality checks | Custom + Great Expectations patterns | No GE dependency overhead for POC |

## Production Migration Path

```
POC (this repo)           → Production
──────────────────────────────────────
DuckDB (local Parquet)    → Delta Lake on ADLS / S3
Python scripts            → Databricks notebooks / dbt models
Python schedule           → Apache Airflow or Prefect
File-based Parquet        → Unity Catalog / AWS Glue Catalog
Manual quality checks     → Great Expectations or Soda Core
```

## Consequences

Running the full pipeline requires only `pip install -r requirements.txt`.
No Docker required for the pipeline itself. Docker Compose provided for optional
Airflow UI and the flaky REST API service.
