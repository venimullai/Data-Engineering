# CLAUDE.md — Fabrikam Data Engineering Hackathon

## Project Context
Fabrikam Retail unification project. Seven source systems, zero agreement on "customer."
CDO wants a single source of truth in 90 days. This repo is the proof of concept.

## Architecture
**Medallion Lakehouse** — Bronze / Silver / Gold
- **Bronze**: Raw ingested data, never mutated, partitioned by source + date
- **Silver**: Cleaned, schema-conformed, deduplicated records
- **Gold**: Business entities — Customer golden record, product catalog, transactions

**Storage**: DuckDB (local) + Parquet files (portable, Delta-compatible)
**Query Engine**: DuckDB (SQL over Parquet, no Spark needed for POC)
**Orchestration**: Simple Python scheduler (prod → Airflow/Prefect)

## Stack
- Python 3.11+
- DuckDB for analytics engine
- Pandas for data wrangling
- Faker for test data generation
- Pydantic v2 for data contracts
- FastAPI for REST API simulation
- pytest for contract enforcement

## Conventions
- Source data lives in `data/sources/<source_name>/`
- Lake layers: `data/lake/bronze/`, `data/lake/silver/`, `data/lake/gold/`
- One Python file per pipeline stage
- All configs in `config/` as JSON or YAML
- ADRs in `decisions/` with format ADR-NNN-title.md
- Confidence scores are floats 0.0–1.0

## Running the Pipeline
```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Generate source data
python data/generate_source_data.py

# 3. Run ingestion (Bronze layer)
python ingestion/batch_ingestor.py
python ingestion/rest_api_ingestor.py

# 4. Run transformations (Silver layer)
python pipeline/silver_transform.py

# 5. Run customer mastering (Gold layer)
python pipeline/gold_customer.py

# 6. Run quality checks
python quality/data_quality.py

# 7. Run contract tests
pytest contracts/
```

## Key Design Decisions
- DuckDB over Spark: hackathon POC, single node is fine; swap to Spark on Databricks for prod
- Python over dbt: more control for custom matching logic in Challenge 4
- Medallion over Data Vault: simpler, faster to stand up, CDO wants results in 90 days

## Survivorship Rules (Challenge 4)
When merging customer records, prefer in priority order:
1. CRM (most recently updated)
2. E-commerce (has email, reliable)
3. Loyalty (good phone data)
4. POS (last resort, often incomplete)
