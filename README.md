# Metadata-Driven Ingestion Framework

A **config-driven data ingestion framework** built with **PySpark** and **Delta Lake**, designed to run on **Databricks**. New data sources are onboarded by adding a single entry to a metadata config — **not by writing new code**. Data flows through a **medallion (bronze → silver → gold)** architecture with embedded **data-quality checks** and a **bad-record quarantine**.

> Built to demonstrate production data-engineering patterns: metadata-driven onboarding, incremental MERGE upserts, schema evolution, and data quality as a first-class concern — not an afterthought.

---

## Architecture

```
            ┌──────────────── config/sources.json (metadata) ────────────────┐
            │ source_name | path | format | load_type | merge_keys | dq_rules │
            └───────────────────────────────┬────────────────────────────────┘
                                             │  generic engine reads config
   file sources                              ▼
   (CSV / JSON)                   ┌────────────────────┐
        │                         │   INGEST ENGINE     │
        └────────────────────────►│   (one codebase)    │
                                  └──────────┬──────────┘
                                             ▼
   ┌──────────────┐   data quality   ┌──────────────┐   business agg   ┌──────────────┐
   │   BRONZE     │ ───────────────► │   SILVER     │ ───────────────► │    GOLD      │
   │ raw + audit  │   valid rows     │ clean, typed │                  │ analytics    │
   │ Delta        │                  │ MERGE upsert │                  │ Delta        │
   └──────────────┘                  └──────────────┘                  └──────────────┘
         │                                  
         │ failing rows                     
         ▼                                  
   ┌──────────────┐
   │ QUARANTINE   │  bad records + failure reason
   │ Delta        │
   └──────────────┘
```

---

## Key features

| Feature | How |
|---|---|
| **Metadata-driven onboarding** | Add a source = add one JSON entry in `config/sources.json`. No code change. |
| **Medallion architecture** | Bronze (raw + audit) → Silver (clean, MERGE-upserted) → Gold (aggregates), all Delta Lake. |
| **Incremental MERGE upserts** | Silver uses Delta `MERGE` keyed on configurable `merge_keys`, with latest-record dedup. |
| **Schema evolution** | `mergeSchema` / `autoMerge` so new/changed columns flow through without breaking. |
| **Data quality + quarantine** | Rules (`not_null`, `positive`, `allowed_values`) from config; failing rows routed to a quarantine table with a failure reason. |
| **Audit lineage** | Every bronze row tagged with `_ingested_at`, `_source_file`, `_batch_id`. |
| **Runs locally and on Databricks** | Same code; uses `delta-spark` locally, the built-in session on Databricks. |

---

## Onboarding a new source (the whole point)

To add a new dataset, append one object to `config/sources.json` — no code:

```json
{
  "source_name": "payments",
  "source_path": "data/landing/payments/",
  "format": "csv",
  "options": { "header": "true", "inferSchema": "true" },
  "load_type": "incremental",
  "merge_keys": ["payment_id"],
  "partition_by": ["payment_date"],
  "dq_rules": {
    "not_null": ["payment_id", "amount"],
    "positive": ["amount"]
  }
}
```

The generic engine picks it up on the next run and lands it through bronze → DQ → silver automatically.

---

## Quickstart (local)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Run the full pipeline for every source in the config
python -m src.pipeline --config config/sources.json
```

Outputs land in `lakehouse/{bronze,silver,quarantine,gold}/` as Delta tables.

Inspect results:
```python
from src.spark_session import get_spark
spark = get_spark()
spark.read.format("delta").load("lakehouse/silver/bookings").show()
spark.read.format("delta").load("lakehouse/quarantine/bookings").show(truncate=False)
spark.read.format("delta").load("lakehouse/gold/daily_booking_metrics").show()
```

On **Databricks**: import `notebooks/databricks_runner.py` as a notebook and run it; it calls the same `src/` modules.

---

## Demo scenarios

The sample data is seeded to demonstrate three behaviors:

1. **Data quality / quarantine** — `bookings` includes a negative price, an invalid status, and a null hotel_id; these are diverted to `quarantine/bookings` with reasons while clean rows proceed to silver.
2. **Incremental MERGE** — re-running with a new bookings file upserts changed records by `booking_id` instead of duplicating.
3. **Schema evolution** — adding a new column to a source file flows through to silver via `mergeSchema`.

---

## Repo structure

```
.
├── config/
│   └── sources.json          # metadata config — the control plane
├── src/
│   ├── spark_session.py      # Delta-enabled Spark (local + Databricks)
│   ├── config_loader.py      # load + validate source configs
│   ├── ingest_bronze.py      # generic bronze ingestion
│   ├── data_quality.py       # config-driven DQ rules + quarantine
│   ├── transform_silver.py   # MERGE upsert + schema evolution + dedup
│   ├── build_gold.py         # business aggregates
│   └── pipeline.py           # bronze → DQ → silver → gold orchestration
├── data/landing/             # sample source data
├── notebooks/
│   └── databricks_runner.py  # Databricks notebook entry point
├── requirements.txt
└── README.md
```

---

## Design decisions

- **Metadata over code.** Onboarding logic is data, not Python. Adding sources doesn't grow the codebase or risk regressions — the core engine stays small and tested.
- **Quarantine, don't drop.** Bad rows are preserved with a reason, so data quality is observable and recoverable rather than silently lost.
- **Idempotent silver.** MERGE on business keys + latest-record dedup means re-runs and backfills are safe to repeat.
- **Bronze keeps raw.** The raw layer is the immutable source of truth, enabling reprocessing of silver/gold after logic changes.

---

## Tech

PySpark · Delta Lake (MERGE, schema evolution, partitioning) · Databricks · Python · medallion architecture
