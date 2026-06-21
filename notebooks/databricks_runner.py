# Databricks notebook source
# MAGIC %md
# MAGIC # Metadata-Driven Ingestion — Databricks Runner
# MAGIC Runs the same `src/` engine on Databricks. On Databricks, Spark + Delta are already
# MAGIC available, so `get_spark()` reuses the active session automatically.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Point Python at the repo
# MAGIC With Databricks Repos, the repo root is already importable. Otherwise, add it to the path.

# COMMAND ----------

import sys

REPO_ROOT = "/Workspace/Repos/<your-user>/databricks-metadata-ingestion"
if REPO_ROOT not in sys.path:
    sys.path.append(REPO_ROOT)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Run the pipeline
# MAGIC Use a DBFS / Unity Catalog volume path for `root` so tables persist.

# COMMAND ----------

from src.pipeline import run

run(
    config_path=f"{REPO_ROOT}/config/sources.json",
    root="dbfs:/tmp/metadata_ingestion/lakehouse",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Inspect results

# COMMAND ----------

display(spark.read.format("delta").load("dbfs:/tmp/metadata_ingestion/lakehouse/silver/bookings"))

# COMMAND ----------

display(spark.read.format("delta").load("dbfs:/tmp/metadata_ingestion/lakehouse/quarantine/bookings"))

# COMMAND ----------

display(spark.read.format("delta").load("dbfs:/tmp/metadata_ingestion/lakehouse/gold/daily_booking_metrics"))
