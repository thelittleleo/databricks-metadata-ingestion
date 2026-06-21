"""Build the silver layer: clean, deduplicated, MERGE-upserted Delta tables with schema evolution."""
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.window import Window

from .config_loader import SourceConfig


def upsert_to_silver(
    spark: SparkSession, df: DataFrame, cfg: SourceConfig, silver_root: str
) -> None:
    target = f"{silver_root}/{cfg.source_name}"

    # Keep only the latest record per business key (idempotent re-runs).
    w = Window.partitionBy(*cfg.merge_keys).orderBy(F.col("_ingested_at").desc())
    df = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

    # Allow MERGE to evolve the target schema when source columns change.
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    if not DeltaTable.isDeltaTable(spark, target):
        writer = df.write.format("delta").option("mergeSchema", "true")
        if cfg.partition_by:
            writer = writer.partitionBy(*cfg.partition_by)
        writer.mode("overwrite").save(target)
        return

    delta_tbl = DeltaTable.forPath(spark, target)
    condition = " AND ".join(f"t.{k} = s.{k}" for k in cfg.merge_keys)
    (
        delta_tbl.alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
