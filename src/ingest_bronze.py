"""Generic, config-driven bronze ingestion: land raw source data into Delta as-is, with audit columns."""
from pyspark.sql import DataFrame, SparkSession, functions as F

from .config_loader import SourceConfig


def ingest_to_bronze(
    spark: SparkSession, cfg: SourceConfig, bronze_root: str, batch_id: str
) -> DataFrame:
    reader = spark.read.format(cfg.format)
    for key, value in cfg.options.items():
        reader = reader.option(key, value)
    df = reader.load(cfg.source_path)

    # Audit columns for lineage / observability.
    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
    )

    target = f"{bronze_root}/{cfg.source_name}"
    (
        df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")   # schema evolution at the raw layer
        .save(target)
    )
    return df
