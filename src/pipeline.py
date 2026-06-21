"""End-to-end orchestration: for every source in the config, run bronze -> DQ -> silver, then build gold."""
import argparse
from datetime import datetime, timezone

from .build_gold import build_booking_metrics
from .config_loader import load_sources
from .data_quality import apply_quality
from .ingest_bronze import ingest_to_bronze
from .spark_session import get_spark
from .transform_silver import upsert_to_silver


def run(config_path: str = "config/sources.json", root: str = "lakehouse") -> None:
    spark = get_spark()
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")

    bronze_root = f"{root}/bronze"
    silver_root = f"{root}/silver"
    quarantine_root = f"{root}/quarantine"
    gold_root = f"{root}/gold"

    for cfg in load_sources(config_path):
        print(f"[bronze]  {cfg.source_name}")
        bronze_df = ingest_to_bronze(spark, cfg, bronze_root, batch_id)

        print(f"[dq]      {cfg.source_name}")
        valid, quarantine = apply_quality(bronze_df, cfg)
        bad = quarantine.count()
        if bad:
            print(f"          -> {bad} row(s) quarantined")
            (
                quarantine.write.format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .save(f"{quarantine_root}/{cfg.source_name}")
            )

        print(f"[silver]  {cfg.source_name}")
        upsert_to_silver(spark, valid, cfg, silver_root)

    print("[gold]    daily_booking_metrics")
    build_booking_metrics(spark, silver_root, gold_root)
    print("Pipeline complete.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Metadata-driven ingestion pipeline")
    parser.add_argument("--config", default="config/sources.json")
    parser.add_argument("--root", default="lakehouse")
    args = parser.parse_args()
    run(args.config, args.root)
