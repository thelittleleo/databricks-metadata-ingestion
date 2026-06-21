"""Apply config-driven data-quality rules.

Valid rows pass through; failing rows are routed to a quarantine set with a human-readable
failure reason, so bad data is observable and recoverable rather than silently dropped.
"""
from pyspark.sql import DataFrame, functions as F

from .config_loader import SourceConfig


def apply_quality(df: DataFrame, cfg: SourceConfig) -> tuple[DataFrame, DataFrame]:
    rules = cfg.dq_rules
    failed = F.lit(False)
    reason = F.lit("")

    for col in rules.get("not_null", []):
        cond = F.col(col).isNull()
        failed = failed | cond
        reason = F.when(cond, F.concat(reason, F.lit(f"{col}_null;"))).otherwise(reason)

    for col in rules.get("positive", []):
        cond = F.col(col) <= 0
        failed = failed | cond
        reason = F.when(cond, F.concat(reason, F.lit(f"{col}_not_positive;"))).otherwise(reason)

    for col, allowed in rules.get("allowed_values", {}).items():
        cond = ~F.col(col).isin(allowed)
        failed = failed | cond
        reason = F.when(cond, F.concat(reason, F.lit(f"{col}_invalid;"))).otherwise(reason)

    flagged = df.withColumn("_dq_failed", failed).withColumn("_dq_reason", reason)
    valid = flagged.filter(~F.col("_dq_failed")).drop("_dq_failed", "_dq_reason")
    quarantine = flagged.filter(F.col("_dq_failed"))
    return valid, quarantine
