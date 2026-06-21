"""Create a Spark session with Delta Lake enabled — works both locally and on Databricks."""
from pyspark.sql import SparkSession


def get_spark(app_name: str = "metadata-ingestion") -> SparkSession:
    # On Databricks a Delta-enabled session already exists — reuse it.
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    # Local run: wire up Delta Lake via delta-spark.
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
