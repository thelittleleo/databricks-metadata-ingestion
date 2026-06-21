"""Build gold-layer analytics aggregates from silver Delta tables."""
from pyspark.sql import SparkSession, functions as F


def build_booking_metrics(spark: SparkSession, silver_root: str, gold_root: str) -> None:
    bookings = spark.read.format("delta").load(f"{silver_root}/bookings")
    hotels = spark.read.format("delta").load(f"{silver_root}/hotels")

    # Broadcast the small dimension to avoid a shuffle join.
    enriched = bookings.join(F.broadcast(hotels.select("hotel_id", "country")), "hotel_id", "left")

    daily = enriched.groupBy("booking_date", "country").agg(
        F.count("booking_id").alias("total_bookings"),
        F.round(F.sum("price"), 2).alias("total_revenue"),
        F.round(F.avg("price"), 2).alias("avg_price"),
    )

    (
        daily.write.format("delta")
        .mode("overwrite")
        .partitionBy("booking_date")
        .save(f"{gold_root}/daily_booking_metrics")
    )
