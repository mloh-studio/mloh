from pyspark import pipelines as dp
from pyspark.sql import functions as F

bronze_schema = spark.conf.get("bronze_schema")


@dp.table(comment="Every booking change once, typed and checked. New bronze rows are read once and appended.")
@dp.expect_or_drop("positive_amount", "total_amount > 0")
def booking_updates_clean():
    return (
        spark.readStream.table(f"{bronze_schema}.booking_updates")
        # Watermark on load time, not updated_at: late rows carry old dates and would be dropped.
        .withWatermark("_loaded_at", "7 days")
        .dropDuplicatesWithinWatermark(["booking_id", "booking_update_id"])
        .select(
            "booking_update_id", "booking_id", "user_id", "property_id",
            "check_in", "check_out", "guests_count",
            F.col("total_amount").cast("decimal(12,2)").alias("total_amount"),
            "status", "created_at", "updated_at", "_loaded_at",
        )
    )
