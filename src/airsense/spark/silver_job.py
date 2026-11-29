"""SILVER: Bronze (Delta stream) -> parse -> validate -> good rows MERGED into the
silver table, bad rows APPENDED to a quarantine table."""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from airsense.config import Settings, get_settings
from airsense.schemas import QUARANTINE_SCHEMA, SILVER_SCHEMA
from airsense.spark.session import ensure_delta_table, get_spark
from airsense.spark.transforms import add_validation, dedupe_latest, parse_events, to_quarantine, to_silver


def start(spark: SparkSession, s: Settings):
    bronze_path = s.table("bronze", "air_quality_raw")
    silver_path = s.table("silver", "air_quality")
    quarantine_path = s.table("silver", "quarantine")
    ensure_delta_table(spark, silver_path, SILVER_SCHEMA, partition_cols=["observed_date"])
    ensure_delta_table(spark, quarantine_path, QUARANTINE_SCHEMA)

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        checked = add_validation(parse_events(batch_df)).cache()
        try:
            bad = checked.filter(F.col("reject_reason").isNotNull())
            good = checked.filter(F.col("reject_reason").isNull())

            # 1) bad rows -> quarantine (we keep the raw text so a human can debug it)
            to_quarantine(bad).write.format("delta").mode("append").save(quarantine_path)

            # 2) good rows -> dedupe inside the batch, then MERGE (idempotent upsert)
            silver_rows = dedupe_latest(to_silver(good), ["city", "observed_at"], "ingested_at")
            (
                DeltaTable.forPath(spark, silver_path).alias("t")
                .merge(silver_rows.alias("s"), "t.city = s.city AND t.observed_at = s.observed_at")
                .whenNotMatchedInsertAll()   # already have this reading? then do nothing
                .execute()
            )
        finally:
            checked.unpersist()

    return (
        spark.readStream.format("delta").load(bronze_path)
        .writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", s.checkpoint("silver"))
        .trigger(processingTime="10 seconds")
        .queryName("silver_clean")
        .start()
    )


if __name__ == "__main__":
    st = get_settings()
    start(get_spark("airsense-silver"), st).awaitTermination()
