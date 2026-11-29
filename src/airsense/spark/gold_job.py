"""GOLD: Silver (Delta stream) -> three business-ready tables.
  gold/city_latest        newest reading per city + risk score   (MERGE upsert)
  gold/city_window_stats  6-hour sliding averages per city        (MERGE upsert)
  gold/alerts             unhealthy-air alerts                    (MERGE insert-only)"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from airsense.config import Settings, get_settings
from airsense.schemas import GOLD_ALERTS_SCHEMA, GOLD_LATEST_SCHEMA, GOLD_WINDOW_SCHEMA
from airsense.spark.session import ensure_delta_table, get_spark
from airsense.spark.transforms import build_alerts, to_gold_latest, window_stats


def start(spark: SparkSession, s: Settings):
    silver_path = s.table("silver", "air_quality")
    latest_path = s.table("gold", "city_latest")
    window_path = s.table("gold", "city_window_stats")
    alerts_path = s.table("gold", "alerts")
    ensure_delta_table(spark, latest_path, GOLD_LATEST_SCHEMA)
    ensure_delta_table(spark, window_path, GOLD_WINDOW_SCHEMA)
    ensure_delta_table(spark, alerts_path, GOLD_ALERTS_SCHEMA)

    def silver_stream() -> DataFrame:
        return spark.readStream.format("delta").load(silver_path)

    # ---- 1. latest per city -------------------------------------------------
    def upsert_latest(batch_df: DataFrame, _id: int) -> None:
        if batch_df.isEmpty():
            return
        (
            DeltaTable.forPath(spark, latest_path).alias("t")
            .merge(to_gold_latest(batch_df).alias("s"), "t.city = s.city")
            .whenMatchedUpdateAll(condition="s.observed_at >= t.observed_at")  # never go backwards in time
            .whenNotMatchedInsertAll()
            .execute()
        )

    q1 = (
        silver_stream().writeStream.foreachBatch(upsert_latest)
        .option("checkpointLocation", s.checkpoint("gold_latest")).queryName("gold_latest")
        .trigger(processingTime="10 seconds").start()
    )

    # ---- 2. sliding-window statistics --------------------------------------
    def upsert_windows(batch_df: DataFrame, _id: int) -> None:
        if batch_df.isEmpty():
            return
        (
            DeltaTable.forPath(spark, window_path).alias("t")
            .merge(batch_df.alias("s"), "t.city = s.city AND t.window_start = s.window_start")
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        )

    q2 = (
        window_stats(silver_stream()).writeStream.outputMode("update")
        .foreachBatch(upsert_windows)
        .option("checkpointLocation", s.checkpoint("gold_windows")).queryName("gold_windows")
        .trigger(processingTime="10 seconds").start()
    )

    # ---- 3. alerts ------------------------------------------------------------
    def insert_alerts(batch_df: DataFrame, _id: int) -> None:
        alerts = build_alerts(batch_df)
        if alerts.isEmpty():
            return
        (
            DeltaTable.forPath(spark, alerts_path).alias("t")
            .merge(alerts.dropDuplicates(["alert_id"]).alias("s"), "t.alert_id = s.alert_id")
            .whenNotMatchedInsertAll().execute()
        )

    q3 = (
        silver_stream().writeStream.foreachBatch(insert_alerts)
        .option("checkpointLocation", s.checkpoint("gold_alerts")).queryName("gold_alerts")
        .trigger(processingTime="10 seconds").start()
    )
    return [q1, q2, q3]


if __name__ == "__main__":
    st = get_settings()
    sp = get_spark("airsense-gold")
    start(sp, st)
    sp.streams.awaitAnyTermination()
