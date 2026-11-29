"""BRONZE: Kafka -> Delta, raw and append-only. Zero business logic on purpose:
if a later layer has a bug, we can always rebuild it from Bronze."""
from __future__ import annotations

from pyspark.sql import SparkSession

from airsense.config import Settings, get_settings
from airsense.schemas import BRONZE_SCHEMA
from airsense.spark.session import ensure_delta_table, get_spark
from airsense.spark.transforms import kafka_to_bronze


def start(spark: SparkSession, s: Settings):
    path = s.table("bronze", "air_quality_raw")
    ensure_delta_table(spark, path, BRONZE_SCHEMA, partition_cols=["ingest_date"])

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.kafka_bootstrap)
        .option("subscribe", s.kafka_topic)
        .option("startingOffsets", "earliest")   # only used the FIRST time; after that the checkpoint remembers
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 5000)    # back-pressure: never swallow an unlimited backlog at once
        .load()
    )
    return (
        kafka_to_bronze(raw).writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", s.checkpoint("bronze"))
        .trigger(processingTime="10 seconds")
        .queryName("bronze_ingest")
        .start(path)
    )


if __name__ == "__main__":
    st = get_settings()
    start(get_spark("airsense-bronze"), st).awaitTermination()
