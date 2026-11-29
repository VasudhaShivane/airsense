"""Builds the one SparkSession every job uses, with Delta Lake and Kafka support."""
from __future__ import annotations

import os

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

SPARK_VERSION = os.getenv("SPARK_VERSION", "3.5.1")
KAFKA_PKG = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"


def get_spark(app_name: str = "airsense") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")  # never let the laptop timezone leak into data
        .config("spark.sql.shuffle.partitions", "4")  # default 200 is absurd for tiny streams
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.ivy", os.getenv("IVY_DIR", "/tmp/.ivy2"))  # where downloaded jars are cached
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PKG]).getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def ensure_delta_table(spark: SparkSession, path: str, schema: StructType, partition_cols=None) -> None:
    """Create an EMPTY Delta table if it does not exist (safe to call every start-up)."""
    if DeltaTable.isDeltaTable(spark, path):
        return
    writer = spark.createDataFrame([], schema).write.format("delta")
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    writer.save(path)
