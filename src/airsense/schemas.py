"""Every table schema lives here. Streaming jobs create EMPTY tables from these
before they start, so Spark never complains 'table does not exist yet'."""
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

# What the producer sends (JSON). All timestamps are UTC strings: 'YYYY-MM-DD HH:MM:SS'
EVENT_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("observed_at", StringType()),
    StructField("pm2_5", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("nitrogen_dioxide", DoubleType()),
    StructField("sulphur_dioxide", DoubleType()),
    StructField("carbon_monoxide", DoubleType()),
    StructField("ozone", DoubleType()),
    StructField("us_aqi", DoubleType()),
    StructField("ingested_at", StringType()),
    StructField("source", StringType()),
])

BRONZE_SCHEMA = StructType([
    StructField("kafka_key", StringType()),
    StructField("raw_json", StringType()),
    StructField("kafka_topic", StringType()),
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("kafka_ts", TimestampType()),
    StructField("ingest_date", DateType()),
])

SILVER_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("observed_at", TimestampType()),
    StructField("pm2_5", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("no2", DoubleType()),
    StructField("so2", DoubleType()),
    StructField("co", DoubleType()),
    StructField("o3", DoubleType()),
    StructField("us_aqi_api", DoubleType()),
    StructField("aqi_pm25", IntegerType()),
    StructField("aqi_category", StringType()),
    StructField("ingested_at", TimestampType()),
    StructField("silver_ts", TimestampType()),
    StructField("observed_date", DateType()),
])

QUARANTINE_SCHEMA = StructType([
    StructField("raw_json", StringType()),
    StructField("reject_reason", StringType()),
    StructField("kafka_offset", LongType()),
    StructField("quarantined_at", TimestampType()),
])

GOLD_LATEST_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("observed_at", TimestampType()),
    StructField("pm2_5", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("no2", DoubleType()),
    StructField("o3", DoubleType()),
    StructField("aqi_pm25", IntegerType()),
    StructField("aqi_category", StringType()),
    StructField("risk_score", DoubleType()),
    StructField("risk_level", StringType()),
    StructField("updated_at", TimestampType()),
])

GOLD_WINDOW_SCHEMA = StructType([
    StructField("city", StringType()),
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("avg_pm2_5", DoubleType()),
    StructField("max_pm2_5", DoubleType()),
    StructField("avg_aqi", DoubleType()),
    StructField("max_aqi", IntegerType()),
    StructField("readings", LongType()),
    StructField("updated_at", TimestampType()),
])

GOLD_ALERTS_SCHEMA = StructType([
    StructField("alert_id", StringType()),
    StructField("city", StringType()),
    StructField("observed_at", TimestampType()),
    StructField("aqi_pm25", IntegerType()),
    StructField("aqi_category", StringType()),
    StructField("risk_score", DoubleType()),
    StructField("severity", StringType()),
    StructField("message", StringType()),
    StructField("created_at", TimestampType()),
])
