"""PURE transformation functions: DataFrame in -> DataFrame out.
No reading, no writing, no streaming here. That is what makes them unit-testable
with a tiny local DataFrame, and reusable for both streaming and batch."""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from airsense.aqi import aqi_category_col, pm25_to_aqi_col, risk_level_col, risk_score_col
from airsense.schemas import EVENT_SCHEMA

# ------------------------------- BRONZE -> parsed -------------------------------
def kafka_to_bronze(df: DataFrame) -> DataFrame:
    """Keep the Kafka message EXACTLY as received (as text) plus Kafka metadata."""
    return df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.to_date("timestamp").alias("ingest_date"),
    )


def parse_events(bronze: DataFrame) -> DataFrame:
    """JSON text -> typed columns. Broken JSON becomes all-NULL columns (never an exception)."""
    parsed = bronze.withColumn("e", F.from_json("raw_json", EVENT_SCHEMA))
    return parsed.select(
        "raw_json",
        "kafka_offset",
        F.trim(F.col("e.city")).alias("city"),
        F.col("e.state").alias("state"),
        F.col("e.latitude").alias("latitude"),
        F.col("e.longitude").alias("longitude"),
        F.to_timestamp("e.observed_at").alias("observed_at"),
        F.col("e.pm2_5").alias("pm2_5"),
        F.col("e.pm10").alias("pm10"),
        F.col("e.nitrogen_dioxide").alias("no2"),
        F.col("e.sulphur_dioxide").alias("so2"),
        F.col("e.carbon_monoxide").alias("co"),
        F.col("e.ozone").alias("o3"),
        F.col("e.us_aqi").alias("us_aqi_api"),
        F.to_timestamp("e.ingested_at").alias("ingested_at"),
    )


# ------------------------------- SILVER rules -----------------------------------
def add_validation(df: DataFrame) -> DataFrame:
    """Adds `reject_reason` (NULL means the row is good)."""
    reasons = F.filter(
        F.array(
            F.when(F.col("city").isNull() | (F.col("city") == ""), F.lit("missing_city")),
            F.when(F.col("observed_at").isNull(), F.lit("bad_or_missing_observed_at")),
            F.when(F.col("pm2_5").isNull(), F.lit("missing_pm2_5")),
            F.when((F.col("pm2_5") < 0) | (F.col("pm2_5") > 1000), F.lit("pm2_5_out_of_range")),
            F.when(F.col("pm10") < 0, F.lit("pm10_negative")),
        ),
        lambda x: x.isNotNull(),  # drop the NULL slots, keep only rules that fired
    )
    return df.withColumn("reject_reason", F.when(F.size(reasons) > 0, F.concat_ws(",", reasons)))


def to_silver(valid: DataFrame) -> DataFrame:
    return valid.select(
        "city", "state", "latitude", "longitude", "observed_at",
        "pm2_5", "pm10", "no2", "so2", "co", "o3", "us_aqi_api",
        pm25_to_aqi_col(F.col("pm2_5")).alias("aqi_pm25"),
        "ingested_at",
    ).withColumn("aqi_category", aqi_category_col(F.col("aqi_pm25"))) \
     .withColumn("silver_ts", F.current_timestamp()) \
     .withColumn("observed_date", F.to_date("observed_at")) \
     .select(  # fixed column order == SILVER_SCHEMA order
        "city", "state", "latitude", "longitude", "observed_at", "pm2_5", "pm10", "no2", "so2", "co", "o3",
        "us_aqi_api", "aqi_pm25", "aqi_category", "ingested_at", "silver_ts", "observed_date",
     )


def dedupe_latest(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """If the same (city, observed_at) arrives twice, keep the most recently ingested copy."""
    from pyspark.sql.window import Window

    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def to_quarantine(invalid: DataFrame) -> DataFrame:
    return invalid.select(
        "raw_json", "reject_reason", "kafka_offset", F.current_timestamp().alias("quarantined_at")
    )


# ------------------------------- GOLD --------------------------------------------
def to_gold_latest(silver: DataFrame) -> DataFrame:
    latest = dedupe_latest(silver, ["city"], "observed_at")
    score = risk_score_col(F.col("aqi_pm25"), F.col("no2"), F.col("o3"))
    return latest.select(
        "city", "state", "observed_at", "pm2_5", "pm10", "no2", "o3", "aqi_pm25", "aqi_category",
        score.alias("risk_score"),
    ).withColumn("risk_level", risk_level_col(F.col("risk_score"))) \
     .withColumn("updated_at", F.current_timestamp())


def window_stats(silver_stream: DataFrame, window: str = "6 hours", slide: str = "1 hour",
                 watermark: str = "3 hours") -> DataFrame:
    """Sliding window (6h long, moves every 1h) per city: average and worst air."""
    return (
        silver_stream.withWatermark("observed_at", watermark)
        .groupBy(F.window("observed_at", window, slide), F.col("city"))
        .agg(
            F.round(F.avg("pm2_5"), 2).alias("avg_pm2_5"),
            F.max("pm2_5").alias("max_pm2_5"),
            F.round(F.avg("aqi_pm25"), 1).alias("avg_aqi"),
            F.max("aqi_pm25").alias("max_aqi"),
            F.count("*").alias("readings"),
        )
        .select(
            "city",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_pm2_5", "max_pm2_5", "avg_aqi", "max_aqi", "readings",
            F.current_timestamp().alias("updated_at"),
        )
    )


def build_alerts(silver: DataFrame) -> DataFrame:
    score = risk_score_col(F.col("aqi_pm25"), F.col("no2"), F.col("o3"))
    scored = silver.withColumn("risk_score", score)
    flagged = scored.filter((F.col("aqi_pm25") >= 151) | (F.col("risk_score") >= 60))
    severity = F.when((F.col("aqi_pm25") >= 201) | (F.col("risk_score") >= 80), "CRITICAL").otherwise("WARNING")
    return flagged.select(
        # same city+time -> same id, so re-processing can never create a duplicate alert
        F.sha2(F.concat_ws("|", F.col("city"), F.col("observed_at").cast("string")), 256).alias("alert_id"),
        "city", "observed_at", "aqi_pm25", "aqi_category", "risk_score",
        severity.alias("severity"),
        F.concat(
            F.col("city"), F.lit(": "), F.col("aqi_category"),
            F.lit(" air (AQI "), F.col("aqi_pm25").cast("string"), F.lit(")"),
        ).alias("message"),
        F.current_timestamp().alias("created_at"),
    )
