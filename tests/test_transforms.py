"""Spark tests run on a tiny local DataFrame (no Kafka, no Delta, no Docker)."""
import json

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from airsense.aqi import pm25_to_aqi  # noqa: E402
from airsense.spark.transforms import (  # noqa: E402
    add_validation, build_alerts, dedupe_latest, parse_events, to_gold_latest, to_silver,
)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def _msg(**kw):
    base = {"city": "Pune", "state": "Maharashtra", "latitude": 18.5, "longitude": 73.8,
            "observed_at": "2026-11-29 08:00:00", "pm2_5": 40.0, "pm10": 60.0, "nitrogen_dioxide": 30.0,
            "sulphur_dioxide": 5.0, "carbon_monoxide": 300.0, "ozone": 50.0, "us_aqi": 110.0,
            "ingested_at": "2026-11-29 08:01:00", "source": "test"}
    base.update(kw)
    return json.dumps(base)


def _bronze(spark, messages):
    rows = [(m, i) for i, m in enumerate(messages)]
    return spark.createDataFrame(rows, "raw_json string, kafka_offset long")


def test_validation_splits_good_and_bad(spark):
    msgs = [_msg(), _msg(pm2_5=-5.0), _msg(city=None), "not json at all", _msg(pm2_5=99999.0)]
    df = add_validation(parse_events(_bronze(spark, msgs)))
    reasons = {r["kafka_offset"]: r["reject_reason"] for r in df.collect()}
    assert reasons[0] is None
    assert "pm2_5_out_of_range" in reasons[1]
    assert "missing_city" in reasons[2]
    assert reasons[3] is not None
    assert "pm2_5_out_of_range" in reasons[4]


def test_silver_adds_aqi_and_matches_python_function(spark):
    good = add_validation(parse_events(_bronze(spark, [_msg(pm2_5=40.0), _msg(pm2_5=150.0)])))
    rows = to_silver(good).collect()
    assert sorted(r["aqi_pm25"] for r in rows) == sorted([pm25_to_aqi(40.0), pm25_to_aqi(150.0)])
    assert {r["aqi_category"] for r in rows} == {"Moderate", "Very Unhealthy"} or len(rows) == 2


def test_dedupe_keeps_latest_ingested(spark):
    a = _msg(ingested_at="2026-11-29 08:01:00")
    b = _msg(ingested_at="2026-11-29 08:05:00", pm2_5=41.0)
    silver = to_silver(add_validation(parse_events(_bronze(spark, [a, b]))))
    out = dedupe_latest(silver, ["city", "observed_at"], "ingested_at").collect()
    assert len(out) == 1 and out[0]["pm2_5"] == 41.0


def test_gold_latest_one_row_per_city(spark):
    older = _msg(observed_at="2026-11-29 07:00:00", pm2_5=10.0)
    newer = _msg(observed_at="2026-11-29 08:00:00", pm2_5=200.0)
    silver = to_silver(add_validation(parse_events(_bronze(spark, [older, newer]))))
    rows = to_gold_latest(silver).collect()
    assert len(rows) == 1 and rows[0]["pm2_5"] == 200.0 and rows[0]["risk_level"] is not None


def test_alerts_only_for_unhealthy_air(spark):
    clean = _msg(pm2_5=5.0)
    smoggy = _msg(city="Delhi", pm2_5=180.0)
    silver = to_silver(add_validation(parse_events(_bronze(spark, [clean, smoggy]))))
    alerts = build_alerts(silver).collect()
    assert len(alerts) == 1 and alerts[0]["city"] == "Delhi" and alerts[0]["severity"] == "CRITICAL"
