"""PRODUCER: pulls air-quality data from the free Open-Meteo API (no key needed)
and publishes one JSON event per city per observation to a Kafka (Redpanda) topic.

Modes
  live    : every --poll seconds fetch the *current* reading for all cities.
  replay  : fetch the last N days of hourly data and stream it FAST (great for demos).
Extras
  --chaos : deliberately sends duplicates and broken records so you can watch the
            Silver layer clean them and the quarantine table fill up.
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from airsense.config import get_settings

log = logging.getLogger("producer")
API = "https://air-quality-api.open-meteo.com/v1/air-quality"
POLLUTANTS = ["pm10", "pm2_5", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone", "us_aqi"]


def load_cities(path: str = "config/cities.yaml") -> list[dict]:
    return yaml.safe_load(Path(path).read_text())["cities"]


def _now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _normalise_time(t: str) -> str:
    """Open-Meteo gives '2026-11-29T08:00' (we ask for GMT). Spark likes '2026-11-29 08:00:00'."""
    return t.replace("T", " ") + ":00"


def _as_list(payload) -> list[dict]:
    # One location -> dict, many locations -> list. Always return a list.
    return payload if isinstance(payload, list) else [payload]


def _request(cities: list[dict], extra: dict) -> list[dict]:
    params = {
        "latitude": ",".join(str(c["lat"]) for c in cities),
        "longitude": ",".join(str(c["lon"]) for c in cities),
        "timezone": "GMT",
        **extra,
    }
    r = requests.get(API, params=params, timeout=30)
    r.raise_for_status()
    return _as_list(r.json())


def fetch_current(cities: list[dict]) -> list[dict]:
    """ONE HTTP call for all cities (keeps us far below the free rate limit)."""
    data = _request(cities, {"current": ",".join(POLLUTANTS)})
    events = []
    for city, block in zip(cities, data, strict=False):
        cur = block.get("current", {})
        if not cur:
            continue
        events.append(_event(city, _normalise_time(cur["time"]), cur, source="open-meteo-current"))
    return events


def fetch_history(cities: list[dict], past_days: int) -> list[dict]:
    data = _request(cities, {"hourly": ",".join(POLLUTANTS), "past_days": past_days, "forecast_days": 1})
    now = _now_str()
    events = []
    for city, block in zip(cities, data, strict=False):
        hourly = block["hourly"]
        for i, t in enumerate(hourly["time"]):
            obs = _normalise_time(t)
            if obs > now:  # skip forecast hours
                continue
            row = {k: hourly[k][i] for k in POLLUTANTS}
            events.append(_event(city, obs, row, source="open-meteo-history"))
    events.sort(key=lambda e: (e["observed_at"], e["city"]))  # time order, like a real stream
    return events


def _event(city: dict, observed_at: str, row: dict, source: str) -> dict:
    return {
        "city": city["name"],
        "state": city["state"],
        "latitude": city["lat"],
        "longitude": city["lon"],
        "observed_at": observed_at,
        "pm2_5": row.get("pm2_5"),
        "pm10": row.get("pm10"),
        "nitrogen_dioxide": row.get("nitrogen_dioxide"),
        "sulphur_dioxide": row.get("sulphur_dioxide"),
        "carbon_monoxide": row.get("carbon_monoxide"),
        "ozone": row.get("ozone"),
        "us_aqi": row.get("us_aqi"),
        "ingested_at": _now_str(),
        "source": source,
    }


def corrupt(event: dict) -> str:
    """Return a deliberately BAD message (as a string) to test data-quality handling."""
    kind = random.choice(["negative", "no_city", "not_json", "absurd"])
    if kind == "negative":
        return json.dumps({**event, "pm2_5": -5.0})
    if kind == "no_city":
        return json.dumps({**event, "city": None})
    if kind == "absurd":
        return json.dumps({**event, "pm2_5": 99999.0})
    return "this is {not json"


def ensure_topic(bootstrap: str, topic: str, partitions: int = 3) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    for _, fut in admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)]).items():
        try:
            fut.result()
            log.info("created topic %s", topic)
        except Exception as exc:  # topic may have been created by someone else meanwhile
            log.warning("topic create: %s", exc)


def publish(producer: Producer, topic: str, key: str, value: str) -> None:
    producer.produce(topic, key=key.encode(), value=value.encode())
    producer.poll(0)  # serve delivery callbacks


def run(args: argparse.Namespace) -> None:
    s = get_settings()
    cities = load_cities(args.cities)
    ensure_topic(s.kafka_bootstrap, s.kafka_topic)
    producer = Producer({"bootstrap.servers": s.kafka_bootstrap, "linger.ms": 50, "enable.idempotence": True})

    def emit(events: list[dict]) -> None:
        for ev in events:
            publish(producer, s.kafka_topic, ev["city"], json.dumps(ev))
            if args.chaos and random.random() < 0.10:  # duplicate (at-least-once delivery)
                publish(producer, s.kafka_topic, ev["city"], json.dumps(ev))
            if args.chaos and random.random() < 0.05:  # bad record
                publish(producer, s.kafka_topic, ev["city"], corrupt(ev))
        producer.flush()

    if args.mode == "replay":
        events = fetch_history(cities, args.days)
        log.info("replaying %d events", len(events))
        for ev in events:
            emit([ev])
            time.sleep(args.delay)
        log.info("replay finished")
        return

    log.info("live mode: polling every %ss", args.poll)
    while True:
        try:
            events = fetch_current(cities)
            emit(events)
            log.info("published %d events", len(events))
        except Exception as exc:  # network blips must not kill the producer
            log.error("poll failed: %s", exc)
        time.sleep(args.poll)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["live", "replay"], default="replay")
    p.add_argument("--days", type=int, default=3, help="replay: how many past days")
    p.add_argument("--delay", type=float, default=0.05, help="replay: seconds between events")
    p.add_argument("--poll", type=int, default=300, help="live: seconds between polls")
    p.add_argument("--chaos", action="store_true", help="inject duplicates and bad records")
    p.add_argument("--cities", default="config/cities.yaml")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run(p.parse_args())


if __name__ == "__main__":
    main()
