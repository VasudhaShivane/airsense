"""API tests: builds a tiny Delta lakehouse with pandas, then calls the endpoints.
Redis is deliberately NOT running -> proves the API still works when the cache is down."""

import pandas as pd
import pytest

pytest.importorskip("deltalake")
pytest.importorskip("fastapi")
from deltalake import write_deltalake  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402


@pytest.fixture()
def client(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    now = pd.Timestamp("2026-11-29 08:00:00")
    write_deltalake(str(lake / "gold/city_latest"), pd.DataFrame([
        {"city": "Pune", "state": "MH", "observed_at": now, "pm2_5": 40.0, "pm10": 50.0, "no2": 10.0, "o3": 20.0,
         "aqi_pm25": 112, "aqi_category": "Unhealthy for Sensitive Groups", "risk_score": 41.0,
         "risk_level": "Moderate", "updated_at": now},
        {"city": "Delhi", "state": "DL", "observed_at": now, "pm2_5": 180.0, "pm10": 200.0, "no2": 80.0, "o3": 30.0,
         "aqi_pm25": 230, "aqi_category": "Very Unhealthy", "risk_score": 70.0, "risk_level": "High",
         "updated_at": now}]))
    write_deltalake(str(lake / "gold/city_window_stats"), pd.DataFrame([
        {"city": "Pune", "window_start": now - pd.Timedelta(hours=h), "window_end": now, "avg_pm2_5": 30.0 + h,
         "max_pm2_5": 50.0, "avg_aqi": 90.0, "max_aqi": 120, "readings": 6, "updated_at": now} for h in range(5)]))
    write_deltalake(str(lake / "gold/alerts"), pd.DataFrame([
        {"alert_id": "a1", "city": "Delhi", "observed_at": now, "aqi_pm25": 230, "aqi_category": "Very Unhealthy",
         "risk_score": 70.0, "severity": "CRITICAL", "message": "Delhi: Very Unhealthy air (AQI 230)",
         "created_at": now}]))
    monkeypatch.setenv("LAKEHOUSE_PATH", str(lake))
    monkeypatch.setenv("DATA_BACKEND", "delta")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:1/0")  # nothing listens here
    from airsense.api.main import app
    with TestClient(app) as c:
        yield c


def test_health_survives_dead_redis(client):
    body = client.get("/health").json()
    assert body["status"] == "ok" and body["redis"] is False


def test_latest_all_and_city(client):
    assert {r["city"] for r in client.get("/aqi/latest").json()} == {"Pune", "Delhi"}
    r = client.get("/aqi/latest/pune")
    assert r.status_code == 200 and r.json()["aqi_pm25"] == 112
    assert "x-served-by" in r.headers and r.headers["x-cache"] == "MISS"


def test_unknown_city_404(client):
    assert client.get("/aqi/latest/atlantis").status_code == 404


def test_trend_and_alerts(client):
    assert len(client.get("/aqi/Pune/trend?hours=3").json()) == 3
    assert client.get("/alerts").json()[0]["severity"] == "CRITICAL"
