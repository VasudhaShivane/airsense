"""One interface, two storage backends:
   DeltaBackend    -> reads the local lakehouse (free, no cloud account needed)
   BigQueryBackend -> reads the warehouse (used on Cloud Run)
Switch with DATA_BACKEND=delta|bigquery. The API code never knows which one it has."""
from __future__ import annotations

import json
from typing import Protocol

import pandas as pd

from airsense.config import Settings


def _records(df: pd.DataFrame) -> list[dict]:
    # to_json handles NaN/NaT/Timestamps correctly; json.loads gives plain Python types
    return json.loads(df.to_json(orient="records", date_format="iso"))


class Backend(Protocol):
    def latest(self, city: str | None = None) -> list[dict]: ...
    def trend(self, city: str, hours: int) -> list[dict]: ...
    def alerts(self, limit: int) -> list[dict]: ...


class DeltaBackend:
    def __init__(self, s: Settings) -> None:
        self.s = s

    def _df(self, name: str) -> pd.DataFrame:
        from deltalake import DeltaTable

        return DeltaTable(self.s.table("gold", name)).to_pandas()

    def latest(self, city: str | None = None) -> list[dict]:
        df = self._df("city_latest")
        if city:
            df = df[df["city"].str.lower() == city.lower()]
        return _records(df.sort_values("city"))

    def trend(self, city: str, hours: int) -> list[dict]:
        df = self._df("city_window_stats")
        df = df[df["city"].str.lower() == city.lower()].sort_values("window_start").tail(hours)
        return _records(df)

    def alerts(self, limit: int) -> list[dict]:
        df = self._df("alerts").sort_values("observed_at", ascending=False).head(limit)
        return _records(df)


class BigQueryBackend:
    def __init__(self, s: Settings) -> None:
        from google.cloud import bigquery

        self.bq = bigquery
        self.client = bigquery.Client(project=s.bq_project)
        self.ds = f"{s.bq_project}.{s.bq_dataset}"

    def _run(self, sql: str, params: list) -> list[dict]:
        job = self.client.query(sql, job_config=self.bq.QueryJobConfig(query_parameters=params))
        return _records(job.result().to_dataframe())

    def latest(self, city: str | None = None) -> list[dict]:
        sql = f"SELECT * FROM `{self.ds}.gold_city_latest` WHERE (@city IS NULL OR LOWER(city)=LOWER(@city)) ORDER BY city"
        return self._run(sql, [self.bq.ScalarQueryParameter("city", "STRING", city)])

    def trend(self, city: str, hours: int) -> list[dict]:
        sql = (f"SELECT * FROM `{self.ds}.gold_city_window_stats` WHERE LOWER(city)=LOWER(@city) "
               "ORDER BY window_start DESC LIMIT @n")
        rows = self._run(sql, [self.bq.ScalarQueryParameter("city", "STRING", city),
                               self.bq.ScalarQueryParameter("n", "INT64", hours)])
        return list(reversed(rows))

    def alerts(self, limit: int) -> list[dict]:
        sql = f"SELECT * FROM `{self.ds}.gold_alerts` ORDER BY observed_at DESC LIMIT @n"
        return self._run(sql, [self.bq.ScalarQueryParameter("n", "INT64", limit)])


def make_backend(s: Settings) -> Backend:
    return BigQueryBackend(s) if s.data_backend == "bigquery" else DeltaBackend(s)
