"""Loads the GOLD Delta tables into BigQuery.
Reads Delta with `deltalake` (delta-rs, no Spark needed) so it is light enough to run
inside an Airflow task. Works with the free BigQuery *sandbox* (no credit card)."""
from __future__ import annotations

import logging

import pandas as pd
from deltalake import DeltaTable
from google.cloud import bigquery

from airsense.config import Settings, get_settings

log = logging.getLogger("bq_loader")


def _read_delta(path: str) -> pd.DataFrame:
    return DeltaTable(path).to_pandas()


def _full_refresh(client: bigquery.Client, df: pd.DataFrame, table_id: str) -> int:
    """Small tables: replace the whole table (simple + idempotent)."""
    if df.empty:
        return 0
    job = client.load_table_from_dataframe(
        df, table_id, job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
    )
    job.result()
    return len(df)


def _merge_alerts(client: bigquery.Client, df: pd.DataFrame, project: str, dataset: str) -> int:
    """Alerts grow forever, so: load into a staging table, then MERGE (insert only new alert_ids)."""
    if df.empty:
        return 0
    staging, target = f"{project}.{dataset}.stg_alerts", f"{project}.{dataset}.gold_alerts"
    client.load_table_from_dataframe(
        df, staging, job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
    ).result()
    client.query(f"CREATE TABLE IF NOT EXISTS `{target}` AS SELECT * FROM `{staging}` WHERE FALSE").result()
    client.query(
        f"""MERGE `{target}` T USING `{staging}` S ON T.alert_id = S.alert_id
            WHEN NOT MATCHED THEN INSERT ROW"""
    ).result()
    return len(df)


def load_gold_to_bigquery(s: Settings | None = None) -> dict[str, int]:
    s = s or get_settings()
    if not s.bq_project:
        raise RuntimeError("BQ_PROJECT is not set")
    client = bigquery.Client(project=s.bq_project)
    client.create_dataset(bigquery.Dataset(f"{s.bq_project}.{s.bq_dataset}"), exists_ok=True)
    base = f"{s.bq_project}.{s.bq_dataset}"
    counts = {
        "gold_city_latest": _full_refresh(client, _read_delta(s.table("gold", "city_latest")), f"{base}.gold_city_latest"),
        "gold_city_window_stats": _full_refresh(
            client, _read_delta(s.table("gold", "city_window_stats")), f"{base}.gold_city_window_stats"),
        "gold_alerts": _merge_alerts(client, _read_delta(s.table("gold", "alerts")), s.bq_project, s.bq_dataset),
    }
    log.info("loaded %s", counts)
    return counts


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print(load_gold_to_bigquery())
