"""AIRFLOW DAG - the BATCH side of the platform (streaming jobs run continuously on their own).
Hourly: freshness check -> data-quality checks -> compact Delta files -> BigQuery load -> audit.
Locally this runs on free open-source Airflow in Docker. The SAME file can be dropped into a
Cloud Composer bucket unchanged (Composer is just managed Airflow, but it is not free)."""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import ShortCircuitOperator

DEFAULT_ARGS = {"owner": "data-eng", "retries": 2, "retry_delay": timedelta(minutes=2)}


def _audit(task_name: str, status: str, rows: int | None = None, details: dict | None = None, run_id: str = "") -> None:
    """Write one line to the Postgres audit table. Never let auditing crash the pipeline."""
    try:
        from sqlalchemy import create_engine, text

        from airsense.config import get_settings

        eng = create_engine(get_settings().audit_db_url)
        with eng.begin() as c:
            c.execute(
                text("INSERT INTO pipeline_audit (dag_run_id, task, status, rows_checked, details) "
                     "VALUES (:r, :t, :s, :n, CAST(:d AS JSONB))"),
                {"r": run_id, "t": task_name, "s": status, "n": rows, "d": json.dumps(details or {})},
            )
    except Exception as exc:  # noqa: BLE001
        print(f"audit write failed: {exc}")


@dag(
    dag_id="airsense_batch",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["airsense", "medallion"],
)
def airsense_batch():
    @task
    def freshness_check(**ctx) -> str:
        """Is the pipeline alive? Silver's newest reading must be < MAX_STALE_HOURS old."""
        import pandas as pd
        from deltalake import DeltaTable

        from airsense.config import get_settings

        s = get_settings()
        df = DeltaTable(s.table("silver", "air_quality")).to_pandas(columns=["observed_at"])
        if df.empty:
            _audit("freshness_check", "FAILED", 0, {"reason": "silver is empty"}, ctx["run_id"])
            raise ValueError("Silver table is empty - is the streaming job running?")
        newest = pd.to_datetime(df["observed_at"].max(), utc=True)
        age_h = (pd.Timestamp.now(tz="UTC") - newest).total_seconds() / 3600
        limit = float(os.getenv("MAX_STALE_HOURS", "72"))  # high default so replay demos pass
        _audit("freshness_check", "SUCCESS" if age_h <= limit else "FAILED", len(df),
               {"age_hours": round(age_h, 2)}, ctx["run_id"])
        if age_h > limit:
            raise ValueError(f"Silver is {age_h:.1f}h old (limit {limit}h)")
        return "fresh"

    @task
    def quality_checks(_: str, **ctx) -> dict:
        """Cheap data-quality gate on Silver. Fails the DAG (and stops BigQuery load) if data is bad."""
        from deltalake import DeltaTable

        from airsense.config import get_settings

        df = DeltaTable(get_settings().table("silver", "air_quality")).to_pandas()
        total = len(df)
        dupes = int(df.duplicated(["city", "observed_at"]).sum())
        null_pm = int(df["pm2_5"].isna().sum())
        result = {"rows": total, "duplicates": dupes, "null_pm2_5": null_pm}
        ok = dupes == 0 and null_pm == 0
        _audit("quality_checks", "SUCCESS" if ok else "FAILED", total, result, ctx["run_id"])
        if not ok:
            raise ValueError(f"Data quality failed: {result}")
        return result

    @task
    def compact_delta(_: dict, **ctx) -> None:
        """Streaming writes many tiny files. Merge them into bigger ones so reads stay fast."""
        from deltalake import DeltaTable

        from airsense.config import get_settings

        s = get_settings()
        for layer, name in [("silver", "air_quality"), ("gold", "city_window_stats"), ("gold", "alerts")]:
            try:
                DeltaTable(s.table(layer, name)).optimize.compact()
            except Exception as exc:  # a commit conflict with the streaming writer is harmless: retry next hour
                print(f"compact skipped for {layer}.{name}: {exc}")
        _audit("compact_delta", "SUCCESS", None, {}, ctx["run_id"])

    def _bq_enabled() -> bool:
        return os.getenv("BQ_ENABLED", "false").lower() == "true"

    gate = ShortCircuitOperator(task_id="bigquery_enabled", python_callable=_bq_enabled)

    @task
    def load_bigquery(**ctx) -> dict:
        from airsense.warehouse.bq_loader import load_gold_to_bigquery

        counts = load_gold_to_bigquery()
        _audit("load_bigquery", "SUCCESS", sum(counts.values()), counts, ctx["run_id"])
        return counts

    checked = quality_checks(freshness_check())
    compacted = compact_delta(checked)
    compacted >> gate >> load_bigquery()


airsense_batch()
