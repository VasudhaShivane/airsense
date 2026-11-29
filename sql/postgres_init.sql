-- Runs once when the Postgres container is first created.
-- (In the cloud version this table lives in Cloud SQL for PostgreSQL.)
CREATE DATABASE airflow;           -- Airflow's own bookkeeping
\connect airsense
CREATE TABLE IF NOT EXISTS pipeline_audit (
    id           BIGSERIAL PRIMARY KEY,
    run_ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
    dag_run_id   TEXT,
    task         TEXT NOT NULL,
    status       TEXT NOT NULL,           -- SUCCESS | FAILED | SKIPPED
    rows_checked BIGINT,
    details      JSONB
);
CREATE INDEX IF NOT EXISTS idx_audit_run_ts ON pipeline_audit (run_ts DESC);
