"""Central configuration. Every setting comes from an environment variable so the
same code runs on your laptop, in Docker and on Cloud Run without edits."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    # --- Kafka / Redpanda ---
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:19092"))
    kafka_topic: str = field(default_factory=lambda: _env("KAFKA_TOPIC", "air_quality_raw"))

    # --- Lakehouse (Delta tables on disk) ---
    lakehouse_path: str = field(default_factory=lambda: _env("LAKEHOUSE_PATH", "./data/lakehouse"))
    checkpoint_path: str = field(default_factory=lambda: _env("CHECKPOINT_PATH", "./data/checkpoints"))

    # --- Serving ---
    data_backend: str = field(default_factory=lambda: _env("DATA_BACKEND", "delta"))  # delta | bigquery
    redis_url: str = field(default_factory=lambda: _env("REDIS_URL", "redis://localhost:6379/0"))
    cache_ttl_seconds: int = field(default_factory=lambda: int(_env("CACHE_TTL_SECONDS", "30")))

    # --- BigQuery ---
    bq_project: str = field(default_factory=lambda: _env("BQ_PROJECT", ""))
    bq_dataset: str = field(default_factory=lambda: _env("BQ_DATASET", "airsense"))

    # --- Postgres (pipeline audit log; Cloud SQL in the cloud version) ---
    audit_db_url: str = field(
        default_factory=lambda: _env("AUDIT_DB_URL", "postgresql+psycopg2://airsense:airsense@localhost:5432/airsense")
    )

    # ---- helpers: one place that knows where every table lives ----
    def table(self, layer: str, name: str) -> str:
        """table('silver','air_quality') -> ./data/lakehouse/silver/air_quality"""
        return str(Path(self.lakehouse_path) / layer / name)

    def checkpoint(self, name: str) -> str:
        return str(Path(self.checkpoint_path) / name)


def get_settings() -> Settings:
    return Settings()
