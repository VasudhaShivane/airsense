d# AirSense - Real-time Air-Quality Lakehouse (Medallion Architecture)

> A production-style data engineering project built **only with free tools**.
> It streams live air-quality data for 10 Indian cities through **Kafka (Redpanda) -> PySpark Structured Streaming -> Delta Lake (Bronze / Silver / Gold) -> BigQuery -> a load-balanced FastAPI service**, orchestrated by **Airflow** and shipped with **GitLab CI/CD**.

![architecture](docs/architecture.png)





## 1. The idea in simple words

Air pollution data is published every hour. Imagine you work for a health app that must **warn users in Delhi the moment the air becomes dangerous**.

1. Data arrives continuously (a **stream**), sometimes duplicated or broken.
2. We must keep the raw data forever, clean it, and compute business answers: *"What is the air like now?", "Was the last 6 hours worse than normal?", "Should we send an alert?"*
3. Thousands of app users will ask these questions, so the answers must be served **fast and reliably** (caching + load balancing).





