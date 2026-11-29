d# AirSense - Real-time Air-Quality Lakehouse (Medallion Architecture)

> A production-style data engineering project built **only with free tools**.
> It streams live air-quality data for 10 Indian cities through **Kafka (Redpanda) -> PySpark Structured Streaming -> Delta Lake (Bronze / Silver / Gold) -> BigQuery -> a load-balanced FastAPI service**, orchestrated by **Airflow** and shipped with **GitLab CI/CD**.

![architecture](docs/architecture.png)

*(Editable version: `docs/architecture.svg`)*

---

## 0. Read this first (honest notes)

* **Everything runs locally for free, with no credit card.** Docker + the free tools below are enough.
* **Cloud pieces are optional.** BigQuery "sandbox" is free without a card. Cloud Run / App Engine / Cloud Build are inside GCP's free tier but **GCP requires a billing account (card) to enable them**. Set a budget alert of Rs 100 and you are safe.
* **Cloud Composer and Cloud SQL are NOT free**, so the project uses their free equivalents: open-source **Airflow** in Docker (the DAG file works unchanged on Composer) and **PostgreSQL** in Docker (SQLAlchemy URL changes to point to Cloud SQL, nothing else).
* The pure logic (AQI maths, validation, MERGE inputs, API, caching) has automated tests. The Kafka/Delta wiring needs Docker and internet to download JARs on first run; see Troubleshooting if something fails.

---

## 1. The idea in simple words

Air pollution data is published every hour. Imagine you work for a health app that must **warn users in Delhi the moment the air becomes dangerous**.

1. Data arrives continuously (a **stream**), sometimes duplicated or broken.
2. We must keep the raw data forever, clean it, and compute business answers: *"What is the air like now?", "Was the last 6 hours worse than normal?", "Should we send an alert?"*
3. Thousands of app users will ask these questions, so the answers must be served **fast and reliably** (caching + load balancing).

That is exactly what this project does.

---

## 2. What is the Medallion architecture? (Bronze / Silver / Gold)

Think of refining metal:

| Layer | Meaning | In this project | Rule |
|---|---|---|---|
| **Bronze** | Raw ore. Exactly what arrived. | `bronze/air_quality_raw` - the raw JSON text + Kafka offset/partition/time | Never change or clean it. If any later step has a bug, replay from Bronze. |
| **Silver** | Cleaned metal. Trusted, typed, de-duplicated. | `silver/air_quality` + `silver/quarantine` | Bad rows go to quarantine (with the reason), good rows are MERGED (no duplicates ever). |
| **Gold** | Finished jewellery. Business-ready answers. | `gold/city_latest`, `gold/city_window_stats`, `gold/alerts` | Small, fast, easy to query. Dashboards and APIs read only Gold. |

Why bother? **Reprocessing, auditing and debugging become easy**, and every layer has one clear job.

---

## 3. Tech stack and WHY each tool was chosen

| Tool | What it is (beginner words) | Why it is used here |
|---|---|---|
| **Open-Meteo Air Quality API** | A free weather/air website with an API, no key needed | Real data, hourly updates, one call returns all cities |
| **Python 3.11** | Programming language | Producer, API, DAG, tests |
| **Redpanda** | A Kafka-compatible message queue in one small program | Kafka is the industry standard queue. Redpanda speaks the same protocol but needs far less RAM, so it runs on a laptop. Everything you learn transfers to Kafka. |
| **Apache Kafka concepts** (topic, partition, offset) | A durable, ordered log of messages | Decouples the producer from Spark: if Spark is down, no data is lost |
| **PySpark Structured Streaming** | Spark's engine for continuous data, written in Python | Required skill for the role. Same code style for batch and streaming |
| **Delta Lake** | Parquet files + a transaction log | Gives database-like features on files: **ACID, MERGE, schema enforcement, time travel**. You already hold the Databricks cert, so this is your home turf |
| **delta-rs (`deltalake` Python package)** | Reads Delta without Spark | API and Airflow need to *read* Delta quickly without starting a heavy JVM |
| **BigQuery** | Google's serverless warehouse | Free sandbox (10 GB storage, 1 TB queries / month). Used for analytics + dashboards |
| **FastAPI** | Modern Python web framework | Fast, automatic docs at `/docs`, type validation |
| **Redis** | In-memory key-value store | Cache hot answers (30 s) so the warehouse is not hit by every request |
| **nginx** | Web server / reverse proxy | Acts as the **load balancer** across 3 API copies + rate limiter |
| **Airflow** | Workflow scheduler (DAGs) | Runs the hourly batch side: checks, compaction, BigQuery load, audit |
| **PostgreSQL** | Relational DB | Pipeline audit log (stands in for **Cloud SQL**) and Airflow metadata |
| **Docker + Compose** | Packages each tool in a container | One command starts everything the same way on any machine |
| **GitLab CI/CD** | Automatic pipeline on every push | Lint, test, validate DAGs, build, deploy (matches your resume stack) |
| **Cloud Run / App Engine** | Serverless hosting | Deploy the same API container to GCP |
| **pytest + ruff** | Testing and code-style checking | Proof that the code works; shows engineering discipline |

---

## 4. Folder structure

```
airsense/
|-- README.md                      <- you are here
|-- INTERVIEW_QUESTIONS.md         <- 60+ interview questions with answers about this project
|-- docs/architecture.svg|png     <- the architecture diagram
|-- config/cities.yaml             <- list of cities to watch
|-- src/airsense/
|   |-- config.py                  <- all settings in one place (environment variables)
|   |-- aqi.py                     <- AQI + risk-score maths (Python AND Spark versions)
|   |-- schemas.py                 <- the column layout of every table
|   |-- producer/open_meteo_producer.py   <- fetches data, sends to Kafka
|   |-- spark/session.py           <- creates the SparkSession (Delta + Kafka enabled)
|   |-- spark/transforms.py        <- PURE transformation functions (testable)
|   |-- spark/bronze_job.py        <- Kafka -> Bronze
|   |-- spark/silver_job.py        <- Bronze -> Silver (+ quarantine)
|   |-- spark/gold_job.py          <- Silver -> Gold (3 tables)
|   |-- spark/run_all.py           <- starts the 3 jobs in one JVM (saves RAM)
|   |-- warehouse/bq_loader.py     <- Gold -> BigQuery
|   |-- api/main.py                <- FastAPI endpoints
|   |-- api/cache.py               <- Redis cache-aside helper
|   `-- api/data_access.py         <- reads from Delta OR BigQuery
|-- airflow/dags/airsense_batch_dag.py   <- hourly orchestration
|-- deploy/nginx/nginx.conf        <- load balancer config
|-- deploy/appengine/app.yaml      <- optional App Engine deployment
|-- sql/postgres_init.sql          <- creates the audit table
|-- sql/bigquery_views.sql         <- analytics views for dashboards
|-- tests/                         <- automated tests
|-- Dockerfile, Dockerfile.stream, Dockerfile.airflow
|-- docker-compose.yml, Makefile
|-- .gitlab-ci.yml                 <- CI/CD pipeline
|-- requirements-*.txt, pyproject.toml, .env.example, .gitignore, .dockerignore
```

---

## 5. Step-by-step: what happens to one reading

Example: Delhi, 08:00 UTC, PM2.5 = 180 ug/m3.

1. **Producer** calls Open-Meteo once for all 10 cities, builds a JSON event per city:
   `{"city":"Delhi","observed_at":"2026-11-29 08:00:00","pm2_5":180.0,...}` and sends it to Kafka topic `air_quality_raw` with **key = "Delhi"** (same key -> same partition -> ordered per city).
2. **Bronze job** reads the topic and appends the *untouched* text + Kafka metadata to a Delta table.
3. **Silver job** reads new Bronze rows, then:
   * parses JSON into typed columns (broken JSON becomes NULLs, never a crash),
   * checks rules (`city` present, `pm2_5` between 0 and 1000, valid timestamp...),
   * **bad rows** go to `quarantine` with a `reject_reason`,
   * **good rows** get `aqi_pm25 = 230` and `aqi_category = "Very Unhealthy"` and are **MERGED** into Silver using the key `(city, observed_at)` - if it already exists nothing happens, so duplicates are impossible.
4. **Gold job** reads new Silver rows and maintains three tables:
   * `city_latest`: newest reading per city + risk score (0-100),
   * `city_window_stats`: 6-hour sliding averages (a new window every hour),
   * `alerts`: a row with severity `CRITICAL` for this reading.
5. **Airflow (hourly)** checks freshness and quality, compacts small files, and loads Gold into **BigQuery**. Every step writes a row to the Postgres `pipeline_audit` table.
6. A user calls `GET http://localhost:8080/aqi/latest/Delhi`. **nginx** picks the least busy API copy, which asks **Redis**. On a miss it reads Gold, stores the answer for 30 seconds and returns it. The header `X-Served-By` shows which copy answered; `X-Cache` shows HIT/MISS.

---

## 6. File-by-file explanation (beginner level)

### `config/cities.yaml`
A plain list of city names with latitude/longitude. YAML is a human-friendly config format. Add a city here and the whole pipeline picks it up - no code change.

### `src/airsense/config.py`
Holds every setting (Kafka address, table paths, Redis URL...) as a **dataclass**. Each value is read from an **environment variable** with a sensible default. *Why?* The same code must run on your laptop, inside Docker and on Cloud Run. Changing an environment variable is safer than editing code (this is the "12-factor app" idea). The helper `table("silver","air_quality")` returns the path of a table so no other file hardcodes paths.

### `src/airsense/aqi.py`
Contains the **AQI (Air Quality Index) formula** from US EPA: PM2.5 concentration -> AQI number by linear interpolation inside "breakpoint" bands. It exists twice:
* plain Python functions (`pm25_to_aqi`) used by tests,
* **Spark Column versions** (`pm25_to_aqi_col`) built from the same breakpoint table, used in streaming.
*Why not a Spark UDF?* UDFs run Python row-by-row and are slow; Column expressions run inside Spark's optimised engine. Also includes `risk_score`: 70% PM2.5 + 15% NO2 + 15% ozone, scaled 0-100.

### `src/airsense/schemas.py`
Defines every table's columns and types using Spark `StructType`. *Why:* (1) `from_json` needs a schema to parse text, (2) we create **empty tables** from these before streaming starts, so jobs never fail with "table not found", (3) schema enforcement protects against silently wrong data.

### `src/airsense/producer/open_meteo_producer.py`
The data source. Key ideas:
* **One HTTP call for all cities** (Open-Meteo accepts comma-separated coordinates) -> stays far below free rate limits.
* `--mode live` polls every 5 minutes; `--mode replay` fetches 3 days of history and streams it quickly - perfect for demos and interviews.
* `--chaos` randomly **duplicates** messages (simulating at-least-once delivery) and **injects bad records** (negative values, missing city, non-JSON). This lets you *prove* the quality layer works.
* Uses `confluent-kafka` with `enable.idempotence=True` so retries cannot create duplicates inside Kafka.
* `ensure_topic` creates the topic with 3 partitions.

### `src/airsense/spark/session.py`
Builds the SparkSession: enables Delta (`configure_spark_with_delta_pip`), adds the Kafka connector package, sets timezone to **UTC** (never trust the laptop timezone), and lowers shuffle partitions from 200 to 4 (200 is silly for small data). `ensure_delta_table` creates an empty Delta table if missing.

### `src/airsense/spark/transforms.py` (the heart)
Only **pure functions**: DataFrame in, DataFrame out. No file or Kafka access. That makes them testable with 5 rows of fake data. Functions:
* `kafka_to_bronze` - cast Kafka bytes to text, keep metadata.
* `parse_events` - `from_json` into typed columns.
* `add_validation` - builds a list of failed rules per row into `reject_reason` (NULL = good row).
* `to_silver` - selects columns, adds AQI, category, timestamps.
* `dedupe_latest` - window function `row_number()` keeps the newest copy of duplicates.
* `to_quarantine`, `to_gold_latest`, `window_stats` (6h sliding window with a 3h **watermark**), `build_alerts` (alert id = SHA-256 of city+time so reprocessing cannot create duplicate alerts).

### `src/airsense/spark/bronze_job.py`
Reads Kafka (`readStream`), writes Delta. `startingOffsets=earliest` is used only on the first run; afterwards the **checkpoint** remembers progress. `maxOffsetsPerTrigger` is **back-pressure**: never swallow an unlimited backlog in one go.

### `src/airsense/spark/silver_job.py`
Streams from the Bronze Delta table. Uses **`foreachBatch`**: for every micro-batch we get a normal DataFrame, which lets us (a) write bad rows to quarantine and (b) run a Delta **MERGE** for good rows. MERGE with only `whenNotMatchedInsertAll` makes the job **idempotent**: re-running a batch (after a crash) never creates duplicates.

### `src/airsense/spark/gold_job.py`
Three streaming queries from Silver:
1. `city_latest` - MERGE upsert, with the condition `s.observed_at >= t.observed_at` so a late old reading never overwrites a newer one.
2. `city_window_stats` - sliding-window aggregation in **update** output mode, upserted by `(city, window_start)`.
3. `alerts` - insert-only MERGE.

### `src/airsense/spark/run_all.py`
Starts Bronze, waits 20 s, then Silver and Gold in **one** Spark session (one JVM instead of three = less RAM). In real companies they would be separate deployments.

### `src/airsense/warehouse/bq_loader.py`
Reads Gold Delta tables with `deltalake` and loads BigQuery. Small tables use `WRITE_TRUNCATE` (replace). Alerts are loaded to a **staging table**, then a BigQuery **MERGE** inserts only new `alert_id`s (the standard staging+merge pattern).

### `src/airsense/api/cache.py`
**Cache-aside**: look in Redis; if missing, compute, store with a 30 s TTL. Crucially it is **fail-open**: if Redis is down, the API still answers (slower). A cache must never become a single point of failure. Empty `REDIS_URL` disables caching (used on Cloud Run).

### `src/airsense/api/data_access.py`
One interface (`latest`, `trend`, `alerts`) with two implementations: `DeltaBackend` (local files) and `BigQueryBackend` (cloud, parameterised queries to prevent SQL injection). `DATA_BACKEND` picks one. This is the **strategy pattern**: the API code never changes.

### `src/airsense/api/main.py`
FastAPI app. Endpoints: `/health`, `/aqi/latest`, `/aqi/latest/{city}`, `/aqi/{city}/trend?hours=24`, `/alerts`. A middleware adds `X-Served-By` so you can *see* the load balancer rotating servers. Input validation (`hours` between 1 and 168) is declared with `Query(ge=1, le=168)`.

### `deploy/nginx/nginx.conf`
nginx as **load balancer** (`least_conn`), **rate limiter** (10 req/s per IP, burst 20), and **failure handler** (`max_fails`, `proxy_next_upstream` retries on another server).

### `airflow/dags/airsense_batch_dag.py`
Hourly DAG using the TaskFlow API: `freshness_check -> quality_checks -> compact_delta -> (BigQuery enabled?) -> load_bigquery`. If data is stale or has duplicates, the DAG **fails and stops the load** - bad data never reaches BigQuery. Every task writes to `pipeline_audit`. `ShortCircuitOperator` lets you skip BigQuery when you have no GCP account.

### `sql/postgres_init.sql`, `sql/bigquery_views.sql`
Audit table creation; analytics views (worst cities, daily alert counts, pollution momentum with `LAG` window function).

### `tests/`
* `test_aqi.py` - boundary values of the AQI formula.
* `test_transforms.py` - runs real PySpark on tiny DataFrames: validation, dedupe, latest, alerts.
* `test_api.py` - builds a small Delta lakehouse and calls the API with Redis **down** to prove fail-open.

### `Dockerfile*`, `docker-compose.yml`, `Makefile`, `.gitlab-ci.yml`
* `Dockerfile` - small API image (no Java/Spark). Cloud Run uses it.
* `Dockerfile.stream` - Python + Java 17 for Spark and the producer.
* `Dockerfile.airflow` - official Airflow + our libraries.
* `docker-compose.yml` - defines all services; `Makefile` gives short commands.
* `.gitlab-ci.yml` - lint -> test -> validate DAGs -> build (Cloud Build) -> manual deploy to Cloud Run.

---

## 7. How to run it (all free)

### 7.1 Install once
1. **Docker Desktop** (free for personal use). Give it **at least 6 GB RAM** (Settings -> Resources).
2. **Git**. 3. (Optional, for running tests outside Docker) **Python 3.11 + Java 17**.
4. On Windows use **WSL2** or Git Bash so `make` works; otherwise run the `docker compose` commands shown in the Makefile by hand.

### 7.2 Start
```bash
git clone <your-repo-url> airsense && cd airsense
make init          # creates data folders, copies .env
make infra         # Redpanda + Redis + Postgres
make stream        # builds image, starts Spark (Bronze/Silver/Gold). First run downloads JARs: 2-5 min
make logs          # wait until you see queries running (Ctrl+C to leave logs)
```
In a **second terminal**:
```bash
make replay        # sends 3 days x 10 cities through the pipeline, with duplicates + bad records
```
### 7.3 Look inside the lakehouse
```bash
docker compose exec spark python - <<'PY'
from airsense.spark.session import get_spark
from airsense.config import get_settings
s, sp = get_settings(), get_spark("peek")
for t in [("bronze","air_quality_raw"),("silver","air_quality"),("silver","quarantine"),("gold","city_latest"),("gold","alerts")]:
    df = sp.read.format("delta").load(s.table(*t)); print(t, df.count())
sp.read.format("delta").load(s.table("silver","quarantine")).show(5, False)
PY
```
Expected: Bronze count > Silver count (duplicates + bad rows removed); quarantine shows reasons like `pm2_5_out_of_range`; Silver has **no duplicate** `(city, observed_at)`.

### 7.4 Start the API + load balancer
```bash
make serve
curl -i http://localhost:8080/aqi/latest/Delhi     # note X-Served-By and X-Cache: MISS
curl -i http://localhost:8080/aqi/latest/Delhi     # now X-Cache: HIT
for i in 1 2 3 4 5 6; do curl -s -o /dev/null -D - http://localhost:8080/health | grep -i x-served-by; done   # rotates api1/api2/api3
```
Open http://localhost:8080/docs for the interactive API page.
**Failure demo (great for interviews):** `docker compose stop api2` then repeat the loop - traffic continues on api1/api3. `docker compose stop redis` - API still answers.

### 7.5 Airflow
```bash
make orchestrate
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt   # password for user "admin"
```
Open http://localhost:8081, un-pause `airsense_batch`, click **Trigger**. Check the audit trail:
`docker compose exec postgres psql -U airsense -c "select task,status,rows_checked from pipeline_audit order by id desc limit 10;"`

### 7.6 Real-time mode
`make live` polls the API every 5 minutes (Open-Meteo updates hourly, so repeated identical observations are exactly the duplicates Silver removes).

### 7.7 Optional: BigQuery (free sandbox)
1. Go to console.cloud.google.com -> create a project -> BigQuery -> use the **sandbox** (no card).
2. IAM -> Service Accounts -> create one with roles **BigQuery Data Editor** and **BigQuery Job User** -> Keys -> JSON. Save as `secrets/gcp-key.json` (never commit it; it is in `.gitignore`).
3. Edit `.env`: `BQ_PROJECT=your-project-id`, `BQ_ENABLED=true`. Restart Airflow: `make orchestrate`. Trigger the DAG: tables appear in dataset `airsense`.
4. Paste `sql/bigquery_views.sql` (replace `YOUR_PROJECT`) in the BigQuery console, then build a free **Looker Studio** dashboard on the views.

### 7.8 Optional: deploy API to Cloud Run
1. Enable billing (free tier covers this; add a budget alert), enable APIs: Cloud Run, Cloud Build, Artifact Registry.
2. `gcloud artifacts repositories create airsense --repository-format=docker --location=asia-south1`
3. Push the repo to GitLab. Add CI variables `GCP_PROJECT`, `GCP_REGION`, `GCP_SA_KEY` (File). The service account needs roles Cloud Build Editor, Artifact Registry Writer, Cloud Run Admin, Service Account User.
4. Push to `main`: lint, tests and DAG validation run automatically, the image builds, then you click **deploy-cloud-run** (manual gate). The service uses `DATA_BACKEND=bigquery` and no Redis.
5. App Engine alternative: copy `requirements-api.txt` to `requirements.txt` and run `gcloud app deploy deploy/appengine/app.yaml`.

### 7.9 Tests and cleanup
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
make test && make lint
make down          # stop;  make clean  # stop + delete data
```

---

## 8. Troubleshooting

| Problem | Fix |
|---|---|
| Spark container exits with `OutOfMemory` | Give Docker 6 GB+; close other apps; keep `mem_limit: 3g` |
| `Failed to find data source: kafka` | First-run JAR download failed (network). Run `make stream` again; the `ivy_cache` volume keeps downloaded files |
| `Table does not exist` in Silver/Gold | Bronze had not committed yet. Restart: `docker compose restart spark` |
| Redpanda unhealthy | `docker compose logs redpanda`; make sure port 19092 is free |
| API returns 500 `Path does not exist` | Spark has not produced Gold yet; run the replay and wait ~1 minute |
| Permission denied writing `/data` | Run `make init` (it does `chmod -R 777 data`) |
| Open-Meteo returns 429 | You polled too often; use `--poll 300` or higher |

---

## 9. Design decisions you should be able to defend

* **Delta MERGE in `foreachBatch`** instead of streaming `dropDuplicates`: no unbounded state store, idempotent on restart, and also dedupes across batches.
* **Bronze stores raw text** so schema changes upstream never lose data.
* **Quarantine instead of dropping**: bad data is evidence, not garbage.
* **Fail-open cache** and **nginx retries**: availability over freshness for read traffic.
* **Backend switch**: local free demo and cloud production share one code path.
* **Pure transform functions**: logic is unit-tested without Kafka.
* **Data-quality gate in Airflow** stops bad data before the warehouse.

## 10. Resume bullets (adapt the numbers to your run)

* Built a real-time **medallion lakehouse** (Kafka -> PySpark Structured Streaming -> Delta Lake) processing hourly air-quality feeds for 10 cities with **exactly-once, idempotent** Delta MERGE pipelines and a quarantine table for invalid records.
* Designed a **load-balanced serving layer** (nginx least-conn + rate limiting, 3 FastAPI replicas, Redis cache-aside with fail-open) deployable to **Cloud Run / App Engine**.
* Orchestrated hourly batch workflows in **Airflow** with data-quality gates, Delta compaction, BigQuery MERGE loads and a PostgreSQL audit trail.
* Implemented **GitLab CI/CD**: lint, PySpark unit tests, DAG validation, Cloud Build image build and gated Cloud Run deployment.

## 11. Ideas to extend (to keep learning)
Add a Dataform project over BigQuery, Great Expectations checks, Prometheus metrics, Terraform for GCP resources, schema registry, SCD2 city dimension, ML model forecasting AQI.
