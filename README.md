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

## 7. Run the project from scratch (Windows PowerShell)

This is the recommended first run for Windows. These instructions use PowerShell commands directly, so you do not need `make`, WSL, or Git Bash. Run commands in order. Unless a step says to open another terminal, use the same PowerShell window and make sure its current folder is the repository root (the folder containing `docker-compose.yml`).

### 7.1 Install and start the prerequisites

1. Install **Docker Desktop** and start it. Wait until Docker Desktop says its engine is running. In Docker Desktop settings, allocate at least **6 GB RAM**; Spark can be slow or exit if Docker has too little memory.
2. Install **Git** if you still need to clone the repository.
3. Python 3.11 and Java 17 are only needed if you want to run the test suite directly on Windows. The main pipeline runs in Docker and includes its own Python and Java.

Open PowerShell and change to the repository folder. Use your actual folder path if it differs:

```powershell
cd D:\Final_project_self\airsense
```

Confirm that Docker commands work and that you are in the right folder:

```powershell
docker --version
docker compose version
Get-ChildItem docker-compose.yml
```

The first two commands report the installed Docker versions. The last command should show `docker-compose.yml`; if it cannot find that file, `cd` to the cloned repository before continuing.

### 7.2 Create local configuration and data folders

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
New-Item -ItemType Directory -Force -Path data/lakehouse, data/checkpoints, secrets | Out-Null
```

The first command creates `.env` from the example only if you do not already have one. The local demo uses the defaults and does **not** need Google Cloud credentials. The second command creates folders where Spark stores its Delta tables and checkpoints; `secrets` is only needed for optional cloud credentials.

### 7.3 Start the supporting services

```powershell
docker compose up -d redpanda redis postgres
docker compose ps
```

`up` creates and starts the containers; `-d` leaves them running in the background. Redpanda is the Kafka-compatible message queue, Redis is the API cache, and PostgreSQL supports the optional Airflow/audit setup. Wait until Redpanda shows `healthy` in `docker compose ps` before continuing.

### 7.4 Start Spark before sending data

```powershell
docker compose up -d --build spark
docker compose logs -f spark
```

The first command builds the stream image and starts Spark's Bronze, Silver, and Gold jobs. On the first run, Docker downloads PySpark and Spark downloads Delta/Kafka JARs, so this may take several minutes. The second command follows Spark's logs so you can see startup errors. Once Spark is running, press **Ctrl+C** to stop following the logs; this does **not** stop the Spark container.

Check that Spark is still running:

```powershell
docker compose ps spark
```

The `STATUS` should say `Up`. Spark starts Bronze first, then waits about 20 seconds before starting Silver and Gold. On a first run or a low-memory computer, table creation and the first batches can take longer. Leave this PowerShell window available for later log checks.

### 7.5 Send the sample readings

Open a **second PowerShell window**, change to the same repository folder, and run:

```powershell
cd D:\Final_project_self\airsense
docker compose --profile producer run --rm --build producer
```

This runs the one-shot replay producer. It fetches up to three days of historical air-quality data for the configured cities from Open-Meteo and sends it to Redpanda. The Compose producer also enables `--chaos`: some messages are duplicated or deliberately malformed so Silver can demonstrate deduplication and quarantine. `--rm` removes the temporary producer container after it finishes; it does not remove your data.

The producer prints `replay finished` when publishing is complete. It is normal for the producer command to finish while Spark continues running. Spark reads the queued messages and writes them through Bronze, Silver, and Gold. Check progress from either PowerShell window:

```powershell
docker compose ps spark
docker compose logs --tail 80 spark
```

### 7.6 Start the API after Spark has created its tables

When Spark is `Up` and has had time to process the replay, run:

```powershell
docker compose up -d --build api1 api2 api3 nginx
docker compose ps
```

This starts three copies of the FastAPI service and nginx, which routes requests between them. The API reads the Gold Delta tables created by Spark. Starting it before those tables exist can make data requests fail even though `/health` works.

In this checkout, nginx uses **host port 8082** because port 8080 was already occupied. Open these URLs:

| URL | What it is |
|---|---|
| http://localhost:8082/docs | Interactive Swagger API page |
| http://localhost:8082/health | API and Redis health check |
| http://localhost:8082/aqi/latest | Latest reading for every city |
| http://localhost:8082/aqi/latest/Delhi | Latest reading for Delhi |

If your `docker-compose.yml` maps nginx as `8080:80` instead, replace `8082` with `8080` in the URLs and commands below. The number before `:80` is the host port used in your browser; `80` is nginx's port inside its container.

### 7.7 Use Swagger to test the API

Open **http://localhost:8082/docs**. Swagger is generated from the FastAPI code. It documents the API and lets you send real HTTP requests in the browser; it is not a form for inserting sample records. This project exposes read-only `GET` endpoints, so you do not need to enter a request body.

For each test: expand the endpoint row, click **Try it out**, fill in the parameter if it has one, click **Execute**, then inspect **Server response**. Check both the status code and the JSON body.

1. **Health:** expand `GET /health`, click **Try it out**, then **Execute**. Expected status: `200`. Example response:

   ```json
   {"status":"ok","redis":true,"backend":"delta"}
   ```

   This confirms the API process is responding, Redis is reachable, and local Delta files are the selected backend. It does not by itself prove that Spark has produced readings.

2. **One city's latest reading:** expand `GET /aqi/latest/{city}`, enter `Delhi` in the `city` field, then execute. Expected status: `200` and one JSON object. A response observed during a local replay was:

   ```json
   {
     "city": "Delhi",
     "state": "Delhi",
     "observed_at": "2026-11-29T09:00:00.000Z",
     "pm2_5": 65.4,
     "pm10": 67.3,
     "no2": 16.6,
     "o3": 197.0,
     "aqi_pm25": 158,
     "aqi_category": "Unhealthy",
     "risk_score": 50.4,
     "risk_level": "High",
     "updated_at": "2026-11-29T09:35:49.140Z"
   }
   ```

   Your measurements and timestamps will differ because they come from the live Open-Meteo history available when you run the producer. The API returns the latest processed record, not a fixed fixture.

3. **All cities:** expand `GET /aqi/latest`, then execute without parameters. Expected status: `200` and a JSON array, normally one latest record per configured city.

4. **Trend:** expand `GET /aqi/{city}/trend`, enter `Delhi` for `city` and `3` for `hours`, then execute. Expected status: `200` and an array of up to three six-hour windows. Each row includes `window_start`, `window_end`, `avg_pm2_5`, `max_pm2_5`, `avg_aqi`, `max_aqi`, and `readings`. `hours` accepts values from 1 through 168. For example, `hours=0` should return `422`, meaning the API rejected an invalid parameter.

5. **Alerts:** expand `GET /alerts`, set `limit` to `5`, and execute. Expected status: `200` and an array of up to five recent alerts. If no reading meets the alert thresholds, an empty array is valid.

Swagger also displays response headers. `X-Served-By` shows which API replica answered (`api1`, `api2`, or `api3`). `X-Cache` is normally `MISS` the first time and `HIT` for a repeated request within the 30-second cache period. Header names may be shown in lowercase by the browser.

You can make the same checks from PowerShell without Swagger. Use `curl.exe` (not `curl`, which may be a PowerShell alias):

```powershell
curl.exe -i http://localhost:8082/health
curl.exe -i http://localhost:8082/aqi/latest/Delhi
curl.exe -i http://localhost:8082/aqi/latest
curl.exe -i "http://localhost:8082/aqi/Delhi/trend?hours=3"
curl.exe -i "http://localhost:8082/alerts?limit=5"
```

`-i` includes the HTTP status and headers as well as the response body. The expected result is `200 OK` with JSON for a successful request. A city not present in the data returns `404`; invalid query parameters return `422`. A `500` on a data endpoint usually means Spark has not created the Gold table yet; check Spark's status and logs before blaming Swagger.

### 7.8 Understand what the sample run should produce

The data path is **Open-Meteo producer -> Redpanda/Kafka -> Bronze -> Silver -> Gold -> API**. Bronze keeps raw messages. Silver parses and validates them, calculates AQI, removes duplicate city/time readings, and sends invalid records to quarantine. Gold prepares the latest reading per city, rolling-window statistics, and alerts. Swagger only calls the final API; it does not run these pipeline steps for you.

For a successful replay, Bronze should contain more records than Silver because it preserves duplicates and malformed messages. Quarantine should contain rejected rows. Gold latest should contain one row per city once all cities have readings. Trend and alert arrays depend on the readings and processing progress, so their exact values and counts can differ between runs.

### 7.9 Optional: Airflow and live mode

Start Airflow only after the default pipeline works:

```powershell
docker compose --profile orchestrate up -d --build airflow
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Open **http://localhost:8081** and sign in as `admin` using the password printed by the second command. Unpause the `airsense_batch` DAG and trigger it. Airflow is optional for testing the API and local replay.

For continuous polling instead of a one-time replay, run:

```powershell
docker compose --profile producer-live up -d --build producer-live
```

This polls Open-Meteo every five minutes. Stop that producer with `docker compose --profile producer-live stop producer-live`.

### 7.10 Optional: BigQuery and cloud deployment

BigQuery and cloud deployment are not required for the local demo. For BigQuery's free sandbox, create a GCP project and service account, save its JSON key as `secrets/gcp-key.json`, then set `BQ_PROJECT=your-project-id` and `BQ_ENABLED=true` in `.env`. Restart Airflow with `docker compose --profile orchestrate up -d --build airflow` and trigger the DAG. Do not commit the service-account key.

Cloud Run deployment requires GCP billing to be enabled, even if usage stays within the free tier. Follow the deployment instructions in the CI/CD section only after the local project and tests work.

### 7.11 Run tests and stop the project

To run Python tests outside Docker on Windows, install Python 3.11 and Java 17 first, then use the virtual environment's Python directly:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m ruff check src tests airflow
```

Stop containers while keeping lakehouse files and named volumes:

```powershell
docker compose down
```

To stop optional profile services too, use:

```powershell
docker compose --profile producer --profile producer-live --profile orchestrate down
```

**Destructive cleanup:** `docker compose down -v` also removes named Docker volumes, including PostgreSQL and the Spark dependency cache. Removing `data/lakehouse` or `data/checkpoints` deletes local pipeline data/progress. Do this only when you intentionally want a completely fresh run; do not use it as a routine stop command.

---

## 8. Troubleshooting

| Problem | Fix |
|---|---|
| Port `8080` is already in use | In `docker-compose.yml`, change nginx's host mapping from `8080:80` to an unused port such as `8082:80`. Recreate nginx with `docker compose up -d nginx`, then use that port in browser URLs. |
| Spark exits with `OutOfMemory` | Give Docker Desktop at least 6 GB RAM, close other memory-heavy apps, and check `docker compose logs --tail 100 spark`. |
| Spark exits with `JAVA_GATEWAY_EXITED` or `invalid null input: name` | Rebuild the stream image with `docker compose up -d --build spark`. `Dockerfile.stream` creates a passwd entry for UID 50000, which Hadoop needs to identify the Spark user. |
| Ivy reports a missing file under `/tmp/.ivy2/cache` or a cache permission error | If this is an old `ivy_cache` volume, repair it once, then restart Spark: `docker compose run --rm --no-deps --user 0:0 --entrypoint sh spark -c "mkdir -p /tmp/.ivy2/cache; chown -R 50000:0 /tmp/.ivy2; chmod -R ug+rwX /tmp/.ivy2"` followed by `docker compose up -d --build spark`. |
| `Failed to find data source: kafka` | The first download of Spark JARs may have failed. Check `docker compose logs --tail 100 spark`, confirm internet access, and run `docker compose up -d --build spark` again. The `ivy_cache` volume retains successful downloads. |
| A data endpoint returns `500` or `200` with `[]` | Check `docker compose ps spark` and `docker compose logs --tail 100 spark`. Wait for Spark's Gold tables to be created, then run the sample producer with `docker compose --profile producer run --rm --build producer`. `/health` can return `200` even when no air-quality data is ready yet. |
| A city endpoint returns `404` | The API is running, but there is no latest row for that city. Check the spelling and wait for the replay to finish processing. |
| Redpanda is not `healthy` | Run `docker compose logs --tail 100 redpanda` and make sure host port `19092` is free. |
| Open-Meteo returns `429` | The source rate limit was reached. Stop extra producers and use the provided live polling interval (`300` seconds) or wait before retrying. |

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
