# AirSense - Interview Questions & Model Answers

How to use this file: read the answer, then **say it in your own words** using *your* numbers from your own run (row counts, latency, etc.). Interviewers can tell memorised answers. Questions are grouped by topic and roughly ordered from "everyone asks" to "senior follow-ups".

---
## A. Project introduction (practice until smooth)

**Q1. Explain your project in 2 minutes.**
"AirSense is a real-time lakehouse for air-quality data across 10 Indian cities. A Python producer publishes hourly readings to Kafka (Redpanda). PySpark Structured Streaming moves data through a Medallion architecture on Delta Lake: Bronze keeps raw JSON, Silver parses, validates and de-duplicates with an idempotent MERGE and sends invalid rows to a quarantine table, Gold produces latest-per-city with a health risk score, 6-hour sliding-window statistics and alerts. An hourly Airflow DAG runs data-quality checks, compacts small files and loads Gold into BigQuery with an audit trail in Postgres. A FastAPI service sits behind an nginx load balancer with Redis caching and is deployable to Cloud Run. CI/CD is GitLab: lint, tests, DAG validation, build, gated deploy."

**Q2. Why this project? What problem does it solve?**
Alerting users quickly when air becomes unhealthy requires continuous ingestion, trustworthy data and fast reads. It lets me demonstrate streaming, lakehouse modelling, data quality, orchestration, warehouse loading, serving and CI/CD in one coherent system.

**Q3. What was the hardest part?** (pick a real one)
Good answers: making Silver idempotent under restarts (solved with MERGE in `foreachBatch`), my validation rule silently rejecting nothing because `array_remove(..., NULL)` returns NULL in Spark (found by a unit test, fixed with `F.filter`), or dedup of at-least-once data.

**Q4. How is this different from a typical tutorial project?**
Failure handling is designed in (duplicates, bad records, Redis down, server down), data-quality gate before the warehouse, idempotency, back-pressure, tests with real Spark, and a serving layer with system-design concepts.

**Q5. What would you do with more time?** Schema registry, Great Expectations, metrics/alerting (Prometheus + Grafana), Terraform, SCD2 dimensions, backfill DAG, autoscaling Spark on Dataproc.

---
## B. Medallion architecture & lakehouse

**Q6. What is Medallion architecture and why use it?** Layered refinement: Bronze raw, Silver clean, Gold business. Benefits: replay/reprocess from raw, clear ownership per layer, easier debugging and auditing, different SLAs and access per layer.

**Q7. Why keep Bronze as raw text instead of parsed columns?** Upstream schema changes or bad JSON never lose data; if my parsing logic had a bug I can rebuild Silver from Bronze. Bronze is the source of truth.

**Q8. What happens to bad records?** They are written to `silver/quarantine` with `raw_json`, `reject_reason`, Kafka offset and timestamp, so they can be inspected and replayed after a fix. I never silently drop data.

**Q9. Data lake vs data warehouse vs lakehouse?** Lake = cheap files, no transactions. Warehouse = structured, ACID, SQL, costlier. Lakehouse = lake storage + transaction layer (Delta) giving ACID, schema enforcement and time travel on cheap files.

**Q10. Why Delta Lake and not plain Parquet?** ACID transactions, MERGE/UPDATE/DELETE, schema enforcement/evolution, time travel, concurrent readers and writers via the transaction log, `OPTIMIZE`/`VACUUM`.

**Q11. How does Delta provide ACID?** A `_delta_log` folder of JSON commits (checkpointed to Parquet). Writers add files then atomically commit a new log version using optimistic concurrency; readers see a consistent snapshot of a version.

**Q12. Delta vs Iceberg vs Hudi?** All table formats with ACID. Delta is tightly integrated with Spark/Databricks, Iceberg is engine-neutral with hidden partitioning and strong catalogs, Hudi is strong at upserts/CDC. I chose Delta because of Spark integration and my Databricks certification.

**Q13. Why partition Bronze by `ingest_date` and Silver by `observed_date`?** Bronze is ingestion-time ordered so partition by when data landed; Silver is analysed by event time. Partitioning by a low-cardinality date avoids a small-files explosion; I do not partition by city (too many tiny partitions for this data volume).

**Q14. What is the small-files problem and how did you handle it?** Streaming writes tiny files every micro-batch, slowing reads. The Airflow DAG runs `OPTIMIZE` (compaction) hourly. Compaction commits have `dataChange=false` so downstream Delta streams ignore them.

**Q15. What is `VACUUM`? Risks?** Deletes data files no longer referenced by the log older than the retention period (default 7 days). Too-short retention breaks time travel and long-running readers.

**Q16. Time travel - give a use case.** `spark.read.format("delta").option("versionAsOf", 12)` to compare Gold before/after a bug or restore an earlier state.

**Q17. Schema evolution?** Delta enforces schema on write; to add columns use `mergeSchema`. Upstream new fields land safely in Bronze (raw text); I would add them to Silver deliberately.

---
## C. Kafka / streaming ingestion

**Q18. Why Kafka (Redpanda)? Why not write directly to Delta?** Decoupling and durability: the producer does not depend on Spark being up, messages are retained and replayable, multiple consumers can read independently, and back-pressure is manageable.

**Q19. Why Redpanda?** Kafka-API compatible, single binary, no ZooKeeper/JVM, tiny RAM. Code and concepts transfer 1:1 to Kafka.

**Q20. Topic, partition, offset, consumer group?** Topic = named stream; partition = ordered shard enabling parallelism; offset = position in a partition; consumer group = consumers sharing partitions.

**Q21. Why key = city?** Same key goes to the same partition, preserving per-city ordering, which matters for time-based logic.

**Q22. Delivery semantics?** At-most-once, at-least-once, exactly-once. Producer uses idempotence; end to end I get **effectively-once** via at-least-once delivery + idempotent MERGE sink + checkpoints.

**Q23. How does Spark know where to resume after a crash?** The checkpoint directory stores offsets and state. `startingOffsets=earliest` only applies when no checkpoint exists.

**Q24. What is `maxOffsetsPerTrigger`?** Caps records per micro-batch: back-pressure so a big backlog does not cause OOM or one giant batch.

**Q25. What if the producer sends the same message twice?** Bronze stores both (raw truth). Silver's in-batch `row_number` dedupe plus MERGE on `(city, observed_at)` guarantees one row.

**Q26. How would you scale ingestion 100x?** More partitions and consumers, bigger Spark cluster (Dataproc/Databricks), larger `maxOffsetsPerTrigger`, Kafka cluster with replication, compaction/Z-ordering, move to cloud object storage.

**Q27. What are the limitations of the API polling source?** Data updates hourly so "real time" is bounded by the source; my live mode re-sends identical observations, which is intentional to exercise dedupe. A genuine tick-level stream is shown in my second project.

---
## D. PySpark & Structured Streaming

**Q28. Micro-batch vs continuous processing?** Structured Streaming defaults to micro-batch (here every 10 s): simpler and exactly-once capable; continuous mode (experimental) has lower latency but fewer features.

**Q29. What is a watermark?** A threshold on event time telling Spark how late data can arrive, so it can finalise windows and drop old state. I used 3 hours for the 6-hour sliding window.

**Q30. Tumbling vs sliding windows?** Tumbling = fixed non-overlapping; sliding = overlapping (6 h long, moving every 1 h), so each reading appears in up to 6 windows.

**Q31. Output modes append / update / complete?** Append emits finalised rows only; update emits changed rows; complete rewrites everything. I use update with `foreachBatch` upsert to see windows immediately.

**Q32. Why `foreachBatch`?** It gives a normal batch DataFrame per micro-batch so I can run MERGE, write to multiple sinks and reuse batch logic.

**Q33. Is `foreachBatch` exactly-once?** Not by itself - a batch can be retried. That is why the writes inside are idempotent (MERGE with unique keys, alert id = SHA-256).

**Q34. Why not `dropDuplicates` in streaming?** It keeps state for every key unless a watermark bounds it, and does not dedupe against already-written data. MERGE dedupes against the table.

**Q35. UDF vs built-in functions?** Built-ins run in the JVM inside Catalyst/Tungsten and are optimised; Python UDFs serialise rows to Python and are slow. I implemented AQI as Column expressions.

**Q36. Narrow vs wide transformations? What is a shuffle?** Narrow = no data movement (map/filter); wide = repartition by key (groupBy/join/window) causing a shuffle. I reduced `shuffle.partitions` from 200 to 4 because data is small.

**Q37. Spark architecture?** Driver plans and schedules, executors run tasks, cluster manager allocates resources. Here `local[2]` runs it all in one JVM.

**Q38. Lazy evaluation?** Transformations build a plan; actions (count, write) execute it. Catalyst optimises the whole plan.

**Q39. Why `cache()` in the Silver batch?** The batch DataFrame is used twice (good and bad). Cache avoids recomputing parsing; I `unpersist` in `finally`.

**Q40. Broadcast join - did you use one? When?** Not needed (no joins). If I joined a small city dimension to a large fact table I would broadcast the small one to avoid a shuffle.

**Q41. Data skew?** One key with far more data than others (e.g., one city dominating). Fixes: salting, AQE skew handling, repartition by a better key.

**Q42. What does `spark.sql.session.timeZone=UTC` solve?** Timestamp parsing/formatting would otherwise depend on the machine's timezone, producing inconsistent results across laptop/Docker/cloud.

---
## E. Data quality, idempotency, reliability

**Q43. Which data-quality rules did you implement?** Non-empty city, valid timestamp, PM2.5 present and 0-1000, PM10 non-negative; schema enforcement; DAG-level checks for duplicates, null PM2.5 and freshness.

**Q44. Why is the DAG a quality *gate*?** Quality task failure stops downstream `load_bigquery`, so bad data never reaches analysts.

**Q45. Define idempotency and show where it appears.** Running an operation multiple times gives the same result as once: Silver MERGE insert-only, alert id hash, BigQuery staging+MERGE, `WRITE_TRUNCATE` for small tables.

**Q46. A job crashed mid-batch. What happens on restart?** Checkpoint replays the unfinished micro-batch; MERGE makes the replay harmless.

**Q47. How do you detect pipeline failures early?** Airflow failures/retries, `freshness_check`, audit table, and (extension) Prometheus metrics and alerts.

**Q48. How would you backfill history?** Replay mode / re-read Bronze with a date filter into Silver; because writes are idempotent a backfill can overlap live data safely.

**Q49. Late data?** Event-time windows with a watermark accept data up to 3 hours late; later data still lands in Silver (MERGE) but not in finalised windows. `city_latest` never goes backwards thanks to the `observed_at >=` condition.

---
## F. Delta MERGE & SQL

**Q50. Explain MERGE.** Join source to target on a key; for matches update/delete, for non-matches insert. Atomic. I use insert-only (Silver, alerts) and upsert (latest, windows).

**Q51. How does MERGE work internally (Delta)?** Finds touched files by join, rewrites those files, adds/removes files in one commit. Insert-only merges just add files, so Delta streaming readers can read them without `ignoreChanges`.

**Q52. Write a query: top 3 worst cities now.** `SELECT city, risk_score FROM gold_city_latest ORDER BY risk_score DESC LIMIT 3;`

**Q53. Window-function question - change vs previous window.** My view `v_pollution_momentum` uses `LAG(avg_pm2_5) OVER (PARTITION BY city ORDER BY window_start)`.

**Q54. Dedupe in SQL?** `ROW_NUMBER() OVER (PARTITION BY city, observed_at ORDER BY ingested_at DESC) = 1`.

**Q55. How did you design the AQI calculation?** EPA linear interpolation between concentration breakpoints; truncate PM2.5 to 1 decimal; test boundary values (9.0 -> 50, 9.1 -> 51).

---
## G. Orchestration (Airflow / Composer)

**Q56. Why Airflow if streaming is continuous?** Streaming handles continuous ingestion; Airflow handles scheduled batch work: checks, compaction, warehouse loads, audits, backfills.

**Q57. Airflow vs Cloud Composer?** Composer is managed Airflow on GCP (not free). My DAG is portable: upload to the Composer bucket and set environment variables/connections.

**Q58. What are retries, `catchup`, `max_active_runs`?** Retries re-run failed tasks; `catchup=False` avoids running all missed intervals; `max_active_runs=1` prevents overlapping runs touching the same tables.

**Q59. What is XCom? Why did you pass small dicts only?** Small inter-task messages stored in the metadata DB; never pass large data - pass references/paths.

**Q60. Why TaskFlow API?** Python-native, automatic XCom passing, cleaner dependency graph.

**Q61. What is `ShortCircuitOperator`?** Skips downstream tasks if its callable returns False (used to skip BigQuery when not configured).

**Q62. How do you test DAGs?** CI loads a `DagBag` and asserts no import errors (my `validate-dags` job). Extension: unit-test task functions.

**Q63. Sensors vs polling?** Sensors wait for a condition (file, partition). I used a freshness check instead of a sensor because streaming data is always arriving.

---
## H. GCP / BigQuery / Cloud SQL / Cloud Run / App Engine

**Q64. Why BigQuery here?** Serverless analytics warehouse, free sandbox, BI-friendly (Looker Studio), SQL for analysts; Gold is small, so loading is cheap.

**Q65. BigQuery partitioning vs clustering?** Partition = split by date/integer for pruning and cost control; clustering sorts within partitions by columns for filter speed. For `gold_alerts` I would partition by `DATE(observed_at)` and cluster by `city`.

**Q66. How do you control BigQuery cost?** Partition filters, select only needed columns, avoid `SELECT *`, use views, set max bytes billed, monitor with INFORMATION_SCHEMA.

**Q67. Why staging + MERGE for alerts?** Load jobs only append/truncate; MERGE gives idempotent upsert semantics and prevents duplicate alerts after retries.

**Q68. Where would Cloud SQL fit?** The audit/metadata tables (transactional, small, relational). Locally Postgres; in cloud change `AUDIT_DB_URL` to a Cloud SQL instance via the Cloud SQL connector/Auth Proxy.

**Q69. Cloud Run vs App Engine vs GKE?** Cloud Run: containers, scale to zero, simplest. App Engine Standard: code-only PaaS with runtime limits. GKE: full Kubernetes control, highest operational load. I use Cloud Run as the default; App Engine config provided as an alternative.

**Q70. Cloud Run cold starts?** First request after scale-to-zero is slow. Mitigate with `--min-instances 1` (costs), smaller image, lazy imports.

**Q71. How is the Cloud Run API authorised to BigQuery?** Its runtime service account with least-privilege roles (BigQuery Data Viewer + Job User) - no keys inside the container.

**Q72. Secrets handling?** CI variables for deploy credentials (File type, masked); Secret Manager in cloud; `secrets/` is git-ignored and in `.dockerignore`.

**Q73. Would you use Dataflow/Pub/Sub on GCP instead?** For a fully managed GCP-native streaming stack, yes: Pub/Sub + Dataflow (Beam) or Spark on Dataproc. I used Kafka + Spark to keep it free and portable, and the Medallion logic stays the same.

**Q74. Why not Cloud Composer in the project?** It costs money even when idle. The DAG is Composer-compatible, which I can state honestly.

---
## I. System design (load balancer, cache, API)

**Q75. Explain your serving layer.** Client -> nginx (least-connections load balancing, rate limit) -> 3 stateless FastAPI replicas -> Redis cache-aside -> Gold data (Delta locally, BigQuery in cloud).

**Q76. Why stateless API replicas?** Any replica can serve any request, so scaling out and failover are trivial; state lives in Redis/storage.

**Q77. Load balancing algorithms?** Round robin, least connections, IP hash (sticky), weighted. Least-conn suits requests with uneven duration.

**Q78. What is cache-aside? Alternatives?** App checks cache, on miss loads from source and stores. Alternatives: write-through, write-behind, read-through.

**Q79. Cache invalidation strategy?** Short TTL (30 s) because Gold updates are periodic; staleness is bounded and acceptable. For stricter freshness: event-based invalidation after Gold updates.

**Q80. What is a cache stampede and how would you mitigate?** Many requests hit a missing key simultaneously and all query the backend. Mitigate with request coalescing/locks, jittered TTL, serving stale while refreshing.

**Q81. What if Redis dies?** API is fail-open: falls back to the backend with a 0.3 s timeout. Tested in `test_api.py`.

**Q82. What if one API replica dies?** nginx `max_fails/fail_timeout` marks it down and `proxy_next_upstream` retries on another replica.

**Q83. Is nginx a single point of failure?** Yes locally; in production use a managed LB (Google Cloud Load Balancing) or multiple nginx nodes with keepalived/DNS.

**Q84. Rate limiting - why and how?** Protects the backend and BigQuery cost: `limit_req_zone` 10 req/s per IP with burst 20.

**Q85. CAP theorem relevance?** Read path favours availability over strict consistency (serve slightly stale cached data).

**Q86. How would you handle 10,000 requests/second?** CDN for popular endpoints, bigger cache hit ratio, more replicas, Redis cluster, serve from a precomputed store (e.g., Bigtable/Redis hash) instead of BigQuery.

---
## J. CI/CD & testing

**Q87. Walk through your pipeline.** lint (ruff) -> unit tests (pytest incl. PySpark) -> DAG validation -> Cloud Build image -> manual approval -> Cloud Run deploy with env vars.

**Q88. Why a manual deploy gate?** Human approval for production; continuous delivery rather than continuous deployment.

**Q89. How do you test Spark code without a cluster?** Transformations are pure functions; tests build tiny DataFrames in a local SparkSession.

**Q90. What did your tests catch?** The `array_remove` NULL bug that made validation reject nothing (real example to tell).

**Q91. Test types?** Unit (AQI, transforms), component (API with temp Delta tables), DAG import test; extension: integration test with Kafka via testcontainers, data-contract tests.

**Q92. Rollback strategy?** Cloud Run keeps revisions; route traffic back to the previous revision. Images are tagged with the commit SHA.

**Q93. Why tag images with commit SHA?** Traceability and immutability.

**Q94. Docker multi-image choice?** Small API image without Java/Spark for fast deploys; heavier Spark image only where needed.

---
## K. Behavioural / "tell me about" questions

**Q95. A bug you found while building.** The validation bug (above), or Silver not starting because the Bronze table did not exist yet (fixed with `ensure_delta_table`).

**Q96. A trade-off you made.** Single Spark session running all jobs to save laptop RAM, at the cost of isolation. In production I would deploy separate jobs.

**Q97. How does this relate to your current job?** Relate: GCP (BigQuery, Composer DAGs), Python/SQL, GitLab CI, Dataform-style transformations; this project extends it with streaming and lakehouse patterns.

**Q98. How did you verify correctness?** Counts across layers (Bronze > Silver), no duplicates by key, quarantine reasons, unit tests, API behaviour under failures.

**Q99. If data in Gold looks wrong, how do you debug?** Trace from Gold to Silver to Bronze using Kafka offset and raw JSON; check quarantine; use Delta time travel; check job logs and the audit table.

**Q100. What did you learn?** Idempotency beats hoping nothing fails; keep raw data; test pure logic; design for failure.

---
## L. Rapid-fire (one-line answers)
* **Checkpoint?** Stores streaming progress/state for recovery.
* **Exactly-once sink in Spark?** Idempotent writes or transactional sinks (Delta).
* **Parquet advantages?** Columnar, compressed, predicate/column pruning.
* **repartition vs coalesce?** repartition shuffles to any count; coalesce only reduces without full shuffle.
* **cache vs persist?** cache = persist with default storage level.
* **Z-ORDER?** Co-locates related data in files for faster filters (Databricks/Delta OPTIMIZE ZORDER BY).
* **Why UTC?** Avoids timezone and daylight-saving bugs.
* **PK/FK in data lakes?** Not enforced; uniqueness enforced by pipeline logic (MERGE keys).
* **Slowly changing dimensions?** Type 1 overwrite, Type 2 history rows with valid_from/valid_to.
* **ELT vs ETL?** ELT loads raw then transforms inside the warehouse/lakehouse; this project is ELT-style Medallion.
