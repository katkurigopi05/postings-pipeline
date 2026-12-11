# Learning Guide: `postings-pipeline`

This guide walks through every tool in `postings-pipeline` so you can trace each line of code, practice breaking and fixing real pipeline behaviors locally, and explain every architectural choice in an interview.

---

## 1. Apache Kafka

### What it does in this project

Kafka acts as the **durable event buffer** between synthetic job-posting generation and downstream warehouse loading. `producer/produce.py` publishes JSON job-posting events to the 3-partition topic `postings.raw`, keyed by `event_id`. Kafka runs as a single broker in **KRaft mode** (no ZooKeeper) inside Docker, exposing an internal listener (`kafka:29092`) for Airflow and a host listener (`127.0.0.1:9092`) for local CLI runs. `consumer/load.py` consumes bounded batches as consumer group `postings-warehouse-loader` and commits offsets manually only after PostgreSQL commits.

### Files to read in order

1. `docker-compose.yml` (the `kafka` service — dual listeners, KRaft settings, heap cap)
2. `producer/events.py` (the `JobPostingEvent` schema and deterministic seeded generator)
3. `producer/produce.py` (idempotent producer config, keying by `event_id`, `on_delivery` callback, `BufferError` handling)
4. `consumer/load.py` (`enable.auto.commit=False`, `auto.offset.reset="earliest"`, bounded poll loop, synchronous offset commit)

### Hands-on exercises

1. **Inspect topic partitions and offsets:** After `make up && make produce`, run:
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:29092 --describe --topic postings.raw
   ```
   Observe the 3 partitions, leader ID `1`, and replication factor `1`.
2. **Watch consumer lag drop to zero:** Produce a second seed (`PRODUCE_SEED=99 make produce`), then check lag before and after `make load`:
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:29092 --describe --group postings-warehouse-loader
   ```
   Notice `CURRENT-OFFSET`, `LOG-END-OFFSET`, and `LAG` change after `consumer.commit(asynchronous=False)` runs.
3. **Verify partition key stickiness:** Run `PRODUCE_SEED=42 PRODUCE_COUNT=20 make produce` twice and inspect messages with keys printed:
   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:29092 --topic postings.raw \
     --from-beginning --property print.key=true --property print.partition=true \
     --max-messages 10
   ```
   Confirm that repeated occurrences of the same `event_id` key land on the exact same partition.
4. **Reset offsets to simulate a full replay:** With `consumer/load.py` stopped, reset the consumer group offsets to earliest (`--reset-offsets --to-earliest --execute`), run `make load`, and verify `raw.postings` row count in Postgres does not increase.

### Interview questions & short answers

1. **Why did you configure two advertised listeners (`kafka:29092` and `127.0.0.1:9092`)?**
   Kafka clients connect to the bootstrap server once, fetch cluster metadata containing `ADVERTISED_LISTENERS`, and reconnect to that advertised address. Host CLI scripts (`make produce`) need `127.0.0.1:9092`, while the Airflow container needs Docker's internal service DNS `kafka:29092` (inside Airflow, `127.0.0.1` is Airflow itself).
2. **What is KRaft mode and why use it over ZooKeeper?**
   KRaft (Kafka Raft) stores cluster metadata directly inside Kafka controllers using Raft consensus, eliminating ZooKeeper as a separate operational dependency. In Kafka 4.0+, KRaft is the only supported mode; here it cuts a whole JVM container out of our ~3.6 GB local footprint.
3. **Why key messages by `event_id`?**
   Kafka hashes the message key (`murmur2` by default) to choose a partition. Keying by `event_id` guarantees that retries or replays of the same posting always route to the same partition while spreading distinct postings evenly across all 3 partitions.
4. **Why set `enable.auto.commit=False` and call `consumer.commit(asynchronous=False)` after Postgres commits?**
   With auto-commit enabled, Kafka can advance offsets in the background before the database commits—losing events if the loader crashes. Committing offsets synchronously *after* `conn.commit()` gives at-least-once consumption; paired with our idempotent Postgres upsert, the pipeline achieves effective end-to-end exactly-once loading.
5. **What does `enable.idempotence=True` on the producer guarantee, and what does it NOT guarantee?**
   It assigns producer IDs and sequence numbers so network retries within a single producer session never write duplicate records to the broker log. It does *not* deduplicate across separate producer runs (for example, re-running `make produce` with `--seed 42`); cross-run deduplication is enforced downstream by `raw.postings`'s `PRIMARY KEY (event_id)`.

---

## 2. PostgreSQL (Warehouse)

### What it does in this project

PostgreSQL 16 serves two completely separate roles in two isolated containers: `airflow-postgres` stores Airflow's internal DAG/task state (unpublished), while `warehouse-postgres` (published on `127.0.0.1:5434`) is the **analytical warehouse**. Inside `warehouse-postgres`, data moves through three schemas: `raw` (idempotent landing table `raw.postings` written by `consumer/load.py`), `analytics_staging` (cleaned views built by dbt), and `analytics_marts` (aggregated mart tables built by dbt and exported to Parquet).

### Files to read in order

1. `docker-compose.yml` (`warehouse-postgres` and `airflow-postgres` services, named volumes, healthchecks)
2. `consumer/load.py` (`CREATE_RAW_TABLE_SQL`, `UPSERT_POSTING_SQL`, transactional commit sequence)
3. `dbt/models/staging/stg_postings.sql` (UTC date extraction, numeric casting)
4. `dbt/models/marts/skill_demand_daily.sql` (`jsonb_array_elements_text` lateral join)
5. `databricks/export_mart.py` (safe SQL identifier quoting via `psycopg.sql.Identifier`)

### Hands-on exercises

1. **Inspect schemas and tables created across all three layers:**
   ```bash
   docker compose exec warehouse-postgres psql -U warehouse -d warehouse -c "\dt *.*" -c "\dv *.*"
   ```
   Verify `raw.postings` (table), `analytics_staging.stg_postings` (view), and `analytics_marts.*` (tables).
2. **Prove idempotency live:** Check `SELECT COUNT(*) FROM raw.postings;`, run `PRODUCE_SEED=42 make produce && make load`, and re-run `SELECT COUNT(*) FROM raw.postings;`. Then run `PRODUCE_SEED=123 make produce && make load` and confirm the count increases by exactly 100.
3. **Query the JSONB `skills` column directly:**
   ```bash
   docker compose exec warehouse-postgres psql -U warehouse -d warehouse -c \
     "SELECT role, count(*) FROM raw.postings WHERE skills ? 'Kafka' GROUP BY role ORDER BY 2 DESC;"
   ```
4. **Compare query plans on `stg_postings` vs `skill_demand_daily`:** Run `EXPLAIN ANALYZE SELECT * FROM analytics_marts.skill_demand_daily WHERE skill = 'kafka';` and compare it to running the same logic over the `analytics_staging.stg_postings` view.

### Interview questions & short answers

1. **Why separate `airflow-postgres` and `warehouse-postgres` into two databases?**
   Airflow's scheduler issues frequent small OLTP writes (heartbeats, task state updates), whereas dbt and exports run analytical scans and DDL. Separating them isolates resource contention, prevents accidental schema/table collisions, and mirrors production where orchestrator metadata never shares a database with the analytics warehouse.
2. **Why choose `ON CONFLICT (event_id) DO NOTHING` instead of `ON CONFLICT DO UPDATE`?**
   Job-posting events in `raw.postings` are immutable arrival records. `DO NOTHING` avoids rewriting unchanged rows (preventing unnecessary dead tuples/VACUUM pressure), preserves the original `loaded_at` timestamp, and avoids Postgres's `CardinalityViolation` error if a single statement contains duplicate `event_id`s.
3. **Why store `skills` as `JSONB` in `raw.postings` and explode it in dbt instead of normalizing it inside `consumer/load.py`?**
   Keeping `raw.postings` at 1 row = 1 raw event keeps ingestion simple, fast, and lossless (ELT pattern). Unnesting via `CROSS JOIN LATERAL jsonb_array_elements_text(p.skills)` inside dbt means transformation bugs can be fixed and rebuilt cleanly without replaying Kafka.
4. **Why write `(posted_at at time zone 'UTC')::date` instead of `posted_at::date`?**
   Casting `TIMESTAMPTZ::date` uses the Postgres session's `TimeZone`, so a posting at `2026-12-01T02:00:00+00:00` would bucket to `2026-11-30` in Pacific time and `2026-12-01` in UTC CI. Explicitly converting `AT TIME ZONE 'UTC'` guarantees deterministic daily buckets everywhere.
5. **Why use `psycopg.sql.Identifier` in `databricks/export_mart.py` instead of an f-string for the schema name?**
   Table and schema names cannot be passed as regular SQL bind parameters (`%s`). Using `psycopg.sql.Identifier(mart_schema, "skill_demand_daily")` safely quotes the identifier at the driver level, preventing SQL injection even when `WAREHOUSE_MART_SCHEMA` comes from an environment variable.

---

## 3. Apache Airflow

### What it does in this project

Airflow 3 (`3.4.0`) orchestrates the micro-batch pipeline every 10 minutes via the `postings_pipeline` DAG (`consume_and_load >> dbt_build`). It runs inside a single container built from `Dockerfile.airflow` using `airflow standalone` with `LocalExecutor` backed by `airflow-postgres`. In Airflow 3, `airflow standalone` launches four processes: the FastAPI/uvicorn **`api-server`** (which replaces Airflow 2's Flask/gunicorn `webserver` and serves the UI, REST API v2, `/api/v2/monitor/health`, and the Task Execution API), the **`scheduler`**, a standalone **`dag-processor`**, and the **`triggerer`**. Authentication uses Airflow 3's default **`SimpleAuthManager`** (configured with `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS` and a startup-seeded passwords JSON file from `.env`, replacing Airflow 2's `airflow users create`). Both tasks use `BashOperator` from `airflow.providers.standard.operators.bash` (with `airflow.sdk.DAG`) pointing at a dedicated virtualenv (`/home/airflow/pipeline-venv`) so pipeline and dbt dependencies stay isolated from Airflow's own packages.

### Files to read in order

1. `Dockerfile.airflow` (extending `apache/airflow:3.4.0-python3.12` with an isolated pipeline virtualenv)
2. `docker-compose.yml` (the `airflow` service — `LocalExecutor`, `api-server` worker cap, `SimpleAuthManager`, JWT/API secrets, `/api/v2/monitor/health` healthcheck, internal endpoints, bind mounts)
3. `dags/postings_pipeline.py` (Airflow 3 `airflow.sdk.DAG`, `airflow.providers.standard.operators.bash.BashOperator`, schedule, `catchup=False`, `max_active_runs=1`, retries, task dependencies)
4. `requirements-airflow.txt` (Airflow 3.4.0 + `apache-airflow-providers-standard` with the official constraints URL for local installs)
5. `tests/test_dag.py` (automated DAG import, standard-provider `BashOperator` check, and dependency graph verification)

### Hands-on exercises

1. **Check the Airflow 3 health endpoint and trigger a manual run:** Verify `curl http://127.0.0.1:8082/api/v2/monitor/health` reports `healthy` for `metadatabase`, `scheduler`, and `dag_processor`, then open `http://127.0.0.1:8082`, log in via `SimpleAuthManager`, open `postings_pipeline`, switch to the **Graph** view, unpause/trigger a run, and read task logs for both `consume_and_load` and `dbt_build`.
2. **Test task retry behavior:** Temporarily stop `warehouse-postgres` (`docker compose stop warehouse-postgres`), trigger `postings_pipeline`, observe `consume_and_load` enter `up_for_retry` (and see `dbt_build` stay `upstream_failed`/unrun), then start `warehouse-postgres` again (`docker compose start warehouse-postgres`) and watch the retry succeed cleanly!
3. **Run an empty-batch DAG tick:** With no new messages in Kafka, trigger `postings_pipeline`. Verify `consume_and_load` logs `consumed=0` and exits `0`, and `dbt_build` still passes all tests.
4. **Run the Airflow 3 CLI inside the container:**
   ```bash
   docker compose exec airflow airflow dags list
   docker compose exec airflow airflow tasks list postings_pipeline
   ```

### Interview questions & short answers

1. **Why set `catchup=False` and `max_active_runs=1` on `postings_pipeline`?**
   With `start_date` in the past and a 10-minute schedule, `catchup=True` would immediately spawn thousands of historical backfill runs. Because our consumer drains Kafka offsets rather than querying date-partitioned files, backfilling empty time intervals makes no sense; `max_active_runs=1` also prevents overlapping runs from racing on the same dbt tables or consumer group.
2. **Why install `requirements.txt` into a separate `/home/airflow/pipeline-venv` in `Dockerfile.airflow` instead of installing into Airflow's Python environment?**
   `dbt-core` and `apache-airflow` frequently pin conflicting transitive dependencies (`pydantic`, `packaging`, `protobuf`). A dedicated virtualenv avoids dependency hell and mimics production isolation patterns (`ExternalPythonOperator` / `KubernetesPodOperator`) while keeping DAG parsing fast because the `dag-processor` never imports `confluent-kafka` or `psycopg`.
3. **What changed architecturally between Airflow 2 and Airflow 3 in this stack?**
   Airflow 3 replaces the Flask/gunicorn `webserver` with a FastAPI/uvicorn **`api-server`** (exposing `/api/v2/monitor/health` and the Task Execution API secured by `AIRFLOW__API_AUTH__JWT_SECRET`), runs **`dag-processor`** as a separate process from the scheduler, moves core operators like `BashOperator` into `apache-airflow-providers-standard` (with `airflow.sdk.DAG`), and defaults to **`SimpleAuthManager`** for local dev instead of Flask-AppBuilder (`FabAuthManager` / `airflow users create`). For scaling beyond a single node, `LocalExecutor` can be swapped for `CeleryExecutor` or `KubernetesExecutor` and `SimpleAuthManager` for FAB/Keycloak.
4. **Why does `dags/postings_pipeline.py` keep imports minimal at module top-level?**
   Airflow 3's standalone `dag-processor` re-parses every Python file in `dags/` periodically (isolated from the scheduler so the scheduler never executes user DAG code). Heavy imports, database connections, or Kafka clients at top-level slow down parsing, burn memory, and break unit tests; moving runtime execution into `BashOperator` keeps parsing sub-second.
5. **What happens if `consume_and_load` succeeds and `dbt_build` fails?**
   Airflow marks `consume_and_load` as `success` and retries only `dbt_build` (up to `retries=2` with `retry_delay=2 minutes`). Even if someone clears the whole DAG run and re-runs `consume_and_load`, Kafka offsets were already committed and Postgres upserts are idempotent, so re-running is safe.

---

## 4. dbt

### What it does in this project

dbt owns the **T** in ELT: turning `raw.postings` into clean, tested, documented analytics tables inside `warehouse-postgres`. `dbt build` runs models and data tests in topological DAG order (`raw.postings` source tests → `stg_postings` view → `skill_demand_daily` and `top_skills_by_role` tables → mart tests). All connection secrets come from environment variables via `dbt/profiles.yml` (copied from `dbt/profiles.yml.example`).

### Files to read in order

1. `dbt/dbt_project.yml` (materializations and custom schema config: `staging` views, `marts` tables)
2. `dbt/profiles.yml.example` (`env_var()` templating and `| as_number` port casting)
3. `dbt/models/staging/sources.yml` (source declaration and raw data tests)
4. `dbt/models/staging/stg_postings.sql` (1:1 cleaning view referencing `{{ source('raw', 'postings') }}`)
5. `dbt/models/marts/skill_demand_daily.sql` and `dbt/models/marts/top_skills_by_role.sql` (mart tables referencing `{{ ref('stg_postings') }}`)
6. `dbt/models/marts/schema.yml` (`unique`, `not_null`, `accepted_values`, and `relationships` tests)

### Hands-on exercises

1. **Inspect the compiled SQL dbt actually sends to Postgres:** After `make dbt-build`, open `dbt/target/compiled/postings_pipeline/models/marts/top_skills_by_role.sql` and see how `{{ ref('stg_postings') }}` resolved to `"warehouse"."analytics_staging"."stg_postings"`.
2. **Watch `dbt build` catch bad data:** Insert one row into `raw.postings` with an invalid role `'wizard_engineer'`, run `make dbt-build`, and observe the `accepted_values` test on `top_skills_by_role.role` fail! Delete that test row and re-run `make dbt-build` to return to green.
3. **Run selective graph execution:** Practice dbt node selection operators:
   ```bash
   .venv/bin/dbt build --project-dir dbt --profiles-dir dbt --select +skill_demand_daily
   ```
   Notice dbt runs `stg_postings` and `skill_demand_daily` (plus their tests) without rebuilding `top_skills_by_role`.
4. **Trace why schemas are named `analytics_staging` and `analytics_marts`:** Check `WAREHOUSE_DB_SCHEMA=analytics` in `.env` combined with `+schema: staging` / `+schema: marts` in `dbt/dbt_project.yml` (dbt's default `generate_schema_name` concatenates `<target.schema>_<custom_schema>`).

### Interview questions & short answers

1. **Why use `dbt build` instead of `dbt run` followed by `dbt test`?**
   `dbt build` interleaves model execution and tests along the DAG. If a source test on `raw.postings` fails (say, a duplicate `event_id`), `dbt build` halts before rebuilding downstream marts—preventing bad data from silently propagating to `skill_demand_daily` and `top_skills_by_role`.
2. **Why materialize `stg_postings` as a `view` and the marts as `table`s?**
   `stg_postings` is a lightweight renaming/casting layer queried only during dbt builds, so a view costs zero storage and is always fresh. `skill_demand_daily` and `top_skills_by_role` perform JSONB lateral unnests, aggregations, and window functions (`row_number()`), so materializing them as tables makes BI queries and Parquet exports instant.
3. **How does dbt build its lineage DAG automatically?**
   Every `{{ source('raw', 'postings') }}` and `{{ ref('stg_postings') }}` Jinja macro registers a dependency edge during `dbt parse`. dbt topologically sorts those edges so `stg_postings` always builds before `skill_demand_daily` and `top_skills_by_role`, and enables `--select +model` / `model+` partial runs.
4. **Why test `relationships` between `top_skills_by_role.skill` and `skill_demand_daily.skill`?**
   It enforces cross-mart referential integrity: every skill ranked by role must appear in the daily demand mart (and every role must exist in `stg_postings`). Combined with `unique` + `not_null` on surrogate keys (`skill_day_key`, `role_skill_key`) and `accepted_values` on `role`, it catches join fan-outs, schema drift, and unexpected category values automatically.
5. **Why is `profiles.yml` gitignored while `profiles.yml.example` is committed?**
   Even when credentials come from `env_var()`, developers often add local overrides or personal targets to `profiles.yml`. Gitignoring `profiles.yml` guarantees no secrets or machine-specific settings leak into git, while CI parses directly against `profiles.yml.example` so the template never drifts out of sync.

---

## 5. Databricks (PySpark, Delta Lake & Asset Bundles)

### What it does in this project

Databricks is the **optional Stage 4 analytics layer** (run on Databricks Free Edition Serverless compute). `databricks/export_mart.py` exports `analytics_marts.skill_demand_daily` from PostgreSQL to a typed Snappy-compressed Parquet file. After uploading that Parquet file to a Unity Catalog Volume, `databricks/notebooks/skill_trends.py` builds a dense calendar spine per skill, computes a true 7-calendar-day moving average in PySpark, and writes a Unity Catalog **Delta table** (`workspace.default.skill_trends_7d`), packaged as a reproducible job via a **Databricks Asset Bundle** (`databricks/databricks.yml`).

### Files to read in order

1. `databricks/export_mart.py` (Postgres → explicit PyArrow schema → Snappy Parquet)
2. `databricks/notebooks/skill_trends.py` (Databricks notebook source format, widgets, calendar spine densification, PySpark `Window` function, Delta table write)
3. `databricks/databricks.yml` (Asset Bundle variables, Serverless notebook job, dev target)
4. `README.md` (Databricks Free Edition setup and upload steps)

### Hands-on exercises

1. **Inspect the exported Parquet schema and statistics locally:** After `make export`, run:
   ```bash
   .venv/bin/python -c "import pyarrow.parquet as pq; pf = pq.ParquetFile('exports/skill_demand_daily.parquet'); print(pf.metadata); print(pf.schema_arrow)"
   ```
   Verify exact Arrow types (`date32`, `string`, `int64`, `double`) and Snappy compression.
2. **Deploy and run on Databricks Free Edition:** Follow the Stage 4 steps in `README.md` to upload `exports/skill_demand_daily.parquet` and run `skill_trends_job`. Compare `posting_count` vs `rolling_7d_avg_postings` for a single skill across all 14 dates.
3. **Explore Delta Lake time travel:** Run `skill_trends_job` twice (for example, after adding a second seed locally and re-exporting), then in Databricks SQL Editor run:
   ```sql
   DESCRIBE HISTORY workspace.default.skill_trends_7d;
   SELECT COUNT(*) FROM workspace.default.skill_trends_7d VERSION AS OF 0;
   ```
   Observe Delta's transaction log versions and atomic `overwrite` behavior.
4. **Compare dense-spine vs sparse `rowsBetween(-6, 0)`:** In a scratch notebook cell, run the `Window` calculation directly on `daily_df` (without the `calendar_dates` cross-join) and compare against `trends_df` for a lower-frequency skill like `terraform` or `redis`.

### Interview questions & short answers

1. **Why build a `(skill, posted_date)` date spine before applying `Window.rowsBetween(-6, 0)`?**
   `skill_demand_daily` only has rows for days when a skill appeared in at least one posting. Without a date spine filling quiet days with `0`, `rowsBetween(-6, 0)` averages the last 7 *active* rows (potentially spanning 10+ calendar days) and `rangeBetween` divides only by active days—both bias the 7-day moving average upward.
2. **Why export from PostgreSQL as Parquet with an explicit PyArrow schema instead of CSV?**
   Parquet is columnar, compressed, and embeds column types (`date32`, `int64`, `float64`), eliminating CSV quoting bugs and Spark schema-inference passes. Explicitly converting PostgreSQL `NUMERIC` (`Decimal`) to `float64` avoids Arrow/Spark decimal precision mismatches.
3. **What does Delta Lake add on top of plain Parquet files?**
   Delta Lake stores data in Parquet files plus a `_delta_log` JSON transaction log that adds ACID transactions (atomic overwrites so readers never see half-written tables), schema enforcement and evolution (`overwriteSchema`), time travel (`VERSION AS OF`), and Unity Catalog governance.
4. **What is a Databricks Asset Bundle (`databricks.yml`) and why use it instead of clicking in the UI?**
   DABs are infrastructure-as-code for Databricks jobs, notebooks, pipelines, and variables. Storing `databricks/databricks.yml` in git lets you validate (`databricks bundle validate`), version-control job parameters, and promote the exact same definition across `dev` and `prod` targets reproducibly.
5. **Why does `skill_trends_job` omit `new_cluster` in `databricks/databricks.yml`, and how does authentication avoid secrets in git?**
   Omitting classic cluster specs runs the notebook task on Databricks **Serverless compute**, which is the compute model supported by Databricks Free Edition (and starts in seconds without cluster provisioning overhead). Workspace credentials live in `~/.databrickscfg` via `databricks auth login` and are gitignored.
