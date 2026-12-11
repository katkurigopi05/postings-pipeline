# postings-pipeline

A local, free streaming data pipeline over **synthetic job-posting events** built to learn **Kafka**, **PostgreSQL**, **Airflow**, **dbt**, and **Databricks** end to end.

Every stage except the optional Databricks Free Edition notebook runs locally on a 16 GB Apple Silicon Mac using Docker Compose (~3.6 GB total `mem_limit`), with all published ports bound strictly to `127.0.0.1`.

## Architecture

```mermaid
flowchart LR
    P["Python Producer (producer/produce.py)"] -->|"JSON events keyed by event_id"| K["Kafka KRaft Broker (topic: postings.raw)"]
    subgraph AF["Airflow DAG: postings_pipeline (every 10 min)"]
        C["Task 1: consume_and_load (consumer/load.py)"] -->|"then"| D["Task 2: dbt build (models + tests)"]
    end
    K -->|"bounded batch + manual offset commit"| C
    C -->|"idempotent upsert: raw.postings"| PG["Warehouse PostgreSQL 16 (127.0.0.1:5434)"]
    D -->|"analytics_staging + analytics_marts"| PG
    PG -->|"databricks/export_mart.py"| PQ["Parquet Export (skill_demand_daily.parquet)"]
    PQ -->|"manual upload to UC Volume"| DBX["Databricks Free Edition (skill_trends.py -> Delta)"]
```

### What each stage does

1. **Producer (`producer/events.py`, `producer/produce.py`)**: Generates deterministic synthetic job postings (seeded PRNG, no scraping, no personal data) and publishes them to Kafka topic `postings.raw` keyed by `event_id`.
2. **Batch Consumer (`consumer/load.py`)**: Reads a bounded batch from Kafka with auto-commit disabled, upserts into `raw.postings` in PostgreSQL using `ON CONFLICT (event_id) DO NOTHING`, and commits Kafka offsets only after PostgreSQL commits.
3. **Orchestration & Transformation (`dags/postings_pipeline.py`, `dbt/`)**: An Airflow DAG runs every 10 minutes (catchup off, 2 retries) to execute `consume_and_load` followed by `dbt build`, creating staging views (`analytics_staging.stg_postings`) and tested mart tables (`analytics_marts.skill_demand_daily`, `analytics_marts.top_skills_by_role`).
4. **Optional Analytics (`databricks/`)**: Exports `skill_demand_daily` to Parquet for upload into **Databricks Free Edition**, where a PySpark notebook computes a 7-calendar-day moving average per skill and writes a Unity Catalog Delta table.

## Prerequisites

- **macOS (Apple Silicon) or Linux** with at least **16 GB RAM** (allocate 4–6 GB RAM to Docker Desktop)
- **Docker Desktop** with Docker Compose v2 (`docker compose version`)
- **Python 3.12** for host CLI commands (`make produce`, `make load`, `make dbt-build`, `make test`, `make export`)
- **GNU Make** (pre-installed on macOS via Xcode Command Line Tools)
- *(Optional, Stage 4 only)* A free **Databricks Free Edition** account and the Databricks CLI

### Local ports (all bound to `127.0.0.1`)

| Service | Host Address | Notes |
| --- | --- | --- |
| Kafka (KRaft broker) | `127.0.0.1:9092` | Internal containers connect via `kafka:29092` |
| Warehouse PostgreSQL 16 | `127.0.0.1:5434` | Internal containers connect via `warehouse-postgres:5432` |
| Airflow API Server & UI | `http://127.0.0.1:8082` | Airflow 3 `api-server` + `SimpleAuthManager`; login uses `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Airflow Metadata PostgreSQL 16 | *(internal only)* | Not published on the host |

## Run it in 5 commands

```bash
# 1. Create local env and dbt profile files (both are gitignored)
cp .env.example .env && cp dbt/profiles.yml.example dbt/profiles.yml

# 2. Create a local Python 3.12 virtualenv and install pinned CLI/test dependencies
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt

# 3. Build and start Kafka, both Postgres databases, and Airflow (~3.6 GB ceiling)
make up

# 4. Publish 100 synthetic job-posting events to Kafka topic postings.raw
make produce

# 5. Load the batch into Postgres and build + test all dbt models
make load && make dbt-build
```

### Triggering through Airflow

Once `make up` finishes (wait ~45–60 seconds for the Airflow 3 `api-server` healthcheck at `http://127.0.0.1:8082/api/v2/monitor/health`):

1. Open **http://127.0.0.1:8082** and log in with the credentials in `.env` (default `admin` / `admin_local_dev`, managed by Airflow 3's `SimpleAuthManager`).
2. Find the **`postings_pipeline`** DAG, unpause it to enable execution, and click **Trigger DAG** (or run from your terminal):
   ```bash
   docker compose exec airflow airflow dags unpause postings_pipeline
   docker compose exec airflow airflow dags trigger postings_pipeline
   ```
3. Inspect the warehouse tables in Postgres:
   ```bash
   docker compose exec warehouse-postgres psql -U warehouse -d warehouse -c \
     "SELECT role, skill, posting_count, skill_rank FROM analytics_marts.top_skills_by_role WHERE skill_rank <= 3;"
   ```

## Running tests

```bash
make test
```

`tests/test_dag.py` automatically skips if `apache-airflow` 3.x (`airflow.sdk` and `apache-airflow-providers-standard`) is not installed in your host `.venv` (Airflow runs inside its Docker image; see `requirements-airflow.txt` if you want to install it locally too).

## Teardown

- **Stop containers while keeping Postgres volumes:**
  ```bash
  make down
  ```
- **Full reset (stops containers, deletes Postgres volumes, clears `dbt/target`, `exports/`, caches):**
  ```bash
  make clean
  ```
  *(Neither `make down` nor `make clean` deletes `.env` or `dbt/profiles.yml`.)*

## Troubleshooting

- **`Missing .env` or `Missing dbt/profiles.yml`**: Run command 1 above (`cp .env.example .env && cp dbt/profiles.yml.example dbt/profiles.yml`). Both files are intentionally gitignored so secrets are never committed.
- **Port already in use**: Ports `9092`, `5434`, and `8082` are configurable via `KAFKA_HOST_PORT`, `WAREHOUSE_DB_PORT`, and `AIRFLOW_WEB_PORT` in `.env`. Avoid reserved ports (`3000`, `3001`, `3002`, `5050`, `5432`, `5433`, `6379`, `8000`).
- **Airflow container is unhealthy or OOM-killed**: Check Docker Desktop → Settings → Resources and ensure at least **5–6 GB** of memory is allocated to Docker (the stack's combined `mem_limit` is ~3.6 GB, plus container overhead). Check the Airflow 3 health endpoint (`curl http://127.0.0.1:8082/api/v2/monitor/health`) and container logs (`docker compose logs airflow`).
- **`make produce` fails right after `make up`**: Wait until `docker compose ps` shows `kafka` as `healthy` (KRaft initialization usually takes 15–25 seconds).
- **`dbt build` fails with `relation "raw.postings" does not exist`**: Run `make load` (or trigger `postings_pipeline`) first; `consumer/load.py` creates `raw.postings` idempotently before inserting rows.
- **`dbt build` in Airflow fails on profile not found**: Ensure `dbt/profiles.yml` exists on the host (it is mounted into `/opt/airflow/project/dbt`).

## Optional Stage 4: Databricks Free Edition

Stages 1–3 work completely offline/locally with zero accounts. When you are ready to run the PySpark 7-day moving average stage:

1. **Export the mart locally to Parquet:**
   ```bash
   make export
   ```
   This writes `exports/skill_demand_daily.parquet` (gitignored).
2. **Sign up for Databricks Free Edition** and create a Unity Catalog Volume (if you don't already have one):
   - In the Databricks UI, go to **Catalog** → `workspace` → `default` → **Create** → **Volume** named `postings_exports`.
   - Upload `exports/skill_demand_daily.parquet` into `/Volumes/workspace/default/postings_exports/`.
3. **Option A — Deploy via Databricks Asset Bundle (recommended):**
   ```bash
   # Authenticate once (stores profile in ~/.databrickscfg, which is gitignored)
   databricks auth login --host https://<your-free-edition-workspace-url>

   # Deploy and run the bundle job on Serverless compute
   cd databricks
   databricks bundle validate
   databricks bundle deploy -t dev
   databricks bundle run skill_trends_job -t dev
   ```
4. **Option B — Run the notebook manually in the UI:**
   - Import `databricks/notebooks/skill_trends.py` into your Databricks Workspace, attach Serverless compute, verify the `input_path` / `output_table` widgets, and click **Run all**.
5. **Query the resulting Delta table in Databricks SQL Editor:**
   ```sql
   SELECT *
   FROM workspace.default.skill_trends_7d
   ORDER BY posted_date DESC, rolling_7d_avg_postings DESC
   LIMIT 20;
   ```

## Learning guide

See [LEARNING.md](LEARNING.md) for a tool-by-tool reading path, hands-on exercises against this repo, and interview questions with answers drawn directly from this codebase.
