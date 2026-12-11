"""Airflow DAG: consume a batch of job postings from Kafka, then run dbt build.

Runs every 10 minutes with catchup disabled. Both tasks invoke the isolated
pipeline virtualenv (PIPELINE_PYTHON / DBT_BIN) via BashOperator so:
1. Scheduler DAG parsing stays fast and never imports confluent-kafka or psycopg.
2. dbt-postgres dependencies stay isolated from Airflow's own Python packages.
3. The exact same CLI commands work in Docker, locally via Make, and in CI.
"""

from __future__ import annotations

import os
import shlex
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = os.getenv(
    "PIPELINE_PROJECT_DIR",
    str(Path(__file__).resolve().parent.parent),
)
PIPELINE_PYTHON = os.getenv("PIPELINE_PYTHON", sys.executable)
DBT_BIN = os.getenv("DBT_BIN", "dbt")
DBT_PROJECT_DIR = os.path.join(PROJECT_DIR, "dbt")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", DBT_PROJECT_DIR)
CONSUMER_SCRIPT = os.path.join(PROJECT_DIR, "consumer", "load.py")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="postings_pipeline",
    description="Consume synthetic job postings from Kafka into Postgres, then build and test dbt models.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["kafka", "postgres", "dbt", "postings"],
) as dag:
    consume_and_load = BashOperator(
        task_id="consume_and_load",
        bash_command=f"{shlex.quote(PIPELINE_PYTHON)} {shlex.quote(CONSUMER_SCRIPT)}",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{shlex.quote(DBT_BIN)} build "
            f"--project-dir {shlex.quote(DBT_PROJECT_DIR)} "
            f"--profiles-dir {shlex.quote(DBT_PROFILES_DIR)}"
        ),
    )

    consume_and_load >> dbt_build
