"""Tests for the Airflow 3 DAG structure and task dependencies.

Automatically skipped when apache-airflow 3.x (Task SDK + standard provider) is
not installed locally (Airflow runs inside its Docker image in normal local workflows).
"""

from __future__ import annotations

import pytest

pytest.importorskip("airflow.sdk")
standard_bash = pytest.importorskip("airflow.providers.standard.operators.bash")


def test_postings_pipeline_dag_imports_and_has_expected_task_order() -> None:
    from dags import postings_pipeline

    dag = postings_pipeline.dag

    assert dag.dag_id == "postings_pipeline"
    assert dag.schedule == "*/10 * * * *"
    assert dag.catchup is False
    assert dag.default_args["retries"] >= 1

    assert set(dag.task_ids) == {"consume_and_load", "dbt_build"}

    consume_task = dag.get_task("consume_and_load")
    dbt_task = dag.get_task("dbt_build")

    assert isinstance(consume_task, standard_bash.BashOperator)
    assert isinstance(dbt_task, standard_bash.BashOperator)
    assert consume_task.upstream_task_ids == set()
    assert consume_task.downstream_task_ids == {"dbt_build"}
    assert dbt_task.upstream_task_ids == {"consume_and_load"}
    assert dbt_task.downstream_task_ids == set()
