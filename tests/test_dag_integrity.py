"""
Integrity and structure tests for the Airflow Medallion Pipeline DAG.
"""

from pathlib import Path

import pytest

airflow_models = pytest.importorskip("airflow.models")
DagBag = airflow_models.DagBag


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    """Load DAGs from airflow/dags (host) or /opt/airflow/dags (container)."""
    dag_folder = "airflow/dags" if Path("airflow/dags").exists() else "dags"
    return DagBag(dag_folder=dag_folder, include_examples=False)


def test_dagbag_no_import_errors(dagbag: DagBag) -> None:
    """Assert all DAG files load with zero import or syntax errors."""
    assert len(dagbag.import_errors) == 0, f"DAG import errors: {dagbag.import_errors}"


def test_medallion_dag_structure(dagbag: DagBag) -> None:
    """Assert the Medallion DAG contains all required tasks in correct sequence."""
    dag_id = "ecommerce_medallion_pipeline"
    assert dag_id in dagbag.dags, f"DAG '{dag_id}' not found in DagBag"

    dag = dagbag.dags[dag_id]
    assert dag.max_active_runs == 1
    assert dag.catchup is False

    expected_tasks = {
        "ingest_bronze",
        "verify_bronze",
        "transform_silver",
        "verify_silver",
        "transform_gold_dimensions",
        "verify_gold_dimensions",
        "transform_gold_fact_sales",
        "transform_gold_mart_rfm",
        "verify_gold_facts",
    }
    assert set(dag.task_dict.keys()) == expected_tasks

    task_order = [
        "ingest_bronze",
        "verify_bronze",
        "transform_silver",
        "verify_silver",
        "transform_gold_dimensions",
        "verify_gold_dimensions",
        "transform_gold_fact_sales",
        "transform_gold_mart_rfm",
        "verify_gold_facts",
    ]
    for i in range(len(task_order) - 1):
        upstream = dag.get_task(task_order[i])
        downstream = dag.get_task(task_order[i + 1])
        assert downstream.task_id in [t.task_id for t in upstream.downstream_list], (
            f"Expected {upstream.task_id} -> {downstream.task_id}"
        )
