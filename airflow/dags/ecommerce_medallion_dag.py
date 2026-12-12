"""
DAG:         ecommerce_medallion_pipeline
Description: Orchestrates the end-to-end Medallion (Bronze -> Silver -> Gold)
             e-commerce sales data warehouse pipeline with automated circuit-breaker
             data quality gates at every layer boundary.
"""

import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from airflow import DAG

# Dynamic root resolution
PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTAINER_ROOT = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
AIRFLOW_HOME = CONTAINER_ROOT if (CONTAINER_ROOT / "src").exists() else PROJECT_ROOT

if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from src.ingestion.load_bronze import load_csv_to_bronze  # noqa: E402

# ============================================================================
# Constants & Paths
# ============================================================================
CONN_ID = "postgres_warehouse"
DATA_DIR = AIRFLOW_HOME / "data"
TRANSFORM_DIR = AIRFLOW_HOME / "src" / "transformation"
QUALITY_DIR = AIRFLOW_HOME / "src" / "quality"

default_args = {
    "owner": "data_engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


# ============================================================================
# Task Callables
# ============================================================================
def run_bronze_ingestion(**kwargs) -> None:
    """
    Loads the production dataset into bronze.raw_transactions.
    Prevents silent fallback to sample data unless ALLOW_SAMPLE_FALLBACK=true.
    """
    explicit_csv = os.getenv("BRONZE_SOURCE_CSV")
    allow_sample = os.getenv("ALLOW_SAMPLE_FALLBACK", "false").strip().lower() == "true"

    full_csv = DATA_DIR / "online_retail.csv"
    sample_csv = DATA_DIR / "sample" / "sample_transactions.csv"

    if explicit_csv and Path(explicit_csv).exists():
        target_csv = Path(explicit_csv)
    elif full_csv.exists():
        target_csv = full_csv
    elif allow_sample and sample_csv.exists():
        logging.warning(
            "ALLOW_SAMPLE_FALLBACK=true: Running ingestion on sample dataset %s", sample_csv
        )
        target_csv = sample_csv
    else:
        raise AirflowFailException(
            "Full dataset 'data/online_retail.csv' not found. "
            "To explicitly run on sample data, set ALLOW_SAMPLE_FALLBACK=true in the environment."
        )

    logging.info("Starting Bronze ingestion from source file: %s", target_csv)
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    db_uri = hook.get_uri()

    rows_loaded = load_csv_to_bronze(csv_path=str(target_csv), db_uri=db_uri)
    logging.info("Successfully loaded %d rows from %s into Bronze.", rows_loaded, target_csv.name)


def verify_bronze_layer(**kwargs) -> None:
    """
    Verifies bronze.raw_transactions has rows, non-empty audit metadata,
    and a fresh batch loaded within the last 24 hours.
    """
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    total_rows, missing_meta, latest_loaded_at = hook.get_first(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (
                WHERE _batch_id IS NULL OR TRIM(_batch_id) = '' OR _source_file IS NULL
            ) AS missing_meta,
            MAX(_loaded_at) AS latest_loaded_at
        FROM bronze.raw_transactions;
        """
    )

    logging.info(
        "Bronze check -> total_rows=%d, missing_metadata=%d, latest_loaded_at=%s",
        total_rows,
        missing_meta,
        latest_loaded_at,
    )

    if total_rows == 0 or latest_loaded_at is None:
        raise AirflowFailException(
            "Bronze Quality Gate FAILED: bronze.raw_transactions has 0 rows."
        )
    if missing_meta > 0:
        raise AirflowFailException(
            f"Bronze Quality Gate FAILED: {missing_meta} rows have missing or empty audit metadata."
        )

    # Freshness check: ensure latest batch arrived within the last 24 hours
    now_utc = datetime.now(timezone.utc)
    if latest_loaded_at.tzinfo is None:
        latest_loaded_at = latest_loaded_at.replace(tzinfo=timezone.utc)

    age = now_utc - latest_loaded_at
    if age > timedelta(hours=24):
        raise AirflowFailException(
            f"Bronze Freshness Gate FAILED: Latest batch is stale "
            f"(loaded at {latest_loaded_at.isoformat()}, age={age})."
        )

    logging.info("Bronze Quality & Freshness Gate PASSED.")


def run_quality_gate(sql_files: list[str], **kwargs) -> None:
    """
    Executes one or more data quality SQL scripts and acts as a circuit breaker.
    Raises AirflowFailException immediately if any assertion fails.
    """
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    failures = []

    for file_path in sql_files:
        sql_path = Path(file_path)
        if not sql_path.exists():
            raise AirflowFailException(f"Quality SQL file not found: {sql_path}")

        logging.info("Executing Quality Gate: %s", sql_path.name)
        sql_query = sql_path.read_text(encoding="utf-8")
        records = hook.get_records(sql_query)

        if not records:
            raise AirflowFailException(
                f"Quality gate {sql_path.name} returned 0 rows—expected assertion results."
            )

        logging.info("=" * 110)
        logging.info(
            f"{'TEST_ID':<10} | {'LAYER':<8} | {'STATUS':<8} | "
            f"{'FAILED':<8} | {'ASSERTION NAME':<40} | DETAILS"
        )
        logging.info("-" * 110)

        for row in records:
            if len(row) >= 6:
                test_id, layer, assertion_name, status, details, failed_rows = row[:6]
            else:
                assertion_name, failed_rows = row[0], row[1]
                test_id, layer, details = "N/A", "check", ""
                status = "PASSED" if int(failed_rows) == 0 else "FAILED"

            logging.info(
                f"{str(test_id):<10} | {str(layer):<8} | {str(status):<8} | "
                f"{str(failed_rows):<8} | {str(assertion_name):<40} | {details}"
            )

            if str(status).upper() != "PASSED" or int(failed_rows) > 0:
                failures.append(
                    f"[{sql_path.name} - {test_id}] {assertion_name} "
                    f"(failed_rows={failed_rows}): {details}"
                )

        logging.info("=" * 110)

    if failures:
        failure_summary = "\n  - ".join(failures)
        raise AirflowFailException(
            f"Quality Gate FAILED ({len(failures)} failed check(s)):\n  - {failure_summary}"
        )

    logging.info("Quality Gate PASSED for %s.", [Path(f).name for f in sql_files])


# ============================================================================
# DAG Definition & Task Dependencies
# ============================================================================
with DAG(
    dag_id="ecommerce_medallion_pipeline",
    description="End-to-end Bronze -> Silver -> Gold Medallion ETL with quality circuit breakers",
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    template_searchpath=[str(TRANSFORM_DIR)],
    tags=["ecommerce", "medallion", "warehouse"],
) as dag:
    ingest_bronze = PythonOperator(
        task_id="ingest_bronze",
        python_callable=run_bronze_ingestion,
    )

    verify_bronze = PythonOperator(
        task_id="verify_bronze",
        python_callable=verify_bronze_layer,
    )

    transform_silver = SQLExecuteQueryOperator(
        task_id="transform_silver",
        conn_id=CONN_ID,
        sql=[
            "02_silver_schema.sql",
            "03_transform_silver.sql",
        ],
    )

    verify_silver = PythonOperator(
        task_id="verify_silver",
        python_callable=run_quality_gate,
        op_kwargs={"sql_files": [str(QUALITY_DIR / "verify_silver.sql")]},
    )

    transform_gold_dimensions = SQLExecuteQueryOperator(
        task_id="transform_gold_dimensions",
        conn_id=CONN_ID,
        sql="04_gold_dimensions.sql",
    )

    verify_gold_dimensions = PythonOperator(
        task_id="verify_gold_dimensions",
        python_callable=run_quality_gate,
        op_kwargs={"sql_files": [str(QUALITY_DIR / "verify_dimensions.sql")]},
    )

    transform_gold_fact_sales = SQLExecuteQueryOperator(
        task_id="transform_gold_fact_sales",
        conn_id=CONN_ID,
        sql="05_gold_fact_sales.sql",
    )

    transform_gold_mart_rfm = SQLExecuteQueryOperator(
        task_id="transform_gold_mart_rfm",
        conn_id=CONN_ID,
        sql="06_gold_mart_rfm.sql",
    )

    verify_gold_facts = PythonOperator(
        task_id="verify_gold_facts",
        python_callable=run_quality_gate,
        op_kwargs={"sql_files": [str(QUALITY_DIR / "verify_gold_facts.sql")]},
    )

    (
        ingest_bronze
        >> verify_bronze
        >> transform_silver
        >> verify_silver
        >> transform_gold_dimensions
        >> verify_gold_dimensions
        >> transform_gold_fact_sales
        >> transform_gold_mart_rfm
        >> verify_gold_facts
    )
