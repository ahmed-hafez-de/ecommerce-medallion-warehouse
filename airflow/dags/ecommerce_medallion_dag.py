"""
DAG:         ecommerce_medallion_pipeline
Description: Orchestrates the end-to-end Medallion (Bronze -> Silver -> Gold)
             e-commerce sales data warehouse pipeline with automated circuit-breaker
             data quality gates at every layer boundary.
"""

from datetime import datetime, timedelta
from pathlib import Path
import logging
import sys

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Ensure /opt/airflow is on sys.path so `src.ingestion.load_bronze` can be imported
AIRFLOW_HOME = Path("/opt/airflow")
if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from src.ingestion.load_bronze import load_csv_to_bronze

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
    """Dynamically locates the source CSV and loads it into bronze.raw_transactions."""
    full_csv = DATA_DIR / "online_retail.csv"
    sample_csv = DATA_DIR / "sample" / "sample_transactions.csv"

    if full_csv.exists():
        target_csv = full_csv
    elif sample_csv.exists():
        target_csv = sample_csv
    else:
        csv_files = sorted(DATA_DIR.rglob("*.csv"))
        if not csv_files:
            raise AirflowFailException(f"No CSV files found under {DATA_DIR}")
        target_csv = csv_files[0]

    logging.info("Starting Bronze ingestion from source file: %s", target_csv)
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    db_uri = hook.get_uri()

    rows_loaded = load_csv_to_bronze(csv_path=str(target_csv), db_uri=db_uri)
    logging.info("Successfully loaded %d rows from %s into Bronze.", rows_loaded, target_csv.name)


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
        logging.info(f"{'TEST_ID':<10} | {'LAYER':<8} | {'STATUS':<8} | {'FAILED':<8} | {'ASSERTION NAME':<40} | DETAILS")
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
                failures.append(f"[{sql_path.name} - {test_id}] {assertion_name} (failed_rows={failed_rows}): {details}")

        logging.info("=" * 110)

    if failures:
        failure_summary = "\n  - ".join(failures)
        raise AirflowFailException(
            f"Quality Gate FAILED ({len(failures)} failed check(s)):\n  - {failure_summary}"
        )

    logging.info("Quality Gate PASSED for %s.", [Path(f).name for f in sql_files])


def verify_bronze_layer(**kwargs) -> None:
    """Verifies bronze.raw_transactions is non-empty and has no missing batch metadata."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    total_rows, missing_meta = hook.get_first(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) FILTER (WHERE _batch_id IS NULL OR _source_file IS NULL) AS missing_meta
        FROM bronze.raw_transactions;
        """
    )
    logging.info("Bronze check -> total_rows=%d, missing_metadata=%d", total_rows, missing_meta)

    if total_rows == 0:
        raise AirflowFailException("Bronze Quality Gate FAILED: bronze.raw_transactions has 0 rows.")
    if missing_meta > 0:
        raise AirflowFailException(f"Bronze Quality Gate FAILED: {missing_meta} rows missing _batch_id or _source_file.")

    logging.info("Bronze Quality Gate PASSED.")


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
        op_kwargs={
            "sql_files": [
                str(QUALITY_DIR / "verify_silver.sql")
            ]
        },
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
