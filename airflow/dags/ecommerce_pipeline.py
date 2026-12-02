from datetime import datetime, timedelta
from email.policy import default
from airflow.decorators import dag, task

from ingestion.load_bronze import load_csv_to_bronze

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

@dag(
    dag_id="ecommerce_bronze_ingestion",
    description="Load raw transaction CSV into bronze.raw_transactions",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
)
def ecommerce_bronze_pipeline():

    @task
    def load_to_bronze() -> int:
        """"Execute CSV-to-Postgres Bronze ingestion and log row count."""
        rows_loaded = load_csv_to_bronze()
        return rows_loaded

    load_to_bronze()

ecommerce_bronze_pipeline()
