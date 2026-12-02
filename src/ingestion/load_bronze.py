import logging
import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Map CSV header names -> Postgres column names
COLUMN_MAP = {
    "InvoiceNo": "invoice_no",
    "StockCode": "stock_code",
    "Description": "description",
    "Quantity": "quantity",
    "InvoiceDate": "invoice_date",
    "UnitPrice": "unit_price",
    "CustomerID": "customer_id",
    "Country": "country",
}

DEFAULT_CSV_PATH = "/opt/airflow/data/sample/sample_transactions.csv"
SCHEMA_SQL_PATH = "/opt/airflow/src/transformation/01_bronze_schema.sql"


def load_csv_to_bronze(
    csv_path: str = DEFAULT_CSV_PATH,
    db_uri: str | None = None,
) -> int:
    """Read raw CSV and append rows into bronze.raw_transactions."""
    db_uri = db_uri or os.environ.get("WAREHOUSE_DB_URI")
    if not db_uri:
        raise ValueError("WAREHOUSE_DB_URI environment variable is not set.")

    csv_file = Path(csv_path)
    if not csv_file.exists():
        raise FileNotFoundError(f"CSV file not found at: {csv_file}")

    logger.info("Reading CSV from %s", csv_file)
    df = pd.read_csv(csv_file, dtype=str).rename(columns=COLUMN_MAP)

    engine = create_engine(db_uri)

    # Ensure the bronze schema and table exist before loading
    sql_script = Path(SCHEMA_SQL_PATH).read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(sql_script))

    logger.info("Loading %d rows into bronze.raw_transactions...", len(df))
    df.to_sql(
        name="raw_transactions",
        con=engine,
        schema="bronze",
        if_exists="append",
        index=False,
        chunksize=5000,
    )

    logger.info("Successfully loaded %d rows.", len(df))
    return len(df)


if __name__ == "__main__":
    rows_loaded = load_csv_to_bronze()
    logger.info("Successfully loaded %d rows into bronze.raw_transactions.", rows_loaded)
