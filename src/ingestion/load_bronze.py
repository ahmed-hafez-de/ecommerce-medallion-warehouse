import hashlib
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

# Dynamic path resolution
PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONTAINER_ROOT = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
REPO_ROOT = CONTAINER_ROOT if (CONTAINER_ROOT / "src").exists() else PROJECT_ROOT

SCHEMA_SQL_PATH = os.getenv(
    "BRONZE_SCHEMA_PATH",
    str(REPO_ROOT / "src" / "transformation" / "01_bronze_schema.sql"),
)
DEFAULT_CSV_PATH = os.getenv(
    "BRONZE_CSV_PATH",
    str(REPO_ROOT / "data" / "online_retail.csv"),
)


def compute_batch_id(csv_file: Path) -> str:
    """Return a SHA-256 hex digest of the file's raw bytes."""
    with csv_file.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def detect_encoding(csv_file: Path) -> str:
    """Return 'utf-8' if the file decodes cleanly, otherwise 'latin-1'."""
    try:
        csv_file.read_bytes().decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError:
        return "latin-1"


def load_csv_to_bronze(
    csv_path: str | None = None,
    db_uri: str | None = None,
) -> int:
    """Load a CSV file into bronze.raw_transactions, idempotently."""
    db_uri = db_uri or os.environ.get("WAREHOUSE_DB_URI")
    if not db_uri:
        raise ValueError("WAREHOUSE_DB_URI environment variable is not set.")

    csv_path = csv_path or os.environ.get("BRONZE_SOURCE_CSV", DEFAULT_CSV_PATH)
    csv_file = Path(csv_path)
    if not csv_file.exists():
        raise FileNotFoundError(f"CSV file not found at: {csv_file}")

    batch_id = compute_batch_id(csv_file)
    encoding = detect_encoding(csv_file)
    logger.info("Batch %s: reading %s (encoding=%s)", batch_id[:12], csv_file, encoding)
    df = pd.read_csv(csv_file, dtype=str, encoding=encoding).rename(columns=COLUMN_MAP)

    # Audit columns: every row knows its batch and source file
    df["_batch_id"] = batch_id
    df["_source_file"] = csv_file.name

    engine = create_engine(db_uri)

    # Ensure the bronze schema and table exist before loading
    sql_script = Path(SCHEMA_SQL_PATH).read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(sql_script))

    logger.info(
        "Replacing batch %s in bronze.raw_transactions (%d rows)...", batch_id[:12], len(df)
    )
    with engine.begin() as conn:
        conn.execute(
            text("DELETE FROM bronze.raw_transactions WHERE _batch_id = :batch_id"),
            {"batch_id": batch_id},
        )
        df.to_sql(
            name="raw_transactions",
            con=conn,
            schema="bronze",
            if_exists="append",
            index=False,
            chunksize=5000,
        )

    logger.info("Successfully loaded %d rows for batch %s.", len(df), batch_id[:12])
    return len(df)


if __name__ == "__main__":
    rows_loaded = load_csv_to_bronze()
    logger.info("Bronze load finished: %d rows.", rows_loaded)
