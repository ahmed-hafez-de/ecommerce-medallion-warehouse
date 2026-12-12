"""
Unit tests for Bronze layer data ingestion and helper functions.
"""

from pathlib import Path

import pandas as pd

from src.ingestion.load_bronze import (
    COLUMN_MAP,
    compute_batch_id,
    detect_encoding,
)


def test_column_map_structure() -> None:
    """Assert all 8 standard e-commerce retail columns are mapped."""
    expected_source_cols = {
        "InvoiceNo",
        "StockCode",
        "Description",
        "Quantity",
        "InvoiceDate",
        "UnitPrice",
        "CustomerID",
        "Country",
    }
    assert set(COLUMN_MAP.keys()) == expected_source_cols
    assert len(set(COLUMN_MAP.values())) == 8
    assert COLUMN_MAP["InvoiceNo"] == "invoice_no"
    assert COLUMN_MAP["CustomerID"] == "customer_id"


def test_compute_batch_id_deterministic(tmp_path: Path) -> None:
    """Assert identical file contents produce identical SHA-256 batch IDs."""
    file_a = tmp_path / "test_a.csv"
    file_b = tmp_path / "test_b.csv"
    file_c = tmp_path / "test_c.csv"

    content_1 = b"InvoiceNo,StockCode\n536365,85123A\n"
    content_2 = b"InvoiceNo,StockCode\n536366,22633\n"

    file_a.write_bytes(content_1)
    file_b.write_bytes(content_1)
    file_c.write_bytes(content_2)

    hash_a = compute_batch_id(file_a)
    hash_b = compute_batch_id(file_b)
    hash_c = compute_batch_id(file_c)

    assert hash_a == hash_b
    assert hash_a != hash_c
    assert len(hash_a) == 64


def test_detect_encoding_utf8(tmp_path: Path) -> None:
    """Assert UTF-8 encoded files are detected correctly."""
    utf8_file = tmp_path / "utf8.csv"
    utf8_file.write_text("InvoiceNo,Description\n536365,WHITE HANGING HEART", encoding="utf-8")
    assert detect_encoding(utf8_file) == "utf-8"


def test_detect_encoding_latin1(tmp_path: Path) -> None:
    """Assert non-UTF8 files cleanly fall back to latin-1."""
    latin1_file = tmp_path / "latin1.csv"
    latin1_file.write_bytes(b"InvoiceNo,Description\n536365,Caf\xe9 set\n")
    assert detect_encoding(latin1_file) == "latin-1"


def test_sample_dataset_fixture_exists() -> None:
    """Assert sample dataset fixture exists and has valid headers."""
    sample_file = Path("data/sample/sample_transactions.csv")
    assert sample_file.exists(), (
        "Sample dataset fixture data/sample/sample_transactions.csv missing"
    )

    df = pd.read_csv(sample_file, dtype=str, nrows=5)
    for expected_col in COLUMN_MAP.keys():
        assert expected_col in df.columns, f"Missing expected column {expected_col} in sample CSV"
