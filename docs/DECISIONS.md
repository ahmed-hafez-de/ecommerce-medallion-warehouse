# Architectural & Engineering Decisions

## 1. Single PostgreSQL Container with Isolated Databases and Users

Locally, we run a single PostgreSQL container on port `5432` to save RAM, but logically separate it into two databases (`airflow` for orchestrator metadata and `ecommerce_sales` for our ETL warehouse) with dedicated users. This enforces the principle of least privilege so a broken ETL query can never accidentally corrupt or delete Airflow system logs. In production, these would be deployed as two completely separate cloud database instances (e.g., AWS RDS) for hardware-level isolation.

## 2. Airflow 2.10.5 with LocalExecutor

We chose Airflow 2.10.5 over 3.x because 2.x is the battle-tested industry standard with full ecosystem compatibility. We paired it with `LocalExecutor` to run tasks as parallel processes on a single machine, which easily processes 540K rows without the extra memory overhead and complexity of managing Redis and Celery workers.

## 3. Bind-Mounting Code vs. Baking into the Docker Image

For local development, we bind-mount `./src` and `./airflow/dags` so code edits in VS Code sync instantly into the running container without rebuilding the Docker image. In production, we would bake the code directly into the Docker image via `COPY` during CI/CD to guarantee immutable, version-locked deployments.

## 4. All `TEXT` Columns in Bronze (`bronze.raw_transactions`)

We define all source columns in `bronze.raw_transactions` as `TEXT` so the Bronze layer acts as a fault-tolerant landing zone that captures raw data as-is without failing on unexpected formats. Enforcing strict data types during ingestion would crash the pipeline on malformed source values (like alphanumeric cancelled invoices `'C536379'`), whereas landing everything as `TEXT` lets us safely cast types and route defective rows to quarantine in the Silver layer with zero silent data loss.

## 5. Tracking a 1,000-Row Sample Dataset in Git

We exclude the full 45 MB dataset from version control via `.gitignore` to keep the Git repository lightweight, and instead track a representative 1,000-row sample (`data/sample/sample_transactions.csv`). This enables any developer or automated CI pipeline to clone the repo and run fast, reproducible end-to-end tests in seconds without downloading external files.

## 6. Deterministic SHA-256 `_batch_id` & Atomic Transactions

We compute a SHA-256 hash of the file bytes as the `_batch_id` so the exact same file always generates the exact same batch identifier. Inside a single database transaction, the loader runs `DELETE FROM bronze.raw_transactions WHERE _batch_id = :batch_id` followed by the batch insert. This guarantees both idempotency (re-running a file replaces old rows instead of duplicating them) and all-or-nothing crash safety (if a load fails at row 300K, PostgreSQL automatically rolls back the entire transaction so no partial data is left behind).

## 7. Encoding Fallback (`utf-8` $\rightarrow$ `latin-1`)

The ingestion script attempts to read CSV files using standard `utf-8` first and automatically falls back to `latin-1` inside a `try/except UnicodeDecodeError` block. Legacy Windows exports and UK retail datasets frequently contain special characters (such as `£` pound symbols or accented letters) encoded in `latin-1`, so this fallback prevents ingestion crashes while still prioritizing modern `utf-8`.

## 8. Pandas `to_sql` Benchmark: Default (`insertmanyvalues`) vs. `method="multi"`

Benchmarking 541,909 rows (10 columns) showed that passing `method="multi"` with 5,000-row chunks slowed ingestion from ~23–24s down to ~97s. `method="multi"` forces Python to build and PostgreSQL to parse a massive single SQL query with 50,000 placeholders, whereas omitting it lets SQLAlchemy 2.x use its native `insertmanyvalues` optimization to batch inserts into fast, medium-sized chunks automatically. (Using native PostgreSQL `COPY` for sub-5-second loads is tracked as future work).

## 9. Deduplication on Cleaned Columns via `ROW_NUMBER()`

We deduplicate in Silver using `ROW_NUMBER() OVER (PARTITION BY <8 cleaned business columns> ORDER BY _bronze_loaded_at ASC) = 1` to keep the earliest arrived record. Partitioning on trimmed and cast columns rather than raw text catches hidden duplicates (such as `'MUG '` vs `'MUG'`), a nuance we account for when reconciling raw Bronze vs. cleaned Silver row counts.

## 10. Storing Currency as `NUMERIC(10,2)`, Never `FLOAT`

We cast `unit_price` to exact decimal `NUMERIC(10,2)` instead of floating-point types (`FLOAT` / `REAL`). Binary floating-point numbers cannot represent base-10 decimals like `0.10` exactly, causing penny-rounding errors that compound when summing revenue across 540K+ rows.

## 11. Explicit Timestamp Mask (`TO_TIMESTAMP`) Over Blind Casting

We parse dates using `TO_TIMESTAMP(invoice_date, 'MM/DD/YYYY HH24:MI')` rather than a blind `::TIMESTAMP` cast. Blind casting relies on the database server's locale (`DateStyle`), which can silently swap months and days on ambiguous dates (like `01/12/2010`) or crash when encountering day `13+`.

## 12. Fail-Hard Casting (Current) vs. Quarantine Routing (Planned)

Currently, Silver transformations use strict SQL type casting where a single unparseable value rolls back the entire batch transaction. I document this fail-hard behavior as an intentional intermediate step before introducing the Quarantine pattern, which will route defective rows to a quarantine table so valid data continues to flow.

## 13. Unified Silver Table with `transaction_type` & Signed `total_amount`

Instead of splitting or deleting negative rows in Silver, we retain all valid records in a single table with a signed `total_amount` (`quantity * unit_price`) and a `transaction_type` classifier (`'sale'`, `'cancellation'`, `'return'`, `'adjustment'`). This preserves full line-item history and makes gross vs. net revenue a simple query-time choice rather than a destructive ETL transformation.

## 14. Missing `customer_id` Strategy (Preserve `NULL` in Silver, Map in Gold)

We keep `customer_id = NULL` (~25% of rows) in Silver so the cleaned layer remains truthful to the source without fabricating data. In Gold, we map `NULL` customers to a synthetic `-1` (`'GUEST_OR_UNKNOWN'`) dimension key so `fact_sales` maintains strict foreign-key integrity and captures 100% of company revenue, while `mart_customer_rfm` can easily filter out `-1` for customer segmentation.

## 15. Non-Merchandise Flagging via Explicit Blacklist Over Regex

We flag non-product rows (`is_merchandise = FALSE`) using an explicit `stock_code` blacklist (`'POST'`, `'DOT'`, `'M'`, `'BANK CHARGES'`, `'AMAZONFEE'`, etc.) rather than a structural regex pattern. A regex rule (such as flagging all-letter codes) would falsely reject legitimate physical merchandise that uses alphabetic codes, like `'DCGSSGIRL'` (Girls Party Bag) or `'PADS'`.

## 16. Integer Surrogate Keys & `YYYYMMDD` Smart Date Keys

We generate integer surrogate keys (`customer_key`, `product_key`) using `SERIAL` and an integer `YYYYMMDD` smart key (`date_key`) for `dim_date`. Surrogate keys insulate the warehouse from upstream natural key mutations, enable synthetic dimension records (like `-1` for unknown guest checkouts), and guarantee fast, low-memory integer-to-integer joins between dimensions and facts.

## 17. SCD Type 1 Resolution for Inconsistent Dimensions

Source profiling revealed 8 customers associated with multiple countries and 647 products with inconsistent descriptions over time. We enforce a strict 1-row-per-business-key grain using `ROW_NUMBER() OVER (PARTITION BY business_key ORDER BY invoice_date DESC) = 1` (SCD Type 1: latest value wins), completely preventing join fan-out and double-counted revenue in fact table queries.

## 18. Dimension Upserts (`ON CONFLICT DO UPDATE`) Over Truncation

Instead of dropping or truncating dimension tables on every run, we populate dimensions using `INSERT ... ON CONFLICT (business_key) DO UPDATE`. This keeps generated surrogate keys stable across pipeline runs, avoids breaking active foreign-key constraints in `fact_sales`, and ensures idempotent re-executions.
