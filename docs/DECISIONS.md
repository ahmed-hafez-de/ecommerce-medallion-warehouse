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
