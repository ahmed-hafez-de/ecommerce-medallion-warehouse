# E-Commerce Sales Data Warehouse

[![CI](https://github.com/ahmed-hafez-de/ecommerce-medallion-warehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/ahmed-hafez-de/ecommerce-medallion-warehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17.12-336791?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Metabase](https://img.shields.io/badge/Metabase-v0.50.27-509EE3?logo=metabase&logoColor=white)](https://www.metabase.com/)

Operational sales data from a UK-based online retailer (541,909 rows, Dec 2010–Dec 2011) is inherently messy and unreliable for direct reporting due to ~25% missing customer IDs, 5,268 exact duplicate records, non-merchandise fees, and unseparated product returns/cancellations.

This project implements an automated, idempotent **Medallion Data Warehouse (Bronze → Silver → Gold)** orchestrated by Apache Airflow on PostgreSQL. It enforces blocking circuit-breaker data quality gates at every layer transition and models raw operational exports into a conformed Star Schema and a **Customer RFM (`NTILE(5)`) Analytics Mart** to power executive revenue and customer retention dashboards in Metabase.

---

## Architecture & Pipeline Lineage

![Ecommerce Data Pipeline Architecture](docs/diagrams/pipeline_architecture.jpeg)

---

## Data Model Architecture

![Star Schema Diagram](docs/diagrams/sales_star_schema.jpeg)

### 1. Bronze Layer (`bronze.raw_transactions`)

* **Purpose:** Fault-tolerant landing zone that captures source exports as-is without failing on malformed strings.
* **Design:** All 8 business columns are stored as `TEXT` alongside audit metadata: `_batch_id` (deterministic SHA-256 file content hash), `_source_file`, and `_loaded_at`.
* **Idempotency:** Within a single atomic database transaction, the loader deletes existing records matching `_batch_id` before inserting, guaranteeing zero duplicates on re-runs and zero partial loads on crash.

### 2. Silver Layer (`silver.transactions`)

* **Purpose:** Single cleaned, typed, and deduplicated table of truth (536,641 rows).
* **Transformations:**
  * **Deduplication:** Windowed `ROW_NUMBER()` partitioned across all 8 cleaned business columns, keeping the earliest `_bronze_loaded_at` and pruning 5,268 duplicate records.
  * **Strict Typing:** Explicit `TO_TIMESTAMP(TRIM(invoice_date), 'MM/DD/YYYY HH24:MI')` parsing and `NUMERIC(10,2)` currency casting (preventing binary float rounding errors).
  * **Transaction Classification:** Preserves full line-item history with signed `total_amount` (`ROUND(quantity * unit_price, 2)`) and classifies rows into `transaction_type` (`'sale'`, `'cancellation'`, `'return'`, `'adjustment'`).
  * **Merchandise Flagging:** Identifies non-product fees (`'POST'`, `'DOT'`, `'C2'`, `'M'`, `'BANK CHARGES'`, `'D'`, `'CRUK'`, `'AMAZONFEE'`, `'B'`, `'S'`) with `is_merchandise = FALSE`.

### 3. Gold Layer: Star Schema (`gold.*`)

* **`gold.fact_sales` (Grain: One row per cleaned invoice line item — 536,641 rows):** Contains surrogate foreign keys (`date_key`, `customer_key`, `product_key`), degenerate dimension `invoice_no`, operational flags (`transaction_type`, `is_merchandise`), and measures (`quantity`, `unit_price`, `total_amount`). Reconciles to Silver with zero data loss (£9,726,006.95 total net revenue).
* **`gold.dim_customer` (4,373 rows):** SCD Type 1 dimension resolving 8 multi-country customer edge cases. Maps `NULL` source customer IDs to a synthetic `-1` (`'GUEST / UNKNOWN'`) record, preserving 135,037 guest transactions (~25% of company volume) without breaking referential integrity.
* **`gold.dim_product` (4,070 rows):** SCD Type 1 dimension resolving 647 products with historical description variations, populated via idempotent `INSERT ... ON CONFLICT DO UPDATE` upserts.
* **`gold.dim_date` (1,461 rows):** Conformed calendar dimension (2009-01-01 to 2012-12-31) keyed by integer `YYYYMMDD` (`date_key`).

### 4. Gold Layer: Analytics Mart (`gold.mart_customer_rfm`)

* **Grain:** One row per registered customer (`customer_key > 0`) with positive net merchandise purchases (`monetary_value > 0`).
* **Methodology:** Computes **Recency** (`recency_days` relative to `MAX(invoice_timestamp) + 1 day`), **Frequency** (`frequency_orders` of distinct valid sale invoices), and **Monetary** (`monetary_value` net merchandise spend), then assigns 1–5 quintile scores using `NTILE(5)` to segment customers into 7 tiers (*Champions*, *Loyal Customers*, *Potential Loyalists*, *New Customers*, *At Risk*, *Lost*, *Standard*).

*(See [`docs/DECISIONS.md`](docs/DECISIONS.md) for all 18 documented architectural tradeoffs).*

---

## Data Quality & Circuit-Breaker Testing Framework

The pipeline implements a **Circuit-Breaker Design Pattern**: quality check tasks execute immediately after each transformation step. If any assertion returns `failed_rows > 0`, the Airflow task raises `AirflowFailException` and halts downstream execution before dirty data reaches Gold or BI dashboards.

| Layer Gate | Script (`src/quality/`) | Assertions & Scope (21 Total Automated Checks) |
| :--- | :--- | :--- |
| **1. Bronze Gate** | Inline DAG Callable | Asserts table is non-empty, all rows contain `_batch_id` and `_source_file`, and latest batch loaded within 24 hours. |
| **2. Silver Gate** | `verify_silver.sql` (8 Checks) | Asserts exact deduplication count reconciliation, 0 duplicate groups remaining, critical `NOT NULL`s, `total_amount = ROUND(quantity * unit_price, 2)` precision math, valid `transaction_type` domain, sign consistency per type, and string trimming hygiene. |
| **3. Gold Dimensions** | `verify_dimensions.sql` (10 Checks) | Asserts business key uniqueness (zero SCD1 fan-out), surrogate key integrity, synthetic `-1` guest record presence, and calendar range coverage. |
| **4. Gold Facts & Mart** | `verify_gold_facts.sql` (13 Checks) | Asserts 100% row count (536,641), net revenue (£9,726,006.95), and net quantity (5,167,812) reconciliation against Silver; zero orphan FKs; critical NOT NULLs; valid 1..5 RFM score bounds; and positive RFM customer monetary value. |

---

## Quickstart & Reproduction Runbook

### Prerequisites

* **Docker Engine** (v24+) & **Docker Compose** (v2+)
* **Git**, **GNU Make**, and **Python 3.11+**

### 1. Clone & Configure Environment

```bash
git clone https://github.com/Ahmed-A-A/ecommerce-sales-warehouse.git
cd ecommerce-sales-warehouse

# Copy environment template
cp .env.example .env

# Generate an Airflow Fernet key and assign it in .env
python3 -c "import secrets, base64; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
```

### 2. Dataset Setup

A 1,000-row sample (`data/sample/sample_transactions.csv`) is tracked in Git for instant local testing. To run the full ~542K-row dataset:

1. Download `online_retail.csv` from the [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/352/online+retail) or [Kaggle](https://www.kaggle.com/datasets/carrie1/ecommerce-data).
2. Place the file in the `data/` directory:

   ```bash
   cp ~/Downloads/online_retail.csv data/online_retail.csv
   ```

### 3. Boot the Stack & Trigger Pipeline

```bash
# Build images and start Postgres, Airflow, and Metabase
make up

# Trigger the end-to-end Medallion pipeline DAG
make trigger

# (Optional) Run pytest test suite locally or in CI
make test
```

1. Open the Airflow UI at **<http://localhost:8080>** to monitor DAG progress.
2. Once all tasks turn dark green (success), open Metabase at **<http://localhost:3000>** to view dashboards.

### Makefile Reference

| Command | Action |
| :--- | :--- |
| `make up` | Build and start all containers in the background (`docker compose up -d --build`) |
| `make down` | Stop and remove running containers (preserves database volumes) |
| `make reset` | Stop containers and wipe all database volumes (`docker compose down -v`) |
| `make ps` | Check the status and health of all running containers |
| `make logs` | Stream live logs from containers (e.g., `make logs SERVICE=postgres`) |
| `make trigger` | Trigger the end-to-end Airflow Medallion pipeline DAG |
| `make test` | Run the automated pytest suite |
| `make psql` | Open an interactive PostgreSQL shell inside `ecommerce_sales` |

### Services & Port Mappings

| Service | Host URL / Connection | Username | Password | Database / Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Airflow Webserver** | `http://localhost:8080` | `airflow` (or `.env`) | `airflow` (or `.env`) | Orchestrator UI |
| **PostgreSQL (Host)** | `localhost:5433` | `warehouse_user` | `WAREHOUSE_PASSWORD` | DB: `ecommerce_sales` |
| **PostgreSQL (Internal)** | `postgres:5432` | `warehouse_user` | `WAREHOUSE_PASSWORD` | Docker network hostname |
| **Metabase BI** | `http://localhost:3000` | *(Set on first login)* | *(Set on first login)* | Connects to `ecommerce_sales.gold` |

---

## Key Insights & Executive Dashboards

### 1. Executive Sales Performance (`src/analytics/01–04`)

![Executive Sales Performance](dashboards/executive_sales_performance.png)

* **Merchandise Revenue Isolation (`01_executive_kpis.sql`):** Filtering `WHERE is_merchandise = TRUE` isolates true physical product sales from postage/service fees. Total net merchandise revenue is £9.77M across 20,541 distinct orders with an Average Order Value (AOV) of £475.73.
* **Revenue Seasonality (`02_monthly_revenue_trend.sql`):** Monthly net revenue peaks in Q4 2011 (September–November 2011), reaching nearly £1.5M in November due to wholesale holiday restocking.
* **Geographic Breakdown (`03_revenue_by_country.sql`):** The United Kingdom represents 82.3% of registered customer revenue (69.6% when including guest checkouts), followed by major European wholesale markets (Netherlands, EIRE, Germany, and France).
* **Guest Checkout Preservation:** Retaining `customer_key = -1` accounts for £1.45M in unassigned volume while `COUNT(DISTINCT CASE WHEN customer_key > 0 THEN customer_key END)` accurately measures 4,363 active registered merchandise buyers.

### 2. Customer RFM Segmentation (`src/analytics/05–06`)

![Customer RFM Segmentation](dashboards/customer_rfm_segmentation.png)

* **Pareto Revenue Concentration (`05_rfm_segment_summary.sql`):** Champions represent 21.6% of active customers but drive 66.7% of tracked merchandise revenue (£5.51M / £8.27M). Combined with Loyal Customers, one-third of the customer base accounts for over 77% of registered sales.
* **Win-Back Outreach List (`06_rfm_customer_action_list.sql`):** The RFM mart isolates 660 At Risk customers (£794K historical spend, avg 151 days recency), providing marketing teams with a high-ROI win-back target list.

---

## Repository Structure

```text
ecommerce-sales-warehouse/
├── .github/
│   └── workflows/ci.yml                       # Automated GitHub Actions CI workflow
├── dags/
│   └── ecommerce_medallion_dag.py             # 9-task Medallion DAG with circuit breakers
├── dashboards/                                # Metabase dashboard exports & screenshots
│   ├── customer_rfm_segmentation.png
│   └── executive_sales_performance.png
├── data/
│   ├── online_retail.csv                      # Full 541K-row raw dataset (git-ignored)
│   └── sample/sample_transactions.csv         # 1,000-row tracked CI test fixture
├── docs/
│   ├── DECISIONS.md                           # 18 documented architectural tradeoffs
│   └── diagrams/                              # Architecture and star schema ERDs
├── scripts/
│   └── init-warehouse-db.sh                   # Multi-database PostgreSQL initialization script
├── src/
│   ├── analytics/                             # Version-controlled BI queries for Metabase (01-06)
│   ├── ingestion/load_bronze.py               # Idempotent SHA-256 batch loader
│   ├── quality/                               # Circuit-breaker SQL assertion suites
│   └── transformation/                        # Hand-crafted Medallion SQL DDL/DML (01-06)
├── tests/                                     # Automated pytest unit & DAG integrity tests
├── .editorconfig                              # Standardized editor formatting rules
├── .env.example                               # Environment template
├── docker-compose.yml                         # Multi-container service definitions
├── LICENSE                                    # MIT License
├── Makefile                                   # Developer workflow CLI targets
├── pyproject.toml                             # Project packaging and tool configuration
├── README.md                                  # Production documentation & runbook
└── requirements.txt                           # Python dependencies
```

---

## Data Attribution & Acknowledgements

The source dataset is provided by the UCI Machine Learning Repository:

* **Dataset:** Online Retail Dataset (Transactions occurring between 01/12/2010 and 09/12/2011 for a UK-based online retail company).
* **Citation:** Chen, D. (2012). Online Retail. UCI Machine Learning Repository. <https://doi.org/10.24432/C5BW33>.
