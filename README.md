# E-Commerce Sales Data Warehouse

Operational sales data from a UK-based online retailer (~542K rows, Dec 2010–Dec 2011) is unreliable for direct reporting due to ~25% missing customer IDs, ~4,800 duplicate records, non-merchandise fees, and unseparated product returns/cancellations.

This project builds an automated, idempotent **Medallion Data Warehouse (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** orchestrated by Apache Airflow on PostgreSQL. It enforces circuit-breaker data quality gates and models raw operational exports into a conformed Star Schema and a **Customer RFM (`NTILE(5)`) Analytics Mart** to power executive revenue and customer retention dashboards in Metabase.

---

## Architecture & Pipeline Lineage

![Ecommerce Data Pipeline Architecture](docs/diagrams/pipeline_architecture.jpeg)

---

## Data Model Architecture

![Star Schema Diagram](docs/diagrams/sales_star_schema.jpeg)

### 1. Bronze Layer (`bronze.raw_transactions`)

* **Purpose:** Fault-tolerant, schema-on-read landing zone that captures source exports as-is without failing on malformed strings.
* **Design:** All 8 business columns are stored as `TEXT` alongside ingestion audit metadata: `_batch_id` (deterministic SHA-256 file content hash), `_source_file`, and `_loaded_at`.
* **Idempotency:** Within a single atomic database transaction, the loader deletes existing records matching `_batch_id` before inserting, guaranteeing zero duplicates on re-runs and zero partial loads on crash.

### 2. Silver Layer (`silver.transactions`)

* **Purpose:** Single cleaned, typed, and deduplicated table of truth.
* **Transformations:**
  * **Deduplication:** `ROW_NUMBER()` partitioned across all 8 cleaned business columns, keeping the earliest `_bronze_loaded_at`.
  * **Strict Typing:** Explicit `TO_TIMESTAMP(invoice_date, 'MM/DD/YYYY HH24:MI')` date parsing and `NUMERIC(10,2)` currency casting (preventing binary float rounding errors).
  * **Transaction Classification:** Preserves all line-item history with a signed `total_amount` (`quantity * unit_price`) and classifies rows into `transaction_type` (`'sale'`, `'cancellation'`, `'return'`, `'adjustment'`).
  * **Merchandise Flagging:** Identifies non-product fees (`'POST'`, `'DOT'`, `'M'`, `'BANK CHARGES'`, `'AMAZONFEE'`) with `is_merchandise = FALSE`.

### 3. Gold Layer: Star Schema (`gold.*`)

* **`gold.fact_sales` (Grain: One row per cleaned invoice line item):** Contains surrogate foreign keys (`date_key`, `customer_key`, `product_key`), degenerate dimension `invoice_no`, operational flags (`transaction_type`, `is_merchandise`), and signed/gross measures (`quantity`, `unit_price`, `total_amount`).
* **`gold.dim_customer`:** SCD Type 1 dimension (`ROW_NUMBER() ... ORDER BY invoice_date DESC`) resolving multi-country customers. Maps `NULL` source customer IDs to a synthetic `-1` (`'GUEST_OR_UNKNOWN'`) record to preserve 100% of company revenue without breaking foreign-key integrity.
* **`gold.dim_product`:** SCD Type 1 dimension resolving 647 products with historical description variations, populated via idempotent `INSERT ... ON CONFLICT DO UPDATE` upserts.
* **`gold.dim_date`:** Conformed calendar dimension keyed by integer `YYYYMMDD` (`date_key`).

### 4. Gold Layer: Analytics Mart (`gold.mart_customer_rfm`)

* **Grain:** One row per known active customer (`customer_key > 0`) with positive net merchandise purchases.
* **Methodology:** Computes **Recency** (`recency_days` since last purchase), **Frequency** (`frequency_orders` of distinct valid sales invoices), and **Monetary** (`monetary_value` net merchandise spend), then assigns 1–5 quintile scores using PostgreSQL `NTILE(5)` to classify customers into actionable segments (*Champions*, *Loyal Customers*, *Potential Loyalists*, *At Risk*, *Lost*).

*(See [`docs/DECISIONS.md`](docs/DECISIONS.md) for all 18 documented architectural tradeoffs).*

---

## Data Quality & Testing Framework

The pipeline implements a **Circuit-Breaker Design Pattern**: quality check tasks run immediately after each transformation layer. If any check returns failing assertions, the Airflow task fails immediately and halts downstream execution before corrupted data can reach Gold or BI dashboards.

| Layer | Script (`src/quality/`) | Assertion & Verification Scope |
| :--- | :--- | :--- |
| **1. Silver Hygiene** | `verify_silver.sql` & `silver_hygiene_checks.sql` | Enforces `NOT NULL` on core keys, trimmed strings, valid `transaction_type` domain, and zero remaining exact duplicates. |
| **2. Reconciliation** | `reconcile_silver.sql` & `verify_business_rules.sql` | Reconciles row counts (`Bronze Raw = Silver Accepted + Deduplicated + Rejected`) and validates signed monetary math (`total_amount = quantity * unit_price`). |
| **3. Gold Dimensions** | `verify_dimensions.sql` | Verifies business key uniqueness (zero SCD1 fan-out), presence of the `-1` unknown customer member, and `dim_date` coverage. |
| **4. Gold Facts & Mart** | `verify_gold_facts.sql` | Checks 100% referential integrity between `fact_sales` and all dimensions, exact revenue parity between Silver and Gold, and valid `1..5` RFM score bounds. |

---

## Quickstart & Reproduction Runbook

### Prerequisites

* **Docker** & **Docker Compose** (v2+)
* **Git** & **GNU Make**

### 1. Clone & Configure Environment

```bash
git clone <your-repo-url>
cd ecommerce-sales-warehouse

# Copy environment template
cp -n .env.example .env

# Generate an Airflow Fernet key and paste it into AIRFLOW_FERNET_KEY in .env
python3 -c "import secrets, base64; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
```

### 2. Dataset Setup

A 1,000-row sample (`data/sample/sample_transactions.csv`) is tracked in Git for instant testing. To run on the full ~540K-row dataset:

1. Download the dataset from [Kaggle](https://www.kaggle.com/datasets/carrie1/ecommerce-data) or [UCI](https://archive.ics.uci.edu/dataset/352/online+retail).
2. Save the CSV to `data/online_retail.csv`:

   ```bash
   mkdir -p data
   mv ~/Downloads/data.csv data/online_retail.csv
   ```

### 3. Boot the Stack & Run the Pipeline

```bash
# Build images and start Postgres, Airflow, and Metabase in the background
make up
```

1. Open the Airflow UI at **<http://localhost:8080>**.
2. Unpause and trigger the **`ecommerce_medallion_pipeline`** DAG.
3. Once all tasks turn dark green, open Metabase at **<http://localhost:3000>** to explore the dashboards.

### Makefile Commands Reference

| Command | Action |
| :--- | :--- |
| `make up` | Build and start all containers in the background (`docker compose up -d --build`) |
| `make down` | Stop and remove running containers (preserves database volumes) |
| `make reset` | Stop containers and wipe all database volumes (`docker compose down -v`) |
| `make ps` | Check the status of running containers |
| `make logs` | Stream live logs from the Airflow scheduler |
| `make run-bronze` | Initialize the Bronze schema and raw tables in PostgreSQL |
| `make psql` | Open an interactive PostgreSQL shell inside `ecommerce_sales` |

### Local Services & Default Credentials

| Service | URL / Host | Username | Password | Database / Notes |
| :--- | :--- | :--- | :--- | :--- |
| **Airflow Webserver** | `http://localhost:8080` | *(from `.env` `AIRFLOW_ADMIN_USERNAME`)* | *(from `.env` `AIRFLOW_ADMIN_PASSWORD`)* | Orchestration UI |
| **PostgreSQL Warehouse** | `localhost:5432` | `warehouse_user` | *(from `.env` `WAREHOUSE_DB_PASSWORD`)* | DB: `ecommerce_sales` |
| **Metabase BI** | `http://localhost:3000` | *(Set on first login)* | *(Set on first login)* | Connects to `ecommerce_sales` |

---

## Key Insights & Executive Dashboards

### 1. Executive Sales Performance (`src/analytics/01–04`)

![Executive Sales Performance](dashboards/executive_sales_performance.png)

* **True Merchandise KPIs (`01_executive_kpis.sql`):** Filtering `WHERE is_merchandise = TRUE` isolates true physical product sales from postage and service fees (`POST`, `AMAZONFEE`, `BANK CHARGES`), while calculating `total_net_revenue` across signed `total_amount` nets returns and cancellations against gross sales automatically.
* **Revenue Seasonality (`02_monthly_revenue_trend.sql`):** Monthly net revenue and order volume peak sharply in **Q4 (September–November 2011)**, driven by wholesale holiday restocking.
* **Geographic Concentration (`03_revenue_by_country.sql`):** The **United Kingdom** drives over **82%** of net merchandise revenue, followed by major European wholesale markets (Netherlands, EIRE, Germany, and France).
* **Guest Checkout Preservation:** Mapping missing `customer_id` rows to `customer_key = -1` retains ~25% of transaction volume in `total_net_revenue` while `COUNT(DISTINCT CASE WHEN customer_key > 0 THEN customer_key END)` accurately counts registered customers without distortion.

### 2. Customer RFM Segmentation (`src/analytics/05–06`)

![Customer RFM Segmentation](dashboards/customer_rfm_segmentation.png)

* **Pareto Revenue Concentration (`05_rfm_segment_summary.sql`):** Comparing `pct_of_customers` against `pct_of_revenue` reveals a strong Pareto distribution—*Champions* and *Loyal Customers* represent a small fraction of the registered user base but generate the overwhelming majority of net merchandise spend with the highest `avg_frequency_orders`.
* **Actionable Churn Recovery (`06_rfm_customer_action_list.sql`):** The RFM mart isolates previously high-value buyers in the *At Risk* and *Hibernating* segments (high historical `monetary_value`, high `recency_days`), providing marketing teams with an immediate, ranked outreach list for win-back campaigns.

---

## Repository Structure

```text
ecommerce-sales-warehouse/
├── airflow/
│   ├── dags/ecommerce_medallion_dag.py        # End-to-end Medallion DAG with quality gates
│   └── Dockerfile                             # Custom Airflow image definition
├── dashboards/                                # Metabase dashboard screenshots
│   ├── customer_rfm_segmentation.png
│   └── executive_sales_performance.png
├── data/
│   ├── online_retail.csv                      # Full 540K-row dataset (git-ignored)
│   └── sample/sample_transactions.csv         # 1,000-row reproducible CI sample
├── docs/
│   ├── DECISIONS.md                           # 18 architectural & modeling decisions
│   └── diagrams/
│       ├── pipeline_architecture.jpeg         # End-to-end data pipeline architecture
│       └── sales_star_schema.jpeg             # Star schema entity-relationship diagram
├── scripts/
│   └── init-warehouse-db.sh                   # Automates isolated DB & user creation on boot
├── src/
│   ├── ingestion/load_bronze.py               # Idempotent SHA-256 batch loader
│   ├── transformation/                        # Hand-written SQL DDL/DML per layer (01-06)
│   ├── quality/                               # 4-layer SQL assertion & reconciliation suites
│   └── analytics/                             # Analytical SQL queries backing Metabase (01-06)
├── docker-compose.yml                         # Multi-container orchestration
├── Makefile                                   # Developer workflow shortcuts (up, down, psql)
└── README.md
```
