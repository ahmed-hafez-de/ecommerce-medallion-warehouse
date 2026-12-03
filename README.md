# E-Commerce Sales Data Warehouse

Operational sales data is currently unreliable for reporting due to ~25% missing customer IDs, duplicate records, and unseparated product returns. This project builds an automated Medallion data warehouse that cleans, quarantines, and models this messy data into a trusted star schema for accurate revenue and customer analytics.

## Dataset Setup

A 1,000-row sample (`data/sample/sample_transactions.csv`) is already included in this repo for quick testing. To run the pipeline on the full ~540K-row dataset:

1. Download the dataset from [Kaggle (E-Commerce Data)](https://www.kaggle.com/datasets/carrie1/ecommerce-data) or the [UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/352/online+retail).
2. Extract and save the CSV file as `data/online_retail.csv`:

   ```bash
   mkdir -p data
   mv ~/Downloads/data.csv data/online_retail.csv
   ```

      *(Note: `data/online_retail.csv` is ignored by Git so the 45 MB file won't bloat the repository).*

## Quickstart

1. Copy the environment template and fill in the values:

   ```bash
   cp -n .env.example .env
   ```

   Generate a Fernet key with:

   ```bash
   python3 -c "import secrets, base64; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
   ```

2. Build and start Postgres + Airflow:

   ```bash
   make up
   ```

3. Initialize the Bronze schema and raw tables:

   ```bash
   Initialize the Bronze schema and raw tables
   ```

4. Open Airflow at <http://localhost:8080> using `AIRFLOW_ADMIN_USERNAME` /
   `AIRFLOW_ADMIN_PASSWORD` from `.env`.
