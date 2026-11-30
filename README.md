# E-Commerce Sales Data Warehouse

Operational sales data is currently unreliable for reporting due to ~25% missing customer IDs, duplicate records, and unseparated product returns. This project builds an automated Medallion data warehouse that cleans, quarantines, and models this messy data into a trusted star schema for accurate revenue and customer analytics.

## Quickstart

1. Copy the environment template and fill in the values:

   ```bash
   cp -n .env.example .env
   ```

   Generate a Fernet key with:

   ```bash
   python3 -c "import secrets, base64; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
   ```

2. Build the Airflow image:

   ```bash
   docker compose build
   ```

3. Start Postgres + Airflow:

   ```bash
   docker compose up -d
   ```

4. Open Airflow at <http://localhost:8080> using `AIRFLOW_ADMIN_USERNAME` /
   `AIRFLOW_ADMIN_PASSWORD` from `.env`.

5. Useful commands:

   ```bash
   docker compose logs -f airflow-scheduler
   docker compose down          # stop, keep data
   docker compose down -v       # stop and reset Postgres/warehouse data
   ```
