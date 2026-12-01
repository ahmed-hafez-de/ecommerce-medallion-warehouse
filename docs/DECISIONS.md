# Architectural & Engineering Decisions

## 1. Single PostgreSQL Container with Isolated Databases and Users

Locally, we run a single PostgreSQL container on port `5432` to save RAM, but logically separate it into two databases (`airflow` for orchestrator metadata and `ecommerce_sales` for our ETL warehouse) with dedicated users. This enforces the principle of least privilege so a broken ETL query can never accidentally corrupt or delete Airflow system logs. In production, these would be deployed as two completely separate cloud database instances (e.g., AWS RDS) for hardware-level isolation.

## 2. Airflow 2.10.5 with LocalExecutor

We chose Airflow 2.10.5 over 3.x because 2.x is the battle-tested industry standard with full ecosystem compatibility. We paired it with `LocalExecutor` to run tasks as parallel processes on a single machine, which easily processes 540K rows without the extra memory overhead and complexity of managing Redis and Celery workers.

## 3. Bind-Mounting Code vs. Baking into the Docker Image

For local development, we bind-mount `./src` and `./airflow/dags` so code edits in VS Code sync instantly into the running container without rebuilding the Docker image. In production, we would bake the code directly into the Docker image via `COPY` during CI/CD to guarantee immutable, version-locked deployments.
