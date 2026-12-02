.PHONY: up down reset ps logs run-bronze psql

up:
	docker compose up -d --build
down:
	docker compose down
reset:
	docker compose down -v
ps:
	docker compose ps
logs:
	docker compose logs -f airflow-scheduler

# --- Database & Warehouse ---
run-bronze: ## Create the bronze schema and raw tables in Postgres
	docker compose exec -T postgres psql -U warehouse_user -d ecommerce_sales < src/transformation/01_bronze_schema.sql
psql: ## Open an interactive Postgres SQL shell
	docker compose exec postgres psql -U warehouse_user -d ecommerce_sales
