.PHONY: up down reset ps logs run-bronze psql

# --- Docker Environment ---
up: ## Build and start all containers in the background
	docker compose up -d --build

down: ## Stop and remove running containers
	docker compose down

reset: ## Stop containers and delete all database volumes (wipes data)
	docker compose down -v

ps: ## Check the status of running containers
	docker compose ps

logs: ## Stream live logs from the Airflow scheduler
	docker compose logs -f airflow-scheduler

# --- Database & Warehouse ---
run-bronze: ## Create the bronze schema and raw tables in Postgres
	docker compose exec -T postgres psql -U warehouse_user -d ecommerce_sales < src/transformation/01_bronze_schema.sql
psql: ## Open an interactive Postgres SQL shell
	docker compose exec postgres psql -U warehouse_user -d ecommerce_sales
