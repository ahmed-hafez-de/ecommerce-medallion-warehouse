ifneq (,$(wildcard ./.env))
    include .env
    export
endif

WAREHOUSE_USER ?= warehouse_user
WAREHOUSE_DB   ?= ecommerce_sales
SERVICE        ?= airflow-scheduler

.DEFAULT_GOAL := help

.PHONY: help up down reset ps logs trigger psql test

help: ## Show available Makefile targets and descriptions
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

# --- Docker Environment ---
up: ## Build and start all containers in the background
	docker compose up -d --build

down: ## Stop and remove running containers
	docker compose down

reset: ## Stop containers and delete all database volumes (wipes data)
	docker compose down -v

ps: ## Check the status of running containers
	docker compose ps

logs: ## Stream container logs (e.g., make logs SERVICE=postgres)
	docker compose logs -f $(SERVICE)

# --- Pipeline & Warehouse ---
trigger: ## Trigger the end-to-end Airflow Medallion pipeline DAG
	docker compose exec -T airflow-scheduler airflow dags trigger ecommerce_medallion_pipeline

psql: ## Open an interactive Postgres SQL shell
	docker compose exec postgres psql -U $(WAREHOUSE_USER) -d $(WAREHOUSE_DB)

test: ## Run unit tests with pytest inside the scheduler container or locally
	docker compose exec -T -w /opt/airflow airflow-scheduler pytest tests/ -v || pytest tests/ -v
