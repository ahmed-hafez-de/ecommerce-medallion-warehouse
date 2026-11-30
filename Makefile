.PHONY: up down reset ps logs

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
