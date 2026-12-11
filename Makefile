.PHONY: up down logs migrate test lint

up:
	docker compose up --build

down:
	docker compose down -v

logs:
	docker compose logs -f api

migrate:
	alembic upgrade head

test:
	pytest -v

lint:
	ruff check app tests
