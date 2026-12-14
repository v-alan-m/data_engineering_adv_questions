.PHONY: up down drill grade test lint

up:
	docker compose up -d

down:
	docker compose down -v

drill:
	python tools/constraint_roulette.py --tier senior --timer

grade:
	python tools/constraint_roulette.py --grade adrs/*.md

test:
	pytest -v tests/

lint:
	ruff check tools/ blueprints/ tests/
