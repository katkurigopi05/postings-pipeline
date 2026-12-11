# Load local .env automatically for host CLI targets when present.
-include .env
export

PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
DBT    ?= $(if $(wildcard .venv/bin/dbt),.venv/bin/dbt,dbt)

PRODUCE_COUNT ?= 100
PRODUCE_RATE  ?= 5
PRODUCE_SEED  ?= 42

.PHONY: help up down produce load dbt-build test export clean

help:
	@echo "Targets:"
	@echo "  make up         Build and start Kafka, Postgres (x2), and Airflow"
	@echo "  make down       Stop containers (keeps database volumes)"
	@echo "  make produce    Publish synthetic postings to Kafka (PRODUCE_COUNT=100 PRODUCE_RATE=5 PRODUCE_SEED=42)"
	@echo "  make load       Run consumer/load.py once against Kafka -> Postgres"
	@echo "  make dbt-build  Run dbt build (models + tests) against warehouse Postgres"
	@echo "  make test       Run pytest unit tests"
	@echo "  make export     Export analytics_marts.skill_demand_daily to Parquet"
	@echo "  make clean      Stop containers, delete volumes, and remove build/export artifacts"

up:
	@test -f .env || (echo "Missing .env — run: cp .env.example .env" && exit 1)
	@test -f dbt/profiles.yml || (echo "Missing dbt/profiles.yml — run: cp dbt/profiles.yml.example dbt/profiles.yml" && exit 1)
	docker compose up -d --build

down:
	docker compose down

produce:
	$(PYTHON) producer/produce.py --count $(PRODUCE_COUNT) --rate $(PRODUCE_RATE) --seed $(PRODUCE_SEED)

load:
	$(PYTHON) consumer/load.py

dbt-build:
	@test -f dbt/profiles.yml || (echo "Missing dbt/profiles.yml — run: cp dbt/profiles.yml.example dbt/profiles.yml" && exit 1)
	$(DBT) build --project-dir dbt --profiles-dir dbt

test:
	$(PYTHON) -m pytest -v

export:
	$(PYTHON) databricks/export_mart.py

clean:
	docker compose down -v --remove-orphans
	rm -rf dbt/target dbt/logs exports .pytest_cache
