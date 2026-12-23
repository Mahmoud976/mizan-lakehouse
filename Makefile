PY ?= python3
export PYTHONPATH := src
COMPOSE ?= docker compose -f infra/docker-compose.yml --env-file infra/.env

.PHONY: help install seed run test demo spark lint up down logs psql clean pages

help:
	@echo "make install   install the Python dependencies (pip)"
	@echo "make seed      generate the synthetic sources (data/, landing/, data/api)"
	@echo "make run       full pipeline on DuckDB: ingest -> silver -> gold -> quality -> demo"
	@echo "make spark     same pipeline on Spark (local[*])"
	@echo "make demo      rebuild docs/demo/index.html from the existing marts"
	@echo "make test      pytest suite"
	@echo "make up        start the Docker stack (Airflow, Postgres, MinIO, Spark, mock API)"
	@echo "make down      stop the stack"
	@echo "make clean     delete the lake, reports and generated data"

install:
	$(PY) -m pip install -r requirements-dev.txt
	$(PY) -m pip install -e .

seed:
	$(PY) -m mizan seed

run:
	$(PY) -m mizan run

spark:
	MIZAN_ENGINE=spark $(PY) -m mizan run --engine spark

demo:
	$(PY) -m mizan demo

test:
	$(PY) -m pytest

up:
	cp -n infra/.env.example infra/.env || true
	$(COMPOSE) up -d --build
	@echo "Airflow: http://localhost:8080 (admin/admin) · MinIO: http://localhost:9001 · API: http://localhost:8000/v1/fx"

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f airflow

psql:
	$(COMPOSE) exec postgres-source psql -U mizan -d source -c "select count(*) from source.orders;"

clean:
	rm -rf lake reports data landing/*.csv docs/demo/data.json
