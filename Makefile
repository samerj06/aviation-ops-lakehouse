ifneq (,$(wildcard ./.env))
    include .env
    export
endif

.PHONY: up down run dbt-build dbt-test dbt-freshness test lint dashboard

up:
	docker compose up -d --wait

down:
	docker compose down

run:
	python -m aviation_ops.orchestration.flows

dbt-build:
	cd dbt_aviation && dbt build --profiles-dir .

dbt-test:
	cd dbt_aviation && dbt test --profiles-dir .

dbt-freshness:
	cd dbt_aviation && dbt source freshness --profiles-dir .

test:
	pytest -v

lint:
	ruff check .

dashboard:
	streamlit run dashboard/app.py