.PHONY: up down run dbt-build test lint dashboard

up:
	docker compose up -d

down:
	docker compose down

run:
	python -m aviation_ops.orchestration.flows

dbt-build:
	cd dbt_aviation && dbt build --profiles-dir .

test:
	pytest -v

lint:
	ruff check .

dashboard:
	streamlit run dashboard/app.py