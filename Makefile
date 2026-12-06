ifneq (,$(wildcard ./.env))
    include .env
    export
endif

UV ?= uv

.PHONY: sync lock up down logs run demo benchmark quarantine-inspect metrics dbt-build dbt-test dbt-freshness test test-unit test-integration lint typecheck sql-lint sql-lint-dbt dashboard

sync:
	$(UV) sync --frozen --extra dev

lock:
	$(UV) lock

up:
	docker compose up -d --build --wait

down:
	docker compose down

logs:
	docker compose logs -f prefect-worker

run:
	$(UV) run python -m aviation_ops.orchestration.flows

demo:
	$(UV) run python -m aviation_ops.orchestration.flows --replay-dir data/recorded_squall

benchmark:
	$(UV) run python scripts/benchmark_pipeline.py

quarantine-inspect:
	$(UV) run python -m aviation_ops.cli quarantine inspect

metrics:
	$(UV) run python -m aviation_ops.cli metrics-server

dbt-build:
	cd dbt_aviation && $(UV) run dbt build --profiles-dir .

dbt-test:
	cd dbt_aviation && $(UV) run dbt test --profiles-dir .

dbt-freshness:
	cd dbt_aviation && $(UV) run dbt source freshness --profiles-dir .

test:
	$(UV) run pytest -v

test-unit:
	$(UV) run pytest -v -m "not integration"

test-integration:
	RUN_LIVE_INTEGRATION=1 $(UV) run pytest -v -m integration

lint:
	$(UV) run ruff check .
	$(UV) run mypy --strict src/aviation_ops dashboard scripts
	$(UV) run sqlfluff lint --templater jinja dbt_aviation/models

typecheck:
	$(UV) run mypy --strict src/aviation_ops dashboard scripts

sql-lint:
	$(UV) run sqlfluff lint --templater jinja dbt_aviation/models

sql-lint-dbt:
	$(UV) run sqlfluff lint --templater dbt dbt_aviation/models

dashboard:
	$(UV) run streamlit run dashboard/app.py
