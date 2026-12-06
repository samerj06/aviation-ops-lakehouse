from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_dockerfile_uses_multi_stage_uv_build_copies_prefect_yaml_and_non_root_runtime() -> None:
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "AS builder" in dockerfile
    assert "AS runtime" in dockerfile
    assert "prefect.yaml" in dockerfile
    assert "uv sync --frozen --no-dev" in dockerfile
    assert "USER appuser" in dockerfile
    assert 'DBT_PROJECT_DIR="/app/dbt_aviation"' in dockerfile


def test_prefect_yaml_declares_continuous_and_weekly_deployments() -> None:
    cfg = yaml.safe_load((REPO_ROOT / "prefect.yaml").read_text(encoding="utf-8"))
    by_name = {dep["name"]: dep for dep in cfg["deployments"]}
    assert "live-telemetry-sync" in by_name
    assert "weekly-airports-refresh" in by_name

    live_dep = by_name["live-telemetry-sync"]
    assert live_dep["parameters"]["refresh_airports"] is False
    assert live_dep["schedules"][0]["interval"] in (15, 30)
    assert live_dep["concurrency_limit"]["limit"] == 1

    weekly_dep = by_name["weekly-airports-refresh"]
    assert weekly_dep["parameters"]["refresh_airports"] is True
    assert "cron" in weekly_dep["schedules"][0]


def test_docker_compose_defines_postgis_prefect_worker_metrics_and_dashboard_dns() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    assert {
        "postgres",
        "minio",
        "minio-init",
        "prefect-server",
        "prefect-worker",
        "dashboard",
    }.issubset(services.keys())

    assert services["postgres"]["image"].startswith("postgis/postgis:16-3.4-alpine@sha256:")
    worker_env = services["prefect-worker"]["environment"]
    assert worker_env["POSTGRES_HOST"] == "postgres"
    assert worker_env["MINIO_ENDPOINT"] == "http://minio:9000"
    assert worker_env["PREFECT_API_URL"] == "http://prefect-server:4200/api"
    assert "metrics-server" in " ".join(services["prefect-worker"]["command"])

    dash_env = services["dashboard"]["environment"]
    assert dash_env["POSTGRES_HOST"] == "postgres"


def test_ci_workflow_runs_live_postgis_and_minio_integration_job() -> None:
    ci_cfg = yaml.safe_load(
        (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    )
    jobs = ci_cfg["jobs"]
    assert "quality-gates" in jobs
    assert "integration-warehouse" in jobs

    int_job = jobs["integration-warehouse"]
    assert int_job["needs"] == "quality-gates"
    pg_service = int_job["services"]["postgres"]
    assert pg_service["image"].startswith("postgis/postgis:16-3.4-alpine@sha256:")
    assert int_job["env"]["APP_ENV"] == "prod"
    assert int_job["env"]["RUN_LIVE_INTEGRATION"] == "1"
