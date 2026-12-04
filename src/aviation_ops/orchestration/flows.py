import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import psycopg
from prefect import flow, task
from prefect.task_runners import ThreadPoolTaskRunner

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.airports import ingest_airports
from aviation_ops.ingestion.metar import ingest_metar
from aviation_ops.ingestion.opensky import ingest_opensky
from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import load_bronze_to_raw


def _has_airports_in_postgres(settings: Settings) -> bool:
    """Return True if raw.airports_reference exists and contains at least one row."""
    try:
        with psycopg.connect(settings.postgres_dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT EXISTS (SELECT 1 FROM raw.airports_reference LIMIT 1);")
                row = cur.fetchone()
                return bool(row and row[0])
    except psycopg.Error:
        return False


# HTTP retries stay solely inside each extractor (3-attempt exponential backoff with 4xx fast-fail)
# to prevent multiplicative retry amplification (e.g. 4 Prefect x 3 HTTP = 12 requests on HTTP 429).
@task(retries=0)
def task_ingest_airports() -> str:
    """Download OurAirports reference CSV and persist Bronze Parquet to MinIO."""
    return ingest_airports()


@task(retries=0)
def task_ingest_opensky() -> str | None:
    """Fetch live OpenSky ADS-B states and persist Bronze Parquet + quarantine to MinIO."""
    return ingest_opensky()


@task(retries=0)
def task_ingest_metar() -> str | None:
    """Fetch live AviationWeather METAR observations and persist Bronze Parquet to MinIO."""
    return ingest_metar()


@task(retries=2, retry_delay_seconds=5)
def task_load_bronze_to_postgres(
    opensky_key: str | None,
    metar_key: str | None,
    airports_key: str | None = None,
) -> dict[str, dict[str, int]]:
    """Load newly ingested Bronze Parquet objects into PostgreSQL raw tables idempotently."""
    return load_bronze_to_raw(
        opensky_keys=[opensky_key] if opensky_key else [],
        metar_keys=[metar_key] if metar_key else [],
        airports_keys=[airports_key] if airports_key else [],
    )


def _run_dbt_command(args: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Run a dbt CLI subcommand in the configured dbt project directory."""
    settings = get_settings()
    dbt_dir = settings.resolved_dbt_project_dir
    if not dbt_dir.is_dir():
        raise FileNotFoundError(
            f"dbt project directory not found at '{dbt_dir}'. "
            "Set DBT_PROJECT_DIR in .env or environment."
        )

    env = os.environ.copy()
    env.update(
        {
            "POSTGRES_HOST": settings.postgres_host,
            "POSTGRES_PORT": str(settings.postgres_port),
            "POSTGRES_DB": settings.postgres_db,
            "POSTGRES_USER": settings.postgres_user,
            "POSTGRES_PASSWORD": settings.postgres_password,
            "TARGET_HUBS": ",".join(settings.target_hub_list),
        }
    )

    dbt_bin = shutil.which("dbt") or str(Path(sys.executable).parent / "dbt")
    result = subprocess.run(
        [dbt_bin, *args, "--profiles-dir", "."],
        cwd=str(dbt_dir),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        if check:
            result.check_returncode()
    return result


@task(retries=0)
def task_run_dbt_source_freshness() -> bool:
    """Check raw.* source freshness SLAs defined in sources.yml without blocking partial builds."""
    result = _run_dbt_command(["source", "freshness"], check=False)
    if result.returncode != 0:
        print(
            "WARNING: dbt source freshness reported stale source SLA(s) "
            f"(exit code {result.returncode}); continuing to dbt build."
        )
        return False
    return True


@task(retries=0)
def task_run_dbt_build() -> None:
    """Execute dbt build (staging -> intermediate -> marts + all tests) with fail-fast semantics."""
    _run_dbt_command(["build"], check=True)


@flow(
    name="aviation-ops-pipeline",
    task_runner=ThreadPoolTaskRunner(max_workers=4),
    log_prints=True,
)
def aviation_ops_pipeline(refresh_airports: bool = False) -> dict[str, Any]:
    """End-to-end aviation lakehouse pipeline: Bronze -> Raw Postgres -> dbt Marts."""
    settings = get_settings()
    storage = MinIOStorage(settings)
    existing_airports_keys = storage.list_keys("bronze/airports/")
    airports_key: str | None = None

    if refresh_airports or not existing_airports_keys:
        print("Ingesting OurAirports reference dataset...")
        airports_key = task_ingest_airports()
    elif not _has_airports_in_postgres(settings):
        airports_key = existing_airports_keys[-1]
        print(
            "raw.airports_reference is empty in PostgreSQL; "
            f"reloading existing Bronze key {airports_key}..."
        )
    else:
        print(
            "Skipping airports refresh (present in MinIO and PostgreSQL; "
            "pass --refresh-airports to force update)."
        )

    # Submit OpenSky and METAR concurrently so one source failing does not block the other
    opensky_future = task_ingest_opensky.submit()
    metar_future = task_ingest_metar.submit()
    opensky_future.wait()
    metar_future.wait()

    errors: dict[str, str] = {}
    opensky_key: str | None = None
    metar_key: str | None = None

    if opensky_future.state.is_completed():
        opensky_key = opensky_future.state.result()
    else:
        exc = opensky_future.state.result(raise_on_failure=False)
        errors["opensky"] = str(exc)
        print(f"WARNING: OpenSky ingestion failed ({exc}); continuing with healthy sources.")

    if metar_future.state.is_completed():
        metar_key = metar_future.state.result()
    else:
        exc = metar_future.state.result(raise_on_failure=False)
        errors["metar"] = str(exc)
        print(f"WARNING: METAR ingestion failed ({exc}); continuing with healthy sources.")

    if len(errors) == 2:
        raise RuntimeError(f"Both live ingestion sources failed: {errors}")

    load_summary = task_load_bronze_to_postgres(
        opensky_key=opensky_key,
        metar_key=metar_key,
        airports_key=airports_key,
    )
    print(f"Postgres raw load summary: {load_summary}")

    freshness_ok = task_run_dbt_source_freshness()
    task_run_dbt_build()
    print("Aviation ops pipeline completed cleanly!")
    return {
        "airports_key": airports_key,
        "opensky_key": opensky_key,
        "metar_key": metar_key,
        "load_summary": load_summary,
        "source_freshness_ok": freshness_ok,
        "errors": errors,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Aviation Ops Lakehouse Prefect flow.")
    parser.add_argument(
        "--refresh-airports",
        action="store_true",
        help="Force re-download of OurAirports reference CSV.",
    )
    args = parser.parse_args()
    aviation_ops_pipeline(refresh_airports=args.refresh_airports)


if __name__ == "__main__":
    main()
