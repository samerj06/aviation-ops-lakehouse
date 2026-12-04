import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from prefect import flow, task

from aviation_ops.config import get_settings
from aviation_ops.ingestion.airports import ingest_airports
from aviation_ops.ingestion.metar import ingest_metar
from aviation_ops.ingestion.opensky import ingest_opensky
from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import load_bronze_to_raw

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DBT_DIR = PROJECT_ROOT / "dbt_aviation"


@task(retries=3, retry_delay_seconds=10)
def task_ingest_airports() -> str:
    """Download OurAirports reference CSV and persist Bronze Parquet to MinIO."""
    return ingest_airports()


@task(retries=3, retry_delay_seconds=10)
def task_ingest_opensky() -> str | None:
    """Fetch live OpenSky ADS-B states and persist Bronze Parquet + quarantine to MinIO."""
    return ingest_opensky()


@task(retries=3, retry_delay_seconds=10)
def task_ingest_metar() -> str | None:
    """Fetch live AviationWeather METAR observations and persist Bronze Parquet to MinIO."""
    return ingest_metar()


@task(retries=3, retry_delay_seconds=10)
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


@task(retries=3, retry_delay_seconds=10)
def task_run_dbt_build() -> None:
    """Execute dbt build (staging -> intermediate -> marts + all tests)."""
    settings = get_settings()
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
        [dbt_bin, "build", "--profiles-dir", "."],
        cwd=str(DBT_DIR),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        result.check_returncode()


@flow(name="aviation-ops-pipeline", log_prints=True)
def aviation_ops_pipeline(refresh_airports: bool = False) -> dict[str, Any]:
    """End-to-end aviation lakehouse pipeline: Bronze -> Raw Postgres -> dbt Marts."""
    storage = MinIOStorage()
    airports_key: str | None = None
    if refresh_airports or not storage.list_keys("bronze/airports/"):
        print("Ingesting OurAirports reference dataset...")
        airports_key = task_ingest_airports()
    else:
        print("Skipping airports refresh (already present in MinIO; pass refresh_airports=True).")

    opensky_key = task_ingest_opensky()
    metar_key = task_ingest_metar()

    load_summary = task_load_bronze_to_postgres(
        opensky_key=opensky_key,
        metar_key=metar_key,
        airports_key=airports_key,
    )
    print(f"Postgres raw load summary: {load_summary}")

    task_run_dbt_build()
    print("Aviation ops pipeline completed cleanly!")
    return {
        "airports_key": airports_key,
        "opensky_key": opensky_key,
        "metar_key": metar_key,
        "load_summary": load_summary,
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
