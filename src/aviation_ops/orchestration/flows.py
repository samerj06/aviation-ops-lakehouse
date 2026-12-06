import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import psycopg
from prefect import flow, task
from prefect.task_runners import ThreadPoolTaskRunner

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.airports import (
    AIRPORTS_BRONZE_KEY,
    clean_airports_csv_bytes,
    ingest_airports,
)
from aviation_ops.ingestion.metar import (
    METAR_POLARS_SCHEMA,
    ingest_metar,
    parse_metar_payload,
    resolve_metar_partition_ts,
)
from aviation_ops.ingestion.opensky import (
    OPENSKY_POLARS_SCHEMA,
    ingest_opensky,
    parse_opensky_payload,
)
from aviation_ops.ingestion.sinks import IngestionSink, resolve_sink
from aviation_ops.observability import (
    dispatch_alert,
    get_logger,
    record_dbt_metrics,
    record_run_metric,
)
from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import load_bronze_to_raw

logger = get_logger(__name__)


def _has_airports_in_postgres(settings: Settings) -> bool:
    """Return True if raw.airports_reference exists and contains at least one row."""
    try:
        with psycopg.connect(settings.postgres_dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT EXISTS (SELECT 1 FROM raw.airports_reference LIMIT 1);")
            row = cur.fetchone()
            return bool(row and row[0])
    except psycopg.Error:
        return False


def replay_recorded_directory(
    replay_dir: Path,
    *,
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
    sink: IngestionSink | None = None,
) -> dict[str, Any]:
    """Replay a recorded offline squall bundle (airports.csv + opensky_*.json + metar_*.json)."""
    resolved_dir = replay_dir.expanduser().resolve()
    if not resolved_dir.is_dir():
        raise FileNotFoundError(f"Replay directory not found: '{resolved_dir}'")

    cfg = settings or get_settings()
    resolved_sink = resolve_sink(settings=cfg, storage=storage, sink=sink)

    airports_key: str | None = None
    airports_csv_path = resolved_dir / "airports.csv"
    if airports_csv_path.is_file():
        cleaned_airports = clean_airports_csv_bytes(airports_csv_path.read_bytes())
        airports_key = resolved_sink.emit_reference_dataframe(
            cleaned_airports,
            key=AIRPORTS_BRONZE_KEY,
        )

    opensky_files = sorted(resolved_dir.glob("opensky_*.json"))
    metar_files = sorted(resolved_dir.glob("metar_*.json"))
    if not opensky_files and not metar_files:
        raise FileNotFoundError(
            f"No opensky_*.json or metar_*.json replay files found in '{resolved_dir}'"
        )

    opensky_keys: list[str] = []
    for idx, os_path in enumerate(opensky_files, start=1):
        batch_id = f"replay_os_{idx:02d}_{os_path.stem}"
        payload = json.loads(os_path.read_text(encoding="utf-8"))
        valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id)
        emitted = resolved_sink.emit_batch(
            "opensky",
            valid_rows,
            quarantined,
            schema=OPENSKY_POLARS_SCHEMA,
            batch_id=batch_id,
            partition_ts_utc=snapshot_ts,
            file_prefix="states",
        )
        if emitted:
            opensky_keys.append(emitted)

    metar_keys: list[str] = []
    for idx, metar_path in enumerate(metar_files, start=1):
        batch_id = f"replay_wx_{idx:02d}_{metar_path.stem}"
        payload = json.loads(metar_path.read_text(encoding="utf-8"))
        valid_rows, quarantined = parse_metar_payload(payload, batch_id)
        partition_ts = resolve_metar_partition_ts(valid_rows)
        emitted = resolved_sink.emit_batch(
            "metar",
            valid_rows,
            quarantined,
            schema=METAR_POLARS_SCHEMA,
            batch_id=batch_id,
            partition_ts_utc=partition_ts,
            file_prefix="metar",
        )
        if emitted:
            metar_keys.append(emitted)

    return {
        "airports_key": airports_key,
        "opensky_keys": opensky_keys,
        "metar_keys": metar_keys,
    }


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


@task(retries=0)
def task_replay_recorded_bundle(replay_dir: Path) -> dict[str, Any]:
    """Validate and stage an offline recorded storm dataset into MinIO Bronze & Quarantine."""
    return replay_recorded_directory(replay_dir)


@task(retries=2, retry_delay_seconds=5)
def task_load_bronze_to_postgres(
    opensky_key: str | None = None,
    metar_key: str | None = None,
    airports_key: str | None = None,
    *,
    opensky_keys: list[str] | None = None,
    metar_keys: list[str] | None = None,
) -> dict[str, dict[str, int]]:
    """Load newly ingested Bronze Parquet objects into PostgreSQL raw tables idempotently."""
    resolved_os = (
        opensky_keys
        if opensky_keys is not None
        else ([opensky_key] if opensky_key else [])
    )
    resolved_wx = (
        metar_keys
        if metar_keys is not None
        else ([metar_key] if metar_key else [])
    )
    return load_bronze_to_raw(
        opensky_keys=resolved_os,
        metar_keys=resolved_wx,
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
        logger.warning(
            "dbt_source_freshness_stale",
            returncode=result.returncode,
        )
        return False
    return True


@task(retries=0)
def task_run_dbt_build(*, full_refresh: bool = False) -> None:
    """Execute dbt build (staging -> intermediate -> marts + all tests) with fail-fast semantics."""
    cmd = ["build", "--full-refresh"] if full_refresh else ["build"]
    _run_dbt_command(cmd, check=True)


def _sum_loaded_counts(load_summary: dict[str, dict[str, int]]) -> tuple[int, int]:
    if not isinstance(load_summary, dict):
        return 0, 0
    rows_read = sum(int(tbl.get("rows_read", 0)) for tbl in load_summary.values())
    rows_inserted = sum(int(tbl.get("rows_inserted", 0)) for tbl in load_summary.values())
    return rows_read, rows_inserted


@flow(
    name="aviation-ops-pipeline",
    task_runner=ThreadPoolTaskRunner(max_workers=4),
    log_prints=True,
)
def aviation_ops_pipeline(
    refresh_airports: bool = False,
    replay_dir: Path | None = None,
) -> dict[str, Any]:
    """End-to-end aviation lakehouse pipeline: Bronze -> Raw Postgres -> dbt Marts."""
    settings = get_settings()
    storage = MinIOStorage(settings)
    run_id = f"flow_{uuid.uuid4().hex[:12]}"
    errors: dict[str, str] = {}

    if replay_dir is not None:
        logger.info("pipeline_replay_started", run_id=run_id, replay_dir=str(replay_dir))
        replay_result = task_replay_recorded_bundle(replay_dir)
        airports_key = replay_result["airports_key"]
        opensky_keys: list[str] = replay_result["opensky_keys"]
        metar_keys: list[str] = replay_result["metar_keys"]

        load_summary = task_load_bronze_to_postgres(
            airports_key=airports_key,
            opensky_keys=opensky_keys,
            metar_keys=metar_keys,
        )
        freshness_ok = task_run_dbt_source_freshness()
        alert_reasons: list[str] = []
        if not freshness_ok:
            stale_msg = "dbt source freshness check reported stale raw.* SLA during replay"
            alert_reasons.append(stale_msg)
            dispatch_alert(
                alert_type="stale_dbt_source_freshness",
                message=stale_msg,
                details={"run_id": run_id, "mode": "replay"},
                settings=settings,
            )

        t_dbt = time.perf_counter()
        task_run_dbt_build(full_refresh=True)
        dbt_build_ms = (time.perf_counter() - t_dbt) * 1000.0
        record_dbt_metrics(dbt_build_ms=dbt_build_ms, source_freshness_ok=freshness_ok)

        rows_read, rows_inserted = _sum_loaded_counts(load_summary)
        record_run_metric(
            run_id=run_id,
            component="pipeline",
            provider="replay",
            status="success",
            rows_read=rows_read,
            rows_inserted=rows_inserted,
            dbt_build_ms=dbt_build_ms,
            source_freshness_ok=freshness_ok,
            alert_triggered=bool(alert_reasons),
            alert_reasons="; ".join(alert_reasons) if alert_reasons else None,
            settings=settings,
        )
        logger.info(
            "pipeline_replay_completed",
            run_id=run_id,
            dbt_build_ms=round(dbt_build_ms, 2),
            source_freshness_ok=freshness_ok,
        )
        return {
            "mode": "replay",
            "airports_key": airports_key,
            "opensky_keys": opensky_keys,
            "metar_keys": metar_keys,
            "load_summary": load_summary,
            "source_freshness_ok": freshness_ok,
            "dbt_build_ms": round(dbt_build_ms, 2),
            "errors": errors,
        }

    existing_airports_keys = storage.list_keys("bronze/airports/")
    airports_key = None

    if refresh_airports or not existing_airports_keys:
        logger.info("ingesting_airports_reference", run_id=run_id, forced=refresh_airports)
        airports_key = task_ingest_airports()
    elif not _has_airports_in_postgres(settings):
        airports_key = existing_airports_keys[-1]
        logger.info("reloading_existing_airports_bronze_key", run_id=run_id, s3_key=airports_key)
    else:
        logger.info("skipping_airports_refresh", run_id=run_id)

    # Submit OpenSky and METAR concurrently so one source failing does not block the other
    opensky_future = task_ingest_opensky.submit()
    metar_future = task_ingest_metar.submit()
    opensky_future.wait()
    metar_future.wait()

    opensky_key: str | None = None
    metar_key: str | None = None

    if opensky_future.state.is_completed():
        opensky_key = opensky_future.state.result()
    else:
        exc = opensky_future.state.result(raise_on_failure=False)
        errors["opensky"] = str(exc)
        logger.warning("opensky_ingestion_failed", run_id=run_id, error=str(exc))

    if metar_future.state.is_completed():
        metar_key = metar_future.state.result()
    else:
        exc = metar_future.state.result(raise_on_failure=False)
        errors["metar"] = str(exc)
        logger.warning("metar_ingestion_failed", run_id=run_id, error=str(exc))

    if len(errors) == 2:
        record_run_metric(
            run_id=run_id,
            component="pipeline",
            provider=settings.adsb_provider,
            status="error",
            alert_triggered=True,
            alert_reasons="Both OpenSky and METAR ingestion tasks failed",
            error_message=json.dumps(errors),
            settings=settings,
        )
        raise RuntimeError(f"Both live ingestion sources failed: {errors}")

    load_summary = task_load_bronze_to_postgres(
        opensky_key=opensky_key,
        metar_key=metar_key,
        airports_key=airports_key,
    )

    freshness_ok = task_run_dbt_source_freshness()
    live_alerts: list[str] = []
    if not freshness_ok:
        stale_live_msg = "dbt source freshness SLA breached on raw.* tables"
        live_alerts.append(stale_live_msg)
        dispatch_alert(
            alert_type="stale_dbt_source_freshness",
            message=stale_live_msg,
            details={"run_id": run_id, "errors": errors},
            settings=settings,
        )

    t_dbt = time.perf_counter()
    task_run_dbt_build()
    dbt_build_ms = (time.perf_counter() - t_dbt) * 1000.0
    record_dbt_metrics(dbt_build_ms=dbt_build_ms, source_freshness_ok=freshness_ok)

    rows_read, rows_inserted = _sum_loaded_counts(load_summary)
    record_run_metric(
        run_id=run_id,
        component="pipeline",
        provider=settings.adsb_provider,
        status="degraded" if errors else "success",
        rows_read=rows_read,
        rows_inserted=rows_inserted,
        dbt_build_ms=dbt_build_ms,
        source_freshness_ok=freshness_ok,
        alert_triggered=bool(live_alerts),
        alert_reasons="; ".join(live_alerts) if live_alerts else None,
        error_message=json.dumps(errors) if errors else None,
        settings=settings,
    )
    logger.info(
        "aviation_ops_pipeline_completed",
        run_id=run_id,
        dbt_build_ms=round(dbt_build_ms, 2),
        source_freshness_ok=freshness_ok,
        errors=errors,
    )
    return {
        "airports_key": airports_key,
        "opensky_key": opensky_key,
        "metar_key": metar_key,
        "load_summary": load_summary,
        "source_freshness_ok": freshness_ok,
        "dbt_build_ms": round(dbt_build_ms, 2),
        "errors": errors,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the Aviation Ops Lakehouse Prefect flow.")
    parser.add_argument(
        "--refresh-airports",
        action="store_true",
        help="Force re-download of OurAirports reference CSV.",
    )
    parser.add_argument(
        "--replay-dir",
        type=Path,
        default=None,
        help="Offline replay directory with airports.csv, opensky_*.json, and metar_*.json.",
    )
    args = parser.parse_args(argv)
    aviation_ops_pipeline(
        refresh_airports=args.refresh_airports,
        replay_dir=args.replay_dir,
    )


if __name__ == "__main__":
    main()
