import os
from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest
from botocore.exceptions import ClientError

from aviation_ops.cli import inspect_quarantine
from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.metar import METAR_POLARS_SCHEMA, parse_metar_payload
from aviation_ops.ingestion.opensky import OPENSKY_POLARS_SCHEMA, parse_opensky_payload
from aviation_ops.ingestion.sinks import S3ParquetSink
from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import (
    OPENSKY_COLUMNS,
    _load_keys_into_table,
    load_bronze_to_raw,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
SQUALL_DIR = REPO_ROOT / "data" / "recorded_squall"


def _ensure_live_services_or_skip(settings: Settings) -> MinIOStorage:
    strict_ci = os.getenv("RUN_LIVE_INTEGRATION") == "1"
    try:
        with (
            psycopg.connect(settings.postgres_dsn, connect_timeout=3) as conn,
            conn.cursor() as cur,
        ):
            cur.execute("SELECT version();")
        storage = MinIOStorage(settings)
        try:
            storage.client.head_bucket(Bucket=storage.bucket)
        except ClientError:
            storage.client.create_bucket(Bucket=storage.bucket)
        return storage
    except Exception as exc:
        if strict_ci:
            pytest.fail(f"Live PostGIS 16 / MinIO services unreachable in CI: {exc}")
        pytest.skip(f"Skipping live integration test (Docker services offline: {exc})")


@pytest.mark.integration
def test_end_to_end_postgis_minio_partitioning_idempotency_and_dbt_prod_build(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("PREFECT_HOME", str(tmp_path / "prefect"))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "prefect" / "profiles.toml"))
    get_settings.cache_clear()
    settings = get_settings()
    storage = _ensure_live_services_or_skip(settings)

    from aviation_ops.orchestration.flows import _run_dbt_command, replay_recorded_directory

    with psycopg.connect(settings.postgres_dsn) as conn, conn.transaction(), conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS raw, staging, intermediate, marts CASCADE;")

    # 1. Stage 6-hour monsoon squall dataset into MinIO Bronze Parquet + Quarantine JSONL
    staged = replay_recorded_directory(SQUALL_DIR, settings=settings, storage=storage)
    assert len(staged["opensky_keys"]) == 6
    assert len(staged["metar_keys"]) == 6

    # 2. Initial bulk CSV buffer COPY load into partitioned PostgreSQL raw.* tables
    load_1 = load_bronze_to_raw(
        opensky_keys=staged["opensky_keys"],
        metar_keys=staged["metar_keys"],
        airports_keys=[staged["airports_key"]],
        settings=settings,
        storage=storage,
    )
    assert load_1["opensky_states"]["rows_read"] == 120
    assert load_1["opensky_states"]["rows_inserted"] == 120
    assert load_1["metar_observations"]["rows_inserted"] == 24
    assert load_1["airports_reference"]["rows_inserted"] >= 15

    # 3. Idempotent reload check: _loaded_files skips all 6 files; force_reload inserts 0 dupes
    load_2 = load_bronze_to_raw(
        opensky_keys=staged["opensky_keys"],
        metar_keys=staged["metar_keys"],
        airports_keys=[],
        settings=settings,
        storage=storage,
    )
    assert load_2["opensky_states"] == {"rows_read": 0, "rows_inserted": 0, "files_skipped": 6}
    assert load_2["metar_observations"] == {"rows_read": 0, "rows_inserted": 0, "files_skipped": 6}

    with psycopg.connect(settings.postgres_dsn) as conn:
        forced = _load_keys_into_table(
            conn,
            storage,
            "opensky_states",
            OPENSKY_COLUMNS,
            ("event_hash", "snapshot_ts_utc"),
            [staged["opensky_keys"][0]],
            force_reload=True,
        )
    assert forced["rows_inserted"] == 0

    # 4. Execute dbt source freshness and full dbt build --target prod (models + data + unit tests)
    _run_dbt_command(["source", "freshness", "--target", "prod"], check=True)
    _run_dbt_command(["build", "--full-refresh", "--target", "prod"], check=True)

    with psycopg.connect(settings.postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT first_seen_utc, latest_callsign "
            "FROM marts.dim_aircraft WHERE icao24 = '7500a1';"
        )
        baseline_ac = cur.fetchone()
        assert baseline_ac is not None
        baseline_first_seen, baseline_callsign = baseline_ac
        assert baseline_callsign is not None

    # 5. Stage an incremental wave (+10m after squall HWM with NULL callsign + 1 late arrival)
    sink = S3ParquetSink(settings=settings, storage=storage)
    hwm_epoch = int(datetime(2026, 12, 5, 11, 0, tzinfo=UTC).timestamp())
    late_epoch = hwm_epoch - 300
    next_epoch = hwm_epoch + 600

    inc_keys: list[str] = []
    for tag, snap_epoch, callsign_val, alt, vrate in (
        ("late", late_epoch, "MAS370  ", 2100.0, -4.5),
        ("next", next_epoch, None, 1400.0, -5.2),
    ):
        payload = {
            "time": snap_epoch,
            "states": [
                [
                    "7500a1",
                    callsign_val,
                    "Malaysia",
                    snap_epoch - 1,
                    snap_epoch,
                    101.72,
                    2.75,
                    alt,
                    False,
                    110.0,
                    180.0,
                    vrate,
                    None,
                    alt + 90.0,
                    "2200",
                    False,
                    0,
                ]
            ],
        }
        valid_os, quar_os, snap_dt = parse_opensky_payload(payload, f"inc_{tag}")
        os_key = sink.emit_batch(
            "opensky",
            valid_os,
            quar_os,
            schema=OPENSKY_POLARS_SCHEMA,
            batch_id=f"inc_{tag}",
            partition_ts_utc=snap_dt,
            file_prefix="states",
        )
        assert os_key is not None
        inc_keys.append(os_key)

    wx_valid, wx_quar = parse_metar_payload(
        [
            {
                "icaoId": "WMKK",
                "obsTime": next_epoch,
                "temp": 29.0,
                "wspd": 7.0,
                "visib": "10+",
                "fltCat": "VFR",
                "rawOb": "WMKK 051110Z 20007KT 9999 FEW025 29/24 Q1010",
            }
        ],
        batch_id="inc_wx",
    )
    wx_key = sink.emit_batch(
        "metar",
        wx_valid,
        wx_quar,
        schema=METAR_POLARS_SCHEMA,
        batch_id="inc_wx",
        partition_ts_utc=datetime.fromtimestamp(next_epoch, tz=UTC),
        file_prefix="metar",
    )
    assert wx_key is not None

    load_bronze_to_raw(
        opensky_keys=inc_keys,
        metar_keys=[wx_key],
        airports_keys=[],
        settings=settings,
        storage=storage,
    )
    # Run incremental MERGE build (without --full-refresh) + all dbt tests on --target prod
    _run_dbt_command(["build", "--target", "prod"], check=True)

    with psycopg.connect(settings.postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT n.nspname, c.relname, c.relkind,
                   (SELECT COUNT(*) FROM pg_inherits i WHERE i.inhparent = c.oid) AS part_count
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE (n.nspname, c.relname) IN (
                ('raw', 'opensky_states'),
                ('intermediate', 'int_aircraft_flight_phases'),
                ('intermediate', 'int_aircraft_nearest_hub'),
                ('marts', 'fct_aircraft_telemetry')
            );
            """
        )
        part_rows = cur.fetchall()
        assert len(part_rows) == 4
        for schema_name, rel_name, relkind, part_count in part_rows:
            assert relkind in ("p", b"p"), f"{schema_name}.{rel_name} is not partitioned"
            assert part_count >= 8, f"Expected >=8 daily partitions on {schema_name}.{rel_name}"

        cur.execute("SELECT COUNT(*) FROM marts.fct_aircraft_telemetry;")
        row = cur.fetchone()
        assert row is not None and row[0] == 122

        cur.execute(
            "SELECT first_seen_utc, last_seen_utc, latest_callsign "
            "FROM marts.dim_aircraft WHERE icao24 = '7500a1';"
        )
        updated_ac = cur.fetchone()
        assert updated_ac is not None
        assert updated_ac[0] == baseline_first_seen
        assert updated_ac[1] == datetime.fromtimestamp(next_epoch, tz=UTC)
        assert updated_ac[2] == "MAS370"

        cur.execute("SELECT COUNT(*) FROM marts.mart_hub_congestion_hourly;")
        cong_row = cur.fetchone()
        assert cong_row is not None and cong_row[0] == 24

        cur.execute("SELECT COUNT(*) FROM marts.mart_pipeline_sla_monitor;")
        sla_row = cur.fetchone()
        assert sla_row is not None and sla_row[0] >= 2

        cur.execute("SELECT COUNT(*) FROM staging.stg_opensky_states WHERE squawk = '7700';")
        sq_row = cur.fetchone()
        assert sq_row is not None and sq_row[0] >= 1

    q_report = inspect_quarantine(settings=settings, storage=storage)
    assert q_report["total_quarantined_records"] >= 18
