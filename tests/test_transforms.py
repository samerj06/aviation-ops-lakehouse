import sqlite3
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from jinja2 import Template
from sqlglot import exp

DBT_MODELS_DIR = Path(__file__).resolve().parents[1] / "dbt_aviation" / "models"
DBT_STAGING_DIR = DBT_MODELS_DIR / "staging"
DBT_INTERMEDIATE_DIR = DBT_MODELS_DIR / "intermediate"
DBT_MARTS_DIR = DBT_MODELS_DIR / "marts"


def _render_dbt_sql_for_sqlite(
    sql_path: Path,
    *,
    is_incremental: bool = False,
    this_table: str = "existing_target",
    env_vars: dict[str, str] | None = None,
) -> str:
    """Compile a dbt Jinja SQL model and transpile Postgres SQL -> SQLite for execution."""
    raw_sql = sql_path.read_text(encoding="utf-8")
    env_map = env_vars or {}

    def _env_var(name: str, default: str | None = None) -> str:
        if name in env_map:
            return env_map[name]
        if default is not None:
            return default
        raise KeyError(name)

    pg_sql = Template(raw_sql).render(
        config=lambda **_: "",
        is_incremental=lambda: is_incremental,
        ref=lambda name: name,
        source=lambda _schema, table: table,
        env_var=_env_var,
        this=this_table,
    )
    ast = sqlglot.parse_one(pg_sql, read="postgres")
    for trunc in ast.find_all(exp.TimestampTrunc):
        if trunc.args.get("unit") and trunc.args["unit"].name.upper() == "HOUR":
            trunc.replace(
                exp.Anonymous(
                    this="strftime",
                    expressions=[exp.Literal.string("%Y-%m-%d %H:00:00"), trunc.this],
                )
            )
    return ast.sql(dialect="sqlite")


def _create_staging_db(
    opensky_rows: list[dict[str, Any]],
    airport_rows: list[dict[str, Any]] | None = None,
) -> sqlite3.Connection:
    """Create an in-memory SQLite database populated with mock dbt staging tables."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE stg_opensky_states (
            event_hash TEXT,
            batch_id TEXT,
            snapshot_ts_utc TEXT,
            snapshot_hour_utc TEXT,
            icao24 TEXT,
            callsign TEXT,
            origin_country TEXT,
            time_position_utc TEXT,
            last_contact_utc TEXT,
            latitude_deg REAL,
            longitude_deg REAL,
            altitude_m REAL,
            on_ground INTEGER,
            velocity_ms REAL,
            heading_deg REAL,
            vertical_rate_ms REAL,
            ingested_at_utc TEXT
        )
        """
    )
    for row in opensky_rows:
        conn.execute(
            """
            INSERT INTO stg_opensky_states VALUES (
                :event_hash, :batch_id, :snapshot_ts_utc, :snapshot_hour_utc,
                :icao24, :callsign, :origin_country, :time_position_utc,
                :last_contact_utc, :latitude_deg, :longitude_deg, :altitude_m,
                :on_ground, :velocity_ms, :heading_deg, :vertical_rate_ms,
                :ingested_at_utc
            )
            """,
            {
                "event_hash": row["event_hash"],
                "batch_id": row.get("batch_id", "b1"),
                "snapshot_ts_utc": row.get("snapshot_ts_utc", "2026-12-03 10:00:00"),
                "snapshot_hour_utc": row.get("snapshot_hour_utc", "2026-12-03 10:00:00"),
                "icao24": row.get("icao24", "7500a1"),
                "callsign": row.get("callsign", "MAS370"),
                "origin_country": row.get("origin_country", "Malaysia"),
                "time_position_utc": row.get("time_position_utc", "2026-12-03 10:00:00"),
                "last_contact_utc": row.get("last_contact_utc", "2026-12-03 10:00:00"),
                "latitude_deg": row.get("latitude_deg", 2.7456),
                "longitude_deg": row.get("longitude_deg", 101.7099),
                "altitude_m": row.get("altitude_m", 3000.0),
                "on_ground": int(bool(row.get("on_ground", False))),
                "velocity_ms": row.get("velocity_ms", 200.0),
                "heading_deg": row.get("heading_deg", 90.0),
                "vertical_rate_ms": row.get("vertical_rate_ms"),
                "ingested_at_utc": row.get("ingested_at_utc", "2026-12-03 10:00:05"),
            },
        )

    conn.execute(
        """
        CREATE TABLE stg_airports (
            airport_icao TEXT,
            latitude_deg REAL,
            longitude_deg REAL,
            is_target_hub INTEGER
        )
        """
    )
    for hub in airport_rows or []:
        conn.execute(
            """
            INSERT INTO stg_airports
            VALUES (:airport_icao, :latitude_deg, :longitude_deg, :is_target_hub)
            """,
            {
                "airport_icao": hub["airport_icao"],
                "latitude_deg": hub["latitude_deg"],
                "longitude_deg": hub["longitude_deg"],
                "is_target_hub": int(bool(hub["is_target_hub"])),
            },
        )
    return conn


def test_nearest_hub_sql_haversine_distances_and_ranking() -> None:
    """Execute actual int_aircraft_nearest_hub.sql to verify Haversine math & ranking."""
    wmkk = (2.7456, 101.7099)
    wsss = (1.3644, 103.9915)
    midpoint = ((wmkk[0] + wsss[0]) / 2.0, (wmkk[1] + wsss[1]) / 2.0)

    # 1. Verify great-circle KLIA <-> Changi distance symmetry via real SQL
    sql = _render_dbt_sql_for_sqlite(DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql")

    conn_ab = _create_staging_db(
        opensky_rows=[
            {"event_hash": "klia_pos", "latitude_deg": wmkk[0], "longitude_deg": wmkk[1]}
        ],
        airport_rows=[
            {
                "airport_icao": "WSSS",
                "latitude_deg": wsss[0],
                "longitude_deg": wsss[1],
                "is_target_hub": True,
            },
        ],
    )
    row_ab = conn_ab.execute(sql).fetchone()

    conn_ba = _create_staging_db(
        opensky_rows=[
            {"event_hash": "changi_pos", "latitude_deg": wsss[0], "longitude_deg": wsss[1]}
        ],
        airport_rows=[
            {
                "airport_icao": "WMKK",
                "latitude_deg": wmkk[0],
                "longitude_deg": wmkk[1],
                "is_target_hub": True,
            },
        ],
    )
    row_ba = conn_ba.execute(sql).fetchone()

    assert 290.0 <= row_ab["distance_to_hub_km"] <= 305.0
    assert row_ab["distance_to_hub_km"] == pytest.approx(row_ba["distance_to_hub_km"], abs=0.01)

    # 2. Verify zero distance, non-target-hub exclusion, nearest-hub selection, & tie-breaking
    conn = _create_staging_db(
        opensky_rows=[
            {"event_hash": "at_wmkk", "latitude_deg": wmkk[0], "longitude_deg": wmkk[1]},
            {"event_hash": "at_wsss", "latitude_deg": wsss[0], "longitude_deg": wsss[1]},
            {"event_hash": "near_klia", "latitude_deg": 2.8000, "longitude_deg": 101.7500},
            {"event_hash": "tie_point", "latitude_deg": midpoint[0], "longitude_deg": midpoint[1]},
        ],
        airport_rows=[
            {
                "airport_icao": "WMKK",
                "latitude_deg": wmkk[0],
                "longitude_deg": wmkk[1],
                "is_target_hub": True,
            },
            {
                "airport_icao": "WSSS",
                "latitude_deg": wsss[0],
                "longitude_deg": wsss[1],
                "is_target_hub": True,
            },
            # Non-target airport directly beneath near_klia must be ignored
            {
                "airport_icao": "WMMM",
                "latitude_deg": 2.8000,
                "longitude_deg": 101.7500,
                "is_target_hub": False,
            },
        ],
    )
    results = {row["event_hash"]: dict(row) for row in conn.execute(sql).fetchall()}

    assert results["at_wmkk"]["nearest_hub_icao"] == "WMKK"
    assert results["at_wmkk"]["distance_to_hub_km"] == 0.0
    assert results["at_wsss"]["nearest_hub_icao"] == "WSSS"
    assert results["at_wsss"]["distance_to_hub_km"] == 0.0
    assert results["near_klia"]["nearest_hub_icao"] == "WMKK"
    assert results["near_klia"]["distance_to_hub_km"] == pytest.approx(7.51, abs=0.05)
    # Equidistant tie between WMKK and WSSS breaks deterministically by ICAO asc (WMKK < WSSS)
    assert results["tie_point"]["nearest_hub_icao"] == "WMKK"


def test_flight_phases_sql_classification_and_lag_fallback() -> None:
    """Execute actual int_aircraft_flight_phases.sql against all flight-phase edge cases."""
    sql = _render_dbt_sql_for_sqlite(DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql")

    conn = _create_staging_db(
        opensky_rows=[
            # on_ground=True overrides positive vertical_rate_ms
            {
                "event_hash": "h01",
                "icao24": "ac0001",
                "snapshot_ts_utc": "2026-12-03 10:00:00",
                "on_ground": True,
                "vertical_rate_ms": 5.0,
                "altitude_m": 10.0,
            },
            # Vertical-rate threshold checks (> 1.5, < -1.5, boundaries 1.5 / -1.5 / 0.0)
            {
                "event_hash": "h02",
                "icao24": "ac0001",
                "snapshot_ts_utc": "2026-12-03 10:01:00",
                "on_ground": False,
                "vertical_rate_ms": 1.51,
                "altitude_m": 3000.0,
            },
            {
                "event_hash": "h03",
                "icao24": "ac0001",
                "snapshot_ts_utc": "2026-12-03 10:02:00",
                "on_ground": False,
                "vertical_rate_ms": -1.51,
                "altitude_m": 2900.0,
            },
            {
                "event_hash": "h04",
                "icao24": "ac0001",
                "snapshot_ts_utc": "2026-12-03 10:03:00",
                "on_ground": False,
                "vertical_rate_ms": 1.5,
                "altitude_m": 10000.0,
            },
            {
                "event_hash": "h05",
                "icao24": "ac0001",
                "snapshot_ts_utc": "2026-12-03 10:04:00",
                "on_ground": False,
                "vertical_rate_ms": -1.5,
                "altitude_m": 10000.0,
            },
            {
                "event_hash": "h06",
                "icao24": "ac0001",
                "snapshot_ts_utc": "2026-12-03 10:05:00",
                "on_ground": False,
                "vertical_rate_ms": 0.0,
                "altitude_m": 10000.0,
            },
            # Separate aircraft verifies PARTITION BY icao24 isolation & LAG(altitude_m) fallback
            {
                "event_hash": "h07",
                "icao24": "ac0002",
                "snapshot_ts_utc": "2026-12-03 10:00:00",
                "on_ground": False,
                "vertical_rate_ms": None,
                "altitude_m": 3000.0,
            },
            {
                "event_hash": "h08",
                "icao24": "ac0002",
                "snapshot_ts_utc": "2026-12-03 10:01:00",
                "on_ground": False,
                "vertical_rate_ms": None,
                "altitude_m": 3050.0,
            },
            {
                "event_hash": "h09",
                "icao24": "ac0002",
                "snapshot_ts_utc": "2026-12-03 10:02:00",
                "on_ground": False,
                "vertical_rate_ms": None,
                "altitude_m": 2950.0,
            },
            {
                "event_hash": "h10",
                "icao24": "ac0002",
                "snapshot_ts_utc": "2026-12-03 10:03:00",
                "on_ground": False,
                "vertical_rate_ms": None,
                "altitude_m": 2970.0,
            },
        ]
    )
    results = {row["event_hash"]: dict(row) for row in conn.execute(sql).fetchall()}

    assert results["h01"]["flight_phase"] == "GROUND"
    assert results["h02"]["flight_phase"] == "CLIMB"
    assert results["h03"]["flight_phase"] == "DESCENT"
    assert results["h04"]["flight_phase"] == "CRUISE"
    assert results["h05"]["flight_phase"] == "CRUISE"
    assert results["h06"]["flight_phase"] == "CRUISE"
    # First ping for ac0002 must have prev_altitude_m=None (not ac0001's 10000.0)
    assert results["h07"]["prev_altitude_m"] is None
    assert results["h07"]["flight_phase"] == "CRUISE"
    assert results["h08"]["prev_altitude_m"] == 3000.0
    assert results["h08"]["flight_phase"] == "CLIMB"
    assert results["h09"]["prev_altitude_m"] == 3050.0
    assert results["h09"]["flight_phase"] == "DESCENT"
    assert results["h10"]["prev_altitude_m"] == 2950.0
    assert results["h10"]["flight_phase"] == "CRUISE"


def test_incremental_lookback_sql_absorbs_late_arrivals_and_preserves_lag_context() -> None:
    """Execute actual incremental SQL for intermediate & fact models with late arrivals."""
    conn = _create_staging_db(
        opensky_rows=[
            # Outside both 30-min context and 15-min lookback (HWM = 10:30:00)
            {
                "event_hash": "old_outside",
                "icao24": "ac0003",
                "snapshot_ts_utc": "2026-12-03 09:50:00",
                "vertical_rate_ms": None,
                "altitude_m": 1000.0,
            },
            # Inside 30-min LAG context, outside 15-min emission window
            {
                "event_hash": "ctx_prior",
                "icao24": "ac0003",
                "snapshot_ts_utc": "2026-12-03 10:10:00",
                "vertical_rate_ms": None,
                "altitude_m": 3000.0,
            },
            # Late-arriving ping older than HWM (10:30:00) but inside 15-min lookback
            {
                "event_hash": "late_arrival",
                "icao24": "ac0003",
                "snapshot_ts_utc": "2026-12-03 10:20:00",
                "vertical_rate_ms": None,
                "altitude_m": 3100.0,
            },
            # Second batch sharing exact HWM second (10:30:00)
            {
                "event_hash": "same_second",
                "icao24": "ac0003",
                "snapshot_ts_utc": "2026-12-03 10:30:00",
                "vertical_rate_ms": None,
                "altitude_m": 3100.0,
            },
            # Brand-new ping after HWM
            {
                "event_hash": "new_ping",
                "icao24": "ac0003",
                "snapshot_ts_utc": "2026-12-03 10:31:00",
                "vertical_rate_ms": None,
                "altitude_m": 3000.0,
            },
        ],
        airport_rows=[
            {
                "airport_icao": "WMKK",
                "latitude_deg": 2.7456,
                "longitude_deg": 101.7099,
                "is_target_hub": True,
            },
        ],
    )
    conn.execute("CREATE TABLE existing_target (event_hash TEXT, snapshot_ts_utc TEXT)")
    conn.execute("INSERT INTO existing_target VALUES ('prev_hwm', '2026-12-03 10:30:00')")

    phases_inc_sql = _render_dbt_sql_for_sqlite(
        DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql",
        is_incremental=True,
    )
    nearest_inc_sql = _render_dbt_sql_for_sqlite(
        DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql",
        is_incremental=True,
    )

    phases_rows = {row["event_hash"]: dict(row) for row in conn.execute(phases_inc_sql).fetchall()}
    nearest_rows = {
        row["event_hash"]: dict(row) for row in conn.execute(nearest_inc_sql).fetchall()
    }

    expected_keys = {"late_arrival", "same_second", "new_ping"}
    assert set(phases_rows) == expected_keys
    assert set(nearest_rows) == expected_keys

    # Boundary row at 10:20:00 must retain prev_altitude_m=3000.0 from 10:10:00 context row
    assert phases_rows["late_arrival"]["prev_altitude_m"] == 3000.0
    assert phases_rows["late_arrival"]["flight_phase"] == "CLIMB"
    assert phases_rows["same_second"]["flight_phase"] == "CRUISE"
    assert phases_rows["new_ping"]["flight_phase"] == "DESCENT"

    # Materialize incremental intermediate outputs and execute fct_aircraft_telemetry.sql
    conn.execute(f"CREATE TABLE int_aircraft_flight_phases AS {phases_inc_sql}")
    conn.execute(f"CREATE TABLE int_aircraft_nearest_hub AS {nearest_inc_sql}")
    fact_inc_sql = _render_dbt_sql_for_sqlite(
        DBT_MARTS_DIR / "fct_aircraft_telemetry.sql",
        is_incremental=True,
    )
    fact_rows = {row["event_hash"]: dict(row) for row in conn.execute(fact_inc_sql).fetchall()}
    assert set(fact_rows) == expected_keys
    assert fact_rows["late_arrival"]["flight_phase"] == "CLIMB"
    assert fact_rows["late_arrival"]["nearest_hub_icao"] == "WMKK"


def test_incremental_models_push_lookback_filter_before_window_functions() -> None:
    phases_sql = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql")
        .read_text(encoding="utf-8")
        .lower()
    )
    nearest_sql = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql").read_text(encoding="utf-8").lower()
    )
    fact_sql = (DBT_MARTS_DIR / "fct_aircraft_telemetry.sql").read_text(encoding="utf-8").lower()

    for sql in (phases_sql, nearest_sql, fact_sql):
        assert "materialized='incremental'" in sql
        assert "incremental_strategy='merge'" in sql
        assert "interval '15 minutes'" in sql
        assert "snapshot_ts_utc >=" in sql
        assert "snapshot_ts_utc > (" not in sql

    # Lookback predicates must appear before blocking window functions
    assert phases_sql.index("is_incremental()") < phases_sql.index("lag(altitude_m) over")
    assert nearest_sql.index("is_incremental()") < nearest_sql.index("row_number() over")


def test_metar_staging_sql_emits_unknown_instead_of_fabricating_vfr() -> None:
    """Execute actual stg_metar_observations.sql to verify missing visibility -> UNKNOWN."""
    sql = _render_dbt_sql_for_sqlite(DBT_STAGING_DIR / "stg_metar_observations.sql")

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE metar_observations (
            event_hash TEXT,
            batch_id TEXT,
            icao_id TEXT,
            obs_time_utc TEXT,
            temp_c REAL,
            wind_speed_kt REAL,
            visibility_sm REAL,
            flight_category TEXT,
            raw_metar TEXT,
            ingested_at_utc TEXT
        )
        """
    )
    rows = [
        (
            "m1",
            "b1",
            "WMKK",
            "2026-12-03 01:00:00",
            28.0,
            5.0,
            None,
            None,
            "WMKK 030100Z",
            "2026-12-03 01:05:00",
        ),
        (
            "m2",
            "b1",
            "WMKK",
            "2026-12-03 02:00:00",
            28.0,
            5.0,
            None,
            "   ",
            "WMKK 030200Z",
            "2026-12-03 02:05:00",
        ),
        (
            "m3",
            "b1",
            "WMKK",
            "2026-12-03 03:00:00",
            28.0,
            5.0,
            0.5,
            None,
            "WMKK 030300Z",
            "2026-12-03 03:05:00",
        ),
        (
            "m4",
            "b1",
            "WMKK",
            "2026-12-03 04:00:00",
            28.0,
            5.0,
            2.0,
            None,
            "WMKK 030400Z",
            "2026-12-03 04:05:00",
        ),
        (
            "m5",
            "b1",
            "WMKK",
            "2026-12-03 05:00:00",
            28.0,
            5.0,
            4.0,
            None,
            "WMKK 030500Z",
            "2026-12-03 05:05:00",
        ),
        (
            "m6",
            "b1",
            "WMKK",
            "2026-12-03 06:00:00",
            28.0,
            5.0,
            10.0,
            None,
            "WMKK 030600Z",
            "2026-12-03 06:05:00",
        ),
        (
            "m7",
            "b1",
            "WMKK",
            "2026-12-03 07:00:00",
            28.0,
            5.0,
            10.0,
            "ifr",
            "WMKK 030700Z",
            "2026-12-03 07:05:00",
        ),
    ]
    conn.executemany(
        "INSERT INTO metar_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        rows,
    )

    results = {row["event_hash"]: dict(row) for row in conn.execute(sql).fetchall()}
    assert results["m1"]["flight_category"] == "UNKNOWN"
    assert results["m2"]["flight_category"] == "UNKNOWN"
    assert results["m3"]["flight_category"] == "LIFR"
    assert results["m4"]["flight_category"] == "IFR"
    assert results["m5"]["flight_category"] == "MVFR"
    assert results["m6"]["flight_category"] == "VFR"
    assert results["m7"]["flight_category"] == "IFR"


def test_hub_congestion_sql_preserves_null_for_missing_weather() -> None:
    """Execute actual mart_hub_congestion_hourly.sql to verify missing weather -> NULL."""
    sql = _render_dbt_sql_for_sqlite(DBT_MARTS_DIR / "mart_hub_congestion_hourly.sql")

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE fct_aircraft_telemetry (
            icao24 TEXT,
            nearest_hub_icao TEXT,
            snapshot_hour_utc TEXT,
            flight_phase TEXT,
            velocity_ms REAL,
            distance_to_hub_km REAL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE fct_weather_hourly (
            airport_icao TEXT,
            obs_hour_utc TEXT,
            temp_c REAL,
            wind_speed_kt REAL,
            visibility_sm REAL,
            flight_category TEXT
        )
        """
    )
    conn.execute("CREATE TABLE dim_airports (airport_icao TEXT, airport_name TEXT)")

    conn.executemany(
        "INSERT INTO fct_aircraft_telemetry VALUES (?, ?, ?, ?, ?, ?)",
        [
            ("ac01", "WMKK", "2026-12-03 10:00:00", "DESCENT", 80.0, 12.0),
            ("ac02", "WSSS", "2026-12-03 10:00:00", "CRUISE", 210.0, 20.0),
            ("ac03", "WMKP", "2026-12-03 10:00:00", "CLIMB", 140.0, 15.0),
            ("ac04", "WMSA", "2026-12-03 10:00:00", "GROUND", 5.0, 1.0),
        ],
    )
    conn.executemany(
        "INSERT INTO fct_weather_hourly VALUES (?, ?, ?, ?, ?, ?)",
        [
            # WMKK intentionally omitted (flight-only hour with no METAR)
            ("WSSS", "2026-12-03 10:00:00", 29.0, None, None, "UNKNOWN"),
            ("WMKP", "2026-12-03 10:00:00", 27.0, 5.0, 2.0, "IFR"),
            ("WMSA", "2026-12-03 10:00:00", 30.0, 6.0, 10.0, "VFR"),
        ],
    )
    conn.executemany(
        "INSERT INTO dim_airports VALUES (?, ?)",
        [
            ("WMKK", "Kuala Lumpur Intl"),
            ("WSSS", "Singapore Changi"),
            ("WMKP", "Penang Intl"),
            ("WMSA", "Sultan Abdul Aziz Shah"),
        ],
    )

    results = {row["airport_icao"]: dict(row) for row in conn.execute(sql).fetchall()}
    assert results["WMKK"]["is_adverse_weather"] is None
    assert results["WSSS"]["is_adverse_weather"] is None
    assert results["WMKP"]["is_adverse_weather"] == 1
    assert results["WMSA"]["is_adverse_weather"] == 0


def test_marts_models_declare_merge_and_query_indexes() -> None:
    expected_configs = {
        DBT_MARTS_DIR / "fct_aircraft_telemetry.sql": (
            "{'columns': ['event_hash'], 'unique': True}",
            "{'columns': ['snapshot_ts_utc']}",
        ),
        DBT_MARTS_DIR / "fct_weather_hourly.sql": (
            "{'columns': ['weather_sk'], 'unique': True}",
            "{'columns': ['obs_hour_utc']}",
            "{'columns': ['airport_icao', 'obs_time_utc']}",
        ),
        DBT_MARTS_DIR / "dim_airports.sql": ("{'columns': ['airport_icao'], 'unique': True}",),
        DBT_MARTS_DIR / "dim_aircraft.sql": ("{'columns': ['icao24'], 'unique': True}",),
        DBT_MARTS_DIR / "mart_hub_congestion_hourly.sql": (
            "{'columns': ['obs_hour_utc', 'airport_icao']}",
        ),
    }
    for model_path, fragments in expected_configs.items():
        sql = model_path.read_text(encoding="utf-8")
        for fragment in fragments:
            assert fragment in sql, f"Missing index config {fragment} in {model_path.name}"


def test_stg_airports_sql_drives_target_hubs_from_env_var() -> None:
    """Execute actual stg_airports.sql with default and custom TARGET_HUBS env vars."""
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE airports_reference (
            airport_icao TEXT,
            airport_name TEXT,
            airport_type TEXT,
            iso_country TEXT,
            municipality TEXT,
            latitude_deg REAL,
            longitude_deg REAL,
            elevation_ft REAL,
            ingested_at_utc TEXT
        )
        """
    )
    conn.executemany(
        "INSERT INTO airports_reference VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (
                "WMKK",
                "KLIA",
                "large_airport",
                "MY",
                "Sepang",
                2.7456,
                101.7099,
                69.0,
                "2026-12-03",
            ),
            (
                "WSSS",
                "Changi",
                "large_airport",
                "SG",
                "Singapore",
                1.3644,
                103.9915,
                22.0,
                "2026-12-03",
            ),
            (
                "EGLL",
                "Heathrow",
                "large_airport",
                "GB",
                "London",
                51.47,
                -0.4543,
                83.0,
                "2026-12-03",
            ),
            (
                "LFPG",
                "CDG",
                "large_airport",
                "FR",
                "Paris",
                49.0097,
                2.5479,
                392.0,
                "2026-12-03",
            ),
        ],
    )

    default_sql = _render_dbt_sql_for_sqlite(DBT_STAGING_DIR / "stg_airports.sql")
    default_rows = {r["airport_icao"]: r["is_target_hub"] for r in conn.execute(default_sql)}
    assert default_rows == {"WMKK": 1, "WSSS": 1, "EGLL": 0, "LFPG": 0}

    eu_sql = _render_dbt_sql_for_sqlite(
        DBT_STAGING_DIR / "stg_airports.sql",
        env_vars={"TARGET_HUBS": " egll, lfpg , "},
    )
    eu_rows = {r["airport_icao"]: r["is_target_hub"] for r in conn.execute(eu_sql)}
    assert eu_rows == {"WMKK": 0, "WSSS": 0, "EGLL": 1, "LFPG": 1}


def test_task_run_dbt_build_passes_target_hubs_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from unittest.mock import MagicMock

    monkeypatch.setenv("PREFECT_HOME", str(tmp_path))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "profiles.toml"))

    from aviation_ops.config import Settings
    from aviation_ops.orchestration import flows

    custom_settings = Settings(target_hubs="egll, lfpg")
    monkeypatch.setattr(flows, "get_settings", lambda: custom_settings)

    captured: dict[str, Any] = {}

    def _fake_run(cmd: list[str], **kwargs: Any) -> MagicMock:
        captured["cmd"] = cmd
        captured["env"] = kwargs["env"]
        result = MagicMock()
        result.returncode = 0
        result.stdout = "OK"
        result.stderr = ""
        return result

    monkeypatch.setattr(flows.subprocess, "run", _fake_run)
    flows.task_run_dbt_build.fn()

    assert captured["env"]["TARGET_HUBS"] == "EGLL,LFPG"


def test_fct_weather_hourly_2h_lookback_and_dim_aircraft_tie_breaker_sql() -> None:
    """Verify 2-hour late-METAR lookback in fct_weather_hourly and tie-breaker in dim_aircraft."""
    weather_sql = (DBT_MARTS_DIR / "fct_weather_hourly.sql").read_text(encoding="utf-8").lower()
    assert "interval '2 hours'" in weather_sql
    assert "obs_hour_utc >=" in weather_sql

    # Execute actual dim_aircraft.sql with two same-timestamp pings for tie-break check
    dim_sql = _render_dbt_sql_for_sqlite(DBT_MARTS_DIR / "dim_aircraft.sql")
    conn = _create_staging_db(
        opensky_rows=[
            {
                "event_hash": "hash_a",
                "icao24": "7500a1",
                "callsign": "MAS100",
                "origin_country": "Malaysia",
                "snapshot_ts_utc": "2026-12-03 10:00:00",
            },
            {
                "event_hash": "hash_z",
                "icao24": "7500a1",
                "callsign": "MAS999",
                "origin_country": "Singapore",
                "snapshot_ts_utc": "2026-12-03 10:00:00",
            },
        ]
    )
    row = dict(conn.execute(dim_sql).fetchone())
    # event_hash DESC deterministically selects hash_z over hash_a on identical snapshot_ts_utc
    assert row["origin_country"] == "Singapore"
    assert row["latest_callsign"] == "MAS999"
