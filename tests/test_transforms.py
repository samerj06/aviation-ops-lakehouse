import math
from pathlib import Path

import pytest

DBT_INTERMEDIATE_DIR = (
    Path(__file__).resolve().parents[1] / "dbt_aviation" / "models" / "intermediate"
)


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Reference Haversine formula mirroring int_aircraft_nearest_hub.sql."""
    r_km = 6371.0
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat / 2.0) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon / 2.0) ** 2
    )
    a = min(1.0, max(0.0, a))
    return 2.0 * r_km * math.asin(math.sqrt(a))


def _classify_flight_phase(
    on_ground: bool,
    vertical_rate_ms: float | None,
    altitude_m: float | None = None,
    prev_altitude_m: float | None = None,
) -> str:
    """Reference flight-phase rule mirroring int_aircraft_flight_phases.sql."""
    if on_ground:
        return "GROUND"
    if vertical_rate_ms is not None:
        if vertical_rate_ms > 1.5:
            return "CLIMB"
        if vertical_rate_ms < -1.5:
            return "DESCENT"
        return "CRUISE"
    if altitude_m is not None and prev_altitude_m is not None:
        delta = altitude_m - prev_altitude_m
        if delta > 30:
            return "CLIMB"
        if delta < -30:
            return "DESCENT"
    return "CRUISE"


def test_haversine_klia_to_changi_distance_and_invariants() -> None:
    # WMKK (KLIA) -> WSSS (Singapore Changi) is ~297 km great-circle distance
    wmkk = (2.7456, 101.7099)
    wsss = (1.3644, 103.9915)

    d_ab = _haversine_km(*wmkk, *wsss)
    d_ba = _haversine_km(*wsss, *wmkk)

    assert 290.0 <= d_ab <= 305.0
    assert d_ab == pytest.approx(d_ba, rel=1e-9)
    assert _haversine_km(*wmkk, *wmkk) == 0.0


@pytest.mark.parametrize(
    ("on_ground", "vrate", "alt", "prev_alt", "expected"),
    [
        (True, 5.0, 10.0, 0.0, "GROUND"),
        (False, 1.51, 3000.0, 2900.0, "CLIMB"),
        (False, -1.51, 3000.0, 3100.0, "DESCENT"),
        (False, 1.5, 10000.0, 10000.0, "CRUISE"),
        (False, -1.5, 10000.0, 10000.0, "CRUISE"),
        (False, 0.0, 10000.0, 10000.0, "CRUISE"),
        (False, None, 3200.0, 3100.0, "CLIMB"),
        (False, None, 2900.0, 3100.0, "DESCENT"),
        (False, None, 5000.0, None, "CRUISE"),
    ],
)
def test_flight_phase_classification_edge_cases(
    on_ground: bool,
    vrate: float | None,
    alt: float | None,
    prev_alt: float | None,
    expected: str,
) -> None:
    assert _classify_flight_phase(on_ground, vrate, alt, prev_alt) == expected


def test_dbt_intermediate_models_contain_canonical_sql_logic() -> None:
    phases_sql = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql")
        .read_text(encoding="utf-8")
        .lower()
    )
    nearest_sql = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql").read_text(encoding="utf-8").lower()
    )

    assert "lag(altitude_m) over" in phases_sql
    assert "vertical_rate_ms > 1.5" in phases_sql
    assert "vertical_rate_ms < -1.5" in phases_sql
    assert "6371.0" in nearest_sql
    assert "row_number() over" in nearest_sql


def test_incremental_models_push_lookback_filter_before_window_functions() -> None:
    marts_dir = DBT_INTERMEDIATE_DIR.parent / "marts"
    phases_sql = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql")
        .read_text(encoding="utf-8")
        .lower()
    )
    nearest_sql = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql").read_text(encoding="utf-8").lower()
    )
    fact_sql = (marts_dir / "fct_aircraft_telemetry.sql").read_text(encoding="utf-8").lower()

    for sql in (phases_sql, nearest_sql, fact_sql):
        assert "materialized='incremental'" in sql
        assert "incremental_strategy='merge'" in sql
        assert "interval '15 minutes'" in sql
        assert "snapshot_ts_utc >=" in sql
        assert "snapshot_ts_utc > (" not in sql

    # Lookback predicates must appear before blocking window functions
    assert phases_sql.index("is_incremental()") < phases_sql.index("lag(altitude_m) over")
    assert nearest_sql.index("is_incremental()") < nearest_sql.index("row_number() over")
