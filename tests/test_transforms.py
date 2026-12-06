from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import jinja2
import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_MODELS_DIR = REPO_ROOT / "dbt_aviation" / "models"
DBT_STAGING_DIR = DBT_MODELS_DIR / "staging"
DBT_INTERMEDIATE_DIR = DBT_MODELS_DIR / "intermediate"
DBT_MARTS_DIR = DBT_MODELS_DIR / "marts"


def _render_dbt_sql_jinja(
    sql_path: Path,
    *,
    is_incremental: bool = False,
    this_table: str = "existing_target",
    env_vars: dict[str, str] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Compile dbt Jinja SQL offline and capture model config kwargs."""
    raw_sql = sql_path.read_text(encoding="utf-8")
    env_map = env_vars or {}
    captured_config: dict[str, Any] = {}

    def _config(**kwargs: Any) -> str:
        captured_config.update(kwargs)
        return ""

    def _env_var(name: str, default: str | None = None) -> str:
        if name in env_map:
            return env_map[name]
        if default is not None:
            return default
        raise KeyError(name)

    rendered = jinja2.Template(raw_sql).render(
        config=_config,
        is_incremental=lambda: is_incremental,
        ref=lambda name: f"dbt_ref_{name}",
        source=lambda schema, table: f"{schema}.{table}",
        env_var=_env_var,
        this=this_table,
    )
    return rendered, captured_config


def test_partitioned_incremental_models_push_lookback_and_declare_composite_keys() -> None:
    partitioned_models = (
        DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql",
        DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql",
        DBT_MARTS_DIR / "fct_aircraft_telemetry.sql",
    )
    for model_path in partitioned_models:
        inc_sql, cfg = _render_dbt_sql_jinja(model_path, is_incremental=True)
        lower_sql = inc_sql.lower()

        assert cfg["materialized"] == "incremental"
        assert cfg["incremental_strategy"] == "merge"
        assert cfg["unique_key"] == ["event_hash", "snapshot_ts_utc"]
        assert cfg["partition_by_column"] == "snapshot_ts_utc"
        assert "ensure_model_partitions" in cfg["pre_hook"]
        assert "ensure_model_partitions" in cfg["post_hook"]
        assert "interval '15 minutes'" in lower_sql
        assert "snapshot_ts_utc >=" in lower_sql
        assert "snapshot_ts_utc > (" not in lower_sql

    phases_raw = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_flight_phases.sql")
        .read_text(encoding="utf-8")
        .lower()
    )
    nearest_raw = (
        (DBT_INTERMEDIATE_DIR / "int_aircraft_nearest_hub.sql").read_text(encoding="utf-8").lower()
    )
    assert phases_raw.index("is_incremental()") < phases_raw.index("lag(altitude_m) over")
    assert nearest_raw.index("is_incremental()") < nearest_raw.index("row_number() over")

    telemetry_sql, _ = _render_dbt_sql_jinja(
        DBT_MARTS_DIR / "fct_aircraft_telemetry.sql",
        is_incremental=True,
    )
    assert "fp.snapshot_ts_utc = nh.snapshot_ts_utc" in telemetry_sql.lower()


def test_dim_aircraft_and_hub_congestion_are_constant_time_merge_incrementals() -> None:
    dim_inc_sql, dim_cfg = _render_dbt_sql_jinja(
        DBT_MARTS_DIR / "dim_aircraft.sql",
        is_incremental=True,
    )
    dim_lower = dim_inc_sql.lower()
    assert dim_cfg["materialized"] == "incremental"
    assert dim_cfg["unique_key"] == "icao24"
    assert dim_cfg["incremental_strategy"] == "merge"
    assert "interval '15 minutes'" in dim_lower
    assert "least(existing.first_seen_utc, incoming.first_seen_utc)" in dim_lower
    assert "greatest(existing.last_seen_utc, incoming.last_seen_utc)" in dim_lower
    assert "coalesce(incoming.callsign, existing.latest_callsign)" in dim_lower
    assert "order by snapshot_ts_utc desc, event_hash desc" in dim_lower

    cong_inc_sql, cong_cfg = _render_dbt_sql_jinja(
        DBT_MARTS_DIR / "mart_hub_congestion_hourly.sql",
        is_incremental=True,
    )
    cong_lower = cong_inc_sql.lower()
    assert cong_cfg["materialized"] == "incremental"
    assert cong_cfg["unique_key"] == ["airport_icao", "obs_hour_utc"]
    assert cong_cfg["incremental_strategy"] == "merge"
    assert "interval '3 hours'" in cong_lower
    assert "snapshot_ts_utc >=" in cong_lower
    assert "obs_hour_utc >=" in cong_lower


def test_fct_weather_hourly_2h_lookback_and_metar_unknown_fallback() -> None:
    weather_sql, weather_cfg = _render_dbt_sql_jinja(
        DBT_MARTS_DIR / "fct_weather_hourly.sql",
        is_incremental=True,
    )
    assert weather_cfg["materialized"] == "incremental"
    assert weather_cfg["unique_key"] == "weather_sk"
    assert "interval '2 hours'" in weather_sql.lower()
    assert "obs_hour_utc >=" in weather_sql.lower()

    metar_sql, _ = _render_dbt_sql_jinja(DBT_STAGING_DIR / "stg_metar_observations.sql")
    assert "when visibility_sm is null then 'unknown'" in metar_sql.lower()


def test_marts_models_declare_merge_and_query_indexes() -> None:
    expected_configs = {
        DBT_MARTS_DIR / "fct_aircraft_telemetry.sql": (
            "{'columns': ['event_hash', 'snapshot_ts_utc'], 'unique': True}",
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
            "{'columns': ['airport_icao', 'obs_hour_utc'], 'unique': True}",
            "{'columns': ['obs_hour_utc', 'airport_icao']}",
        ),
    }
    for model_path, fragments in expected_configs.items():
        sql_text = model_path.read_text(encoding="utf-8")
        for fragment in fragments:
            assert fragment in sql_text, f"Missing index config {fragment} in {model_path.name}"


def test_stg_airports_sql_drives_target_hubs_from_env_var() -> None:
    default_sql, _ = _render_dbt_sql_jinja(DBT_STAGING_DIR / "stg_airports.sql")
    for hub in ("'WMKK'", "'WSSS'", "'WMKP'", "'WMSA'"):
        assert hub in default_sql

    eu_sql, _ = _render_dbt_sql_jinja(
        DBT_STAGING_DIR / "stg_airports.sql",
        env_vars={"TARGET_HUBS": " egll, lfpg , "},
    )
    assert "'EGLL'" in eu_sql
    assert "'LFPG'" in eu_sql
    assert "'WMKK'" not in eu_sql

    empty_sql, _ = _render_dbt_sql_jinja(
        DBT_STAGING_DIR / "stg_airports.sql",
        env_vars={"TARGET_HUBS": "   ,  "},
    )
    assert "false as is_target_hub" in empty_sql.lower()


def test_dbt_schema_files_register_postgres_unit_tests_including_incremental_marts() -> None:
    staging_yml = yaml.safe_load((DBT_STAGING_DIR / "schema.yml").read_text(encoding="utf-8"))
    inter_yml = yaml.safe_load((DBT_INTERMEDIATE_DIR / "schema.yml").read_text(encoding="utf-8"))
    marts_yml = yaml.safe_load((DBT_MARTS_DIR / "schema.yml").read_text(encoding="utf-8"))

    unit_test_names = {
        ut["name"]
        for doc in (staging_yml, inter_yml, marts_yml)
        for ut in doc.get("unit_tests", [])
    }
    expected_unit_tests = {
        "test_metar_missing_visibility_emits_unknown_sql",
        "test_flight_phase_classification_sql",
        "test_flight_phase_incremental_lookback_sql",
        "test_nearest_hub_haversine_sql",
        "test_hub_congestion_missing_weather_is_null_sql",
        "test_dim_aircraft_incremental_merge_sql",
        "test_hub_congestion_incremental_3h_window_sql",
    }
    assert expected_unit_tests.issubset(unit_test_names)


def test_task_run_dbt_build_passes_target_hubs_env(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("PREFECT_HOME", str(tmp_path))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "profiles.toml"))

    from aviation_ops.config import Settings
    from aviation_ops.orchestration import flows

    custom_settings = Settings(_env_file=None, target_hubs="egll, lfpg")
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
