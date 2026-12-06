import importlib.util
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock

import polars
import psycopg
import pytest


def _load_dashboard_module() -> ModuleType:
    app_path = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
    spec = importlib.util.spec_from_file_location("dashboard_app_under_test", app_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_query_polars_handles_nullable_values_past_row_100(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = _load_dashboard_module()

    rows = [(f"id_{i}", None, None) for i in range(105)]
    rows.append(("id_105", "MAS370", 85.4))

    desc = [MagicMock(), MagicMock(), MagicMock()]
    desc[0].name = "telemetry_sk"
    desc[1].name = "callsign"
    desc[2].name = "avg_approach_speed_ms"

    fake_cur = MagicMock()
    fake_cur.__enter__.return_value = fake_cur
    fake_cur.description = desc
    fake_cur.fetchall.return_value = rows

    fake_conn = MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    fake_conn.cursor.return_value = fake_cur

    monkeypatch.setattr(app.psycopg, "connect", lambda _dsn: fake_conn)

    df = app._query_polars("SELECT telemetry_sk, callsign, avg_approach_speed_ms FROM marts.test")
    assert df.height == 106
    assert df["callsign"][-1] == "MAS370"
    assert df["avg_approach_speed_ms"][-1] == pytest.approx(85.4)


def test_load_latest_telemetry_applies_24h_partition_pruning_predicate() -> None:
    app = _load_dashboard_module()
    assert "snapshot_ts_utc >= now() - interval '24 hours'" in app.LATEST_TELEMETRY_PRUNED_SQL


def test_summarize_sla_kpis_computes_quarantine_rate_and_alert_counts() -> None:
    app = _load_dashboard_module()
    empty_kpis = app._summarize_sla_kpis(polars.DataFrame())
    assert empty_kpis["alerts_24h"] == 0
    assert empty_kpis["quarantine_pct_24h"] == "0.00%"

    sla_df = polars.DataFrame(
        {
            "component": ["pipeline", "opensky", "metar", "loader"],
            "rows_valid": [0, 90, 8, 0],
            "rows_quarantined": [0, 2, 0, 0],
            "copy_rows_per_sec": [None, None, None, 125000.0],
            "dbt_build_ms": [1450.0, None, None, None],
            "alert_triggered": [False, True, False, False],
        }
    )
    kpis = app._summarize_sla_kpis(sla_df)
    assert kpis["latest_dbt_ms"] == "1,450 ms"
    assert kpis["latest_copy_rps"] == "125,000 rows/s"
    assert kpis["quarantine_pct_24h"] == "2.00%"
    assert kpis["alerts_24h"] == 1


def test_count_adverse_hubs_sorts_by_obs_hour_and_ignores_null_flight_only_hours() -> None:
    app = _load_dashboard_module()

    df = polars.DataFrame(
        {
            "airport_icao": ["WMKK", "WMKK", "WMKK", "WSSS", "WSSS", "WMKP"],
            "obs_hour_utc": [
                datetime(2026, 12, 3, 12, 0, tzinfo=UTC),
                datetime(2026, 12, 3, 11, 0, tzinfo=UTC),
                datetime(2026, 12, 3, 10, 0, tzinfo=UTC),
                datetime(2026, 12, 3, 10, 0, tzinfo=UTC),
                datetime(2026, 12, 3, 11, 0, tzinfo=UTC),
                datetime(2026, 12, 3, 11, 0, tzinfo=UTC),
            ],
            "is_adverse_weather": [None, True, False, True, False, None],
        }
    )

    assert app._count_adverse_hubs(df) == 1

    all_null_df = polars.DataFrame(
        {
            "airport_icao": ["WMKK"],
            "obs_hour_utc": [datetime(2026, 12, 3, 12, 0, tzinfo=UTC)],
            "is_adverse_weather": [None],
        }
    )
    assert app._count_adverse_hubs(all_null_df) == 0
    assert app._count_adverse_hubs(polars.DataFrame()) == 0


def test_dashboard_main_catches_psycopg_error_and_stops_gracefully(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = _load_dashboard_module()

    fake_st = MagicMock()
    fake_st.sidebar.__enter__.return_value = fake_st.sidebar
    fake_st.button.return_value = False
    monkeypatch.setattr(app, "streamlit", fake_st)
    monkeypatch.setattr(
        app,
        "load_latest_telemetry",
        MagicMock(side_effect=psycopg.OperationalError("connection refused")),
    )

    app.main()

    fake_st.error.assert_called_once()
    assert "connection refused" in fake_st.error.call_args.args[0]
    fake_st.stop.assert_called_once()


def test_pyproject_pins_streamlit_and_plotly_minimum_versions() -> None:
    pyproject_text = (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text(
        encoding="utf-8"
    )
    assert '"streamlit>=1.50"' in pyproject_text
    assert '"plotly>=5.24"' in pyproject_text
