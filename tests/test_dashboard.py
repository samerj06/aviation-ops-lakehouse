import importlib.util
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType
from unittest.mock import MagicMock

import polars as pl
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

    # First 105 rows have None for nullable columns; row 106 introduces string & float values.
    # Without infer_schema_length=None, Polars raises ComputeError after inferring Null on 1..100.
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


def test_count_adverse_hubs_sorts_by_obs_hour_and_ignores_null_flight_only_hours() -> None:
    app = _load_dashboard_module()

    # Deliberately out-of-order timestamps + trailing flight-only NULL hour for WMKK
    df = pl.DataFrame(
        {
            "airport_icao": ["WMKK", "WMKK", "WMKK", "WSSS", "WSSS", "WMKP"],
            "obs_hour_utc": [
                datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc),  # flight-only NULL
                datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc),  # active storm (latest METAR)
                datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc),  # older benign hour
                datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc),  # older storm
                datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc),  # newer benign hour
                datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc),  # only NULL weather
            ],
            "is_adverse_weather": [None, True, False, True, False, None],
        }
    )

    # WMKK latest observed weather = True (11:00); WSSS = False (11:00); WMKP = None
    assert app._count_adverse_hubs(df) == 1

    # All-null and empty DataFrames return 0 cleanly without Polars dtype errors
    all_null_df = pl.DataFrame(
        {
            "airport_icao": ["WMKK"],
            "obs_hour_utc": [datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)],
            "is_adverse_weather": [None],
        }
    )
    assert app._count_adverse_hubs(all_null_df) == 0
    assert app._count_adverse_hubs(pl.DataFrame()) == 0


def test_dashboard_main_catches_psycopg_error_and_stops_gracefully(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = _load_dashboard_module()

    fake_st = MagicMock()
    fake_st.sidebar.__enter__.return_value = fake_st.sidebar
    fake_st.button.return_value = False
    monkeypatch.setattr(app, "st", fake_st)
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
