from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from aviation_ops.config import Settings


class _FakeState:
    def __init__(self, *, value: Any = None, error: Exception | None = None) -> None:
        self._value = value
        self._error = error

    def is_completed(self) -> bool:
        return self._error is None

    def result(self, raise_on_failure: bool = True) -> Any:
        if self._error is not None:
            if raise_on_failure:
                raise self._error
            return self._error
        return self._value


class _FakeFuture:
    def __init__(self, state: _FakeState) -> None:
        self.state = state
        self.waited = False

    def wait(self) -> None:
        self.waited = True


def _import_flows(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    monkeypatch.setenv("PREFECT_HOME", str(tmp_path))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "profiles.toml"))
    from aviation_ops.orchestration import flows

    return flows


def test_task_retry_policies_prevent_amplification_and_deterministic_dbt_retries(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    flows = _import_flows(monkeypatch, tmp_path)

    assert flows.task_ingest_airports.retries == 0
    assert flows.task_ingest_opensky.retries == 0
    assert flows.task_ingest_metar.retries == 0
    assert flows.task_run_dbt_source_freshness.retries == 0
    assert flows.task_run_dbt_build.retries == 0
    assert flows.task_load_bronze_to_postgres.retries == 2


def test_settings_resolved_dbt_project_dir_supports_override_and_validates(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    flows = _import_flows(monkeypatch, tmp_path)

    custom_dir = tmp_path / "custom_dbt"
    custom_dir.mkdir()
    settings = Settings(_env_file=None, dbt_project_dir=custom_dir)
    assert settings.resolved_dbt_project_dir == custom_dir.resolve()

    missing_dir = tmp_path / "does_not_exist"
    monkeypatch.setattr(
        flows,
        "get_settings",
        lambda: Settings(_env_file=None, dbt_project_dir=missing_dir),
    )
    with pytest.raises(FileNotFoundError, match="DBT_PROJECT_DIR"):
        flows.task_run_dbt_build.fn()


def test_pipeline_isolates_opensky_failure_and_dispatches_stale_freshness_alert(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    flows = _import_flows(monkeypatch, tmp_path)

    fake_storage = MagicMock()
    fake_storage.list_keys.return_value = ["bronze/airports/airports_reference.parquet"]
    monkeypatch.setattr(flows, "MinIOStorage", lambda _cfg: fake_storage)
    monkeypatch.setattr(flows, "_has_airports_in_postgres", lambda _cfg: True)
    monkeypatch.setattr(flows, "record_run_metric", lambda **_kw: False)

    opensky_future = _FakeFuture(_FakeState(error=RuntimeError("HTTP 429 rate limited")))
    metar_future = _FakeFuture(_FakeState(value="bronze/metar/year=2026/metar_1.parquet"))

    fake_opensky_task = MagicMock()
    fake_opensky_task.submit.return_value = opensky_future
    fake_metar_task = MagicMock()
    fake_metar_task.submit.return_value = metar_future
    monkeypatch.setattr(flows, "task_ingest_opensky", fake_opensky_task)
    monkeypatch.setattr(flows, "task_ingest_metar", fake_metar_task)

    captured_load: dict[str, Any] = {}
    dispatched_alerts: list[str] = []

    def _fake_load(**kwargs: Any) -> dict[str, dict[str, int]]:
        captured_load.update(kwargs)
        return {"metar_observations": {"rows_read": 4, "rows_inserted": 4}}

    dbt_calls: list[str] = []
    monkeypatch.setattr(flows, "task_load_bronze_to_postgres", _fake_load)
    monkeypatch.setattr(
        flows,
        "task_run_dbt_source_freshness",
        lambda: (dbt_calls.append("freshness") is not None and False),
    )
    monkeypatch.setattr(
        flows,
        "task_run_dbt_build",
        lambda: dbt_calls.append("build"),
    )
    monkeypatch.setattr(
        flows,
        "dispatch_alert",
        lambda *, alert_type, **_kw: dispatched_alerts.append(alert_type) or True,
    )

    result = flows.aviation_ops_pipeline.fn(refresh_airports=False)

    assert opensky_future.waited is True
    assert metar_future.waited is True
    assert captured_load == {
        "opensky_key": None,
        "metar_key": "bronze/metar/year=2026/metar_1.parquet",
        "airports_key": None,
    }
    assert dbt_calls == ["freshness", "build"]
    assert dispatched_alerts == ["stale_dbt_source_freshness"]
    assert result["source_freshness_ok"] is False
    assert result["dbt_build_ms"] >= 0.0
    assert "opensky" in result["errors"]
    assert "metar" not in result["errors"]


def test_pipeline_reloads_existing_airports_when_postgres_table_is_empty(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    flows = _import_flows(monkeypatch, tmp_path)

    fake_storage = MagicMock()
    fake_storage.list_keys.return_value = ["bronze/airports/airports_reference.parquet"]
    monkeypatch.setattr(flows, "MinIOStorage", lambda _cfg: fake_storage)
    monkeypatch.setattr(flows, "_has_airports_in_postgres", lambda _cfg: False)
    monkeypatch.setattr(flows, "record_run_metric", lambda **_kw: False)

    airports_ingest_mock = MagicMock()
    monkeypatch.setattr(flows, "task_ingest_airports", airports_ingest_mock)

    fake_opensky_task = MagicMock()
    fake_opensky_task.submit.return_value = _FakeFuture(
        _FakeState(value="bronze/opensky/states_1.parquet")
    )
    fake_metar_task = MagicMock()
    fake_metar_task.submit.return_value = _FakeFuture(
        _FakeState(value="bronze/metar/metar_1.parquet")
    )
    monkeypatch.setattr(flows, "task_ingest_opensky", fake_opensky_task)
    monkeypatch.setattr(flows, "task_ingest_metar", fake_metar_task)

    captured_load: dict[str, Any] = {}
    monkeypatch.setattr(
        flows,
        "task_load_bronze_to_postgres",
        lambda **kwargs: captured_load.update(kwargs) or {},
    )
    monkeypatch.setattr(flows, "task_run_dbt_source_freshness", lambda: True)
    monkeypatch.setattr(flows, "task_run_dbt_build", lambda: None)

    result = flows.aviation_ops_pipeline.fn(refresh_airports=False)

    airports_ingest_mock.assert_not_called()
    assert captured_load["airports_key"] == "bronze/airports/airports_reference.parquet"
    assert result["airports_key"] == "bronze/airports/airports_reference.parquet"


def test_pipeline_raises_when_both_opensky_and_metar_fail(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    flows = _import_flows(monkeypatch, tmp_path)

    fake_storage = MagicMock()
    fake_storage.list_keys.return_value = ["bronze/airports/airports_reference.parquet"]
    monkeypatch.setattr(flows, "MinIOStorage", lambda _cfg: fake_storage)
    monkeypatch.setattr(flows, "_has_airports_in_postgres", lambda _cfg: True)
    monkeypatch.setattr(flows, "record_run_metric", lambda **_kw: False)

    fake_opensky_task = MagicMock()
    fake_opensky_task.submit.return_value = _FakeFuture(_FakeState(error=RuntimeError("429")))
    fake_metar_task = MagicMock()
    fake_metar_task.submit.return_value = _FakeFuture(_FakeState(error=RuntimeError("503")))
    monkeypatch.setattr(flows, "task_ingest_opensky", fake_opensky_task)
    monkeypatch.setattr(flows, "task_ingest_metar", fake_metar_task)

    loader_mock = MagicMock()
    dbt_mock = MagicMock()
    monkeypatch.setattr(flows, "task_load_bronze_to_postgres", loader_mock)
    monkeypatch.setattr(flows, "task_run_dbt_build", dbt_mock)

    with pytest.raises(RuntimeError, match="Both live ingestion sources failed"):
        flows.aviation_ops_pipeline.fn(refresh_airports=False)

    loader_mock.assert_not_called()
    dbt_mock.assert_not_called()
