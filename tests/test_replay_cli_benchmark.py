import importlib.util
import json
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import polars as pl
import pytest

from aviation_ops import cli
from aviation_ops.config import Settings
from aviation_ops.storage import MinIOStorage

REPO_ROOT = Path(__file__).resolve().parents[1]
SQUALL_DIR = REPO_ROOT / "data" / "recorded_squall"


class _MemoryReplaySink:
    def __init__(self) -> None:
        self.batches: list[dict[str, Any]] = []
        self.references: dict[str, pl.DataFrame] = {}

    def emit_batch(
        self,
        source: str,
        valid_rows: list[dict[str, Any]],
        quarantined_rows: list[dict[str, Any]],
        *,
        schema: Mapping[str, pl.DataType],
        batch_id: str,
        partition_ts_utc: datetime,
        file_prefix: str,
    ) -> str | None:
        df = pl.DataFrame(valid_rows, schema=dict(schema))
        self.batches.append(
            {
                "source": source,
                "df": df,
                "quarantined": quarantined_rows,
                "batch_id": batch_id,
                "partition_ts_utc": partition_ts_utc,
            }
        )
        part = partition_ts_utc.strftime("year=%Y/month=%m/day=%d")
        return f"bronze/{source}/{part}/{file_prefix}_{batch_id}.parquet"

    def emit_reference_dataframe(self, df: pl.DataFrame, *, key: str) -> str:
        self.references[key] = df
        return key


def _load_benchmark_module() -> ModuleType:
    bench_path = REPO_ROOT / "scripts" / "benchmark_pipeline.py"
    spec = importlib.util.spec_from_file_location("benchmark_pipeline_under_test", bench_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_recorded_squall_dataset_replays_6_hours_offline(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("PREFECT_HOME", str(tmp_path))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "profiles.toml"))
    from aviation_ops.orchestration.flows import replay_recorded_directory

    sink = _MemoryReplaySink()
    result = replay_recorded_directory(
        SQUALL_DIR,
        settings=Settings(_env_file=None),
        sink=sink,
    )

    assert result["airports_key"] == "bronze/airports/airports_reference.parquet"
    assert len(result["opensky_keys"]) == 6
    assert len(result["metar_keys"]) == 6

    airports_df = sink.references["bronze/airports/airports_reference.parquet"]
    assert airports_df.height >= 15
    assert {"WMKK", "WSSS", "WMKP", "WMSA"}.issubset(set(airports_df["airport_icao"].to_list()))

    os_batches = [b for b in sink.batches if b["source"] == "opensky"]
    wx_batches = [b for b in sink.batches if b["source"] == "metar"]
    assert sum(b["df"].height for b in os_batches) == 120
    assert sum(len(b["quarantined"]) for b in os_batches) == 12
    assert sum(b["df"].height for b in wx_batches) == 24
    assert sum(len(b["quarantined"]) for b in wx_batches) == 6

    # Confirm squall lifecycle spans VFR -> MVFR -> IFR -> LIFR and emergency squawk 7700 exists
    all_categories = {
        cat
        for b in wx_batches
        for cat in b["df"]["flight_category"].to_list()
    }
    assert {"VFR", "MVFR", "IFR", "LIFR"}.issubset(all_categories)
    all_squawks = {
        sq
        for b in os_batches
        for sq in b["df"]["squawk"].to_list()
        if sq is not None
    }
    assert "7700" in all_squawks


def test_pipeline_replay_dir_mode_bypasses_live_apis_and_runs_full_refresh(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("PREFECT_HOME", str(tmp_path))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "profiles.toml"))
    from aviation_ops.orchestration import flows

    monkeypatch.setattr(flows, "MinIOStorage", lambda _cfg: MagicMock())
    live_os_mock = MagicMock()
    live_wx_mock = MagicMock()
    monkeypatch.setattr(flows, "task_ingest_opensky", live_os_mock)
    monkeypatch.setattr(flows, "task_ingest_metar", live_wx_mock)

    monkeypatch.setattr(
        flows,
        "task_replay_recorded_bundle",
        lambda _dir: {
            "airports_key": "bronze/airports/airports_reference.parquet",
            "opensky_keys": ["bronze/opensky/states_1.parquet", "bronze/opensky/states_2.parquet"],
            "metar_keys": ["bronze/metar/metar_1.parquet", "bronze/metar/metar_2.parquet"],
        },
    )

    captured_load: dict[str, Any] = {}
    dbt_full_refresh: list[bool] = []
    monkeypatch.setattr(
        flows,
        "task_load_bronze_to_postgres",
        lambda **kw: captured_load.update(kw) or {"opensky_states": {"rows_inserted": 40}},
    )
    monkeypatch.setattr(flows, "task_run_dbt_source_freshness", lambda: True)
    monkeypatch.setattr(
        flows,
        "task_run_dbt_build",
        lambda *, full_refresh=False: dbt_full_refresh.append(full_refresh),
    )

    res = flows.aviation_ops_pipeline.fn(replay_dir=SQUALL_DIR)
    live_os_mock.submit.assert_not_called()
    live_wx_mock.submit.assert_not_called()
    assert res["mode"] == "replay"
    assert len(captured_load["opensky_keys"]) == 2
    assert len(captured_load["metar_keys"]) == 2
    assert dbt_full_refresh == [True]


def test_quarantine_inspect_cli_summarizes_sources_and_reasons(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake_storage = MagicMock(spec=MinIOStorage)
    fake_storage.list_keys.return_value = [
        "quarantine/opensky/year=2026/month=12/day=05/batch_os1.jsonl",
        "quarantine/metar/year=2026/month=12/day=04/batch_wx1.jsonl",
    ]
    payloads = {
        "quarantine/opensky/year=2026/month=12/day=05/batch_os1.jsonl": "\n".join(
            [
                json.dumps(
                    {
                        "batch_id": "os1",
                        "rejected_at_utc": "2026-12-05T08:00:00+00:00",
                        "error_reason": "baro_altitude: Input should be >= -500",
                        "raw_payload": {"icao24": "bad001"},
                    }
                ),
                json.dumps(
                    {
                        "batch_id": "os1",
                        "rejected_at_utc": "2026-12-05T08:00:00+00:00",
                        "error_reason": "icao24: icao24 must be a non-empty string",
                        "raw_payload": {"icao24": ""},
                    }
                ),
            ]
        ),
        "quarantine/metar/year=2026/month=12/day=04/batch_wx1.jsonl": json.dumps(
            {
                "batch_id": "wx1",
                "rejected_at_utc": "2026-12-04T09:00:00+00:00",
                "error_reason": "temp_c: Input should be <= 65",
                "raw_payload": {"icaoId": "WMKK", "temp": 99.0},
            }
        ),
    }
    fake_storage.read_text.side_effect = lambda key: payloads[key]
    monkeypatch.setattr(cli, "MinIOStorage", lambda _cfg: fake_storage)

    exit_code = cli.main(["quarantine", "inspect", "--json"])
    assert exit_code == 0
    report = json.loads(capsys.readouterr().out)
    assert report["files_scanned"] == 2
    assert report["total_quarantined_records"] == 3
    assert report["counts_by_source"] == {"opensky": 2, "metar": 1}

    # Verify --date filter restricts to 2026-12-05 only
    exit_code_filtered = cli.main(["quarantine", "inspect", "--date", "2026-12-05", "--json"])
    assert exit_code_filtered == 0
    filtered = json.loads(capsys.readouterr().out)
    assert filtered["files_scanned"] == 1
    assert filtered["total_quarantined_records"] == 2


def test_benchmark_harness_executes_offline_scales_cleanly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("PREFECT_HOME", str(tmp_path))
    monkeypatch.setenv("PREFECT_PROFILES_PATH", str(tmp_path / "profiles.toml"))
    bench = _load_benchmark_module()

    json_out = tmp_path / "bench_results.json"
    rc = bench.main(
        [
            "--scales",
            "200,500",
            "--offline",
            "--query-iterations",
            "5",
            "--json-out",
            str(json_out),
        ]
    )
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "| Batch Scale |" in stdout
    results = json.loads(json_out.read_text(encoding="utf-8"))
    assert [r["rows"] for r in results] == [200, 500]
    assert results[0]["valid_rows"] == 198
    assert results[0]["quarantined_rows"] == 2
    assert results[1]["ingest_rows_per_sec"] > 0
