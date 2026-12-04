import io
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock

import polars as pl
import pytest

from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import (
    AIRPORTS_COLUMNS,
    DDL_STATEMENTS,
    OPENSKY_COLUMNS,
    _build_conflict_clause,
    _load_keys_into_table,
)


class _FakeBody:
    def __init__(self, payload: bytes, *, raise_on_read: bool = False) -> None:
        self._payload = payload
        self._raise_on_read = raise_on_read
        self.closed = False

    def read(self) -> bytes:
        if self._raise_on_read:
            raise OSError("simulated stream failure")
        return self._payload

    def close(self) -> None:
        self.closed = True


class _FakeCopy:
    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> "_FakeCopy":
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def write_row(self, row: tuple[Any, ...]) -> None:
        self.rows.append(row)


class _FakeCursor:
    def __init__(self, loaded_keys: set[str], executed: list[tuple[str, Any]]) -> None:
        self._loaded_keys = loaded_keys
        self._executed = executed
        self._last_results: list[tuple[Any, ...]] = []
        self.rowcount = 0
        self.copies: list[_FakeCopy] = []

    def __enter__(self) -> "_FakeCursor":
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self._executed.append((sql, params))
        if "SELECT s3_key FROM raw._loaded_files" in sql:
            candidate_keys = params[0]
            self._last_results = [(k,) for k in candidate_keys if k in self._loaded_keys]
            self.rowcount = len(self._last_results)
        elif sql.startswith("INSERT INTO raw._loaded_files"):
            self._loaded_keys.add(params[0])
            self.rowcount = 1
        elif sql.startswith("INSERT INTO raw."):
            self.rowcount = len(self.copies[-1].rows) if self.copies else 0
        else:
            self.rowcount = 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._last_results

    def copy(self, sql: str) -> _FakeCopy:
        self._executed.append((sql, None))
        fake_copy = _FakeCopy()
        self.copies.append(fake_copy)
        return fake_copy


class _FakeConn:
    def __init__(self, loaded_keys: set[str] | None = None) -> None:
        self.loaded_keys: set[str] = set(loaded_keys or set())
        self.executed: list[tuple[str, Any]] = []
        self.transaction_count = 0

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self.loaded_keys, self.executed)

    @contextmanager
    def transaction(self):
        self.transaction_count += 1
        yield


def test_storage_write_parquet_streams_bytesio_without_getvalue_copy() -> None:
    storage = object.__new__(MinIOStorage)
    storage.bucket = "aviation-lake"
    storage.client = MagicMock()

    df = pl.DataFrame({"airport_icao": ["WMKK", "WSSS"], "elevation_ft": [69.0, 22.0]})
    storage.write_parquet(df, "bronze/airports/test.parquet")

    storage.client.put_object.assert_called_once()
    kwargs = storage.client.put_object.call_args.kwargs
    assert kwargs["Bucket"] == "aviation-lake"
    assert kwargs["Key"] == "bronze/airports/test.parquet"
    assert isinstance(kwargs["Body"], io.BytesIO)
    assert kwargs["Body"].tell() == 0

    roundtrip = pl.read_parquet(kwargs["Body"])
    assert roundtrip.equals(df)


def test_storage_read_parquet_closes_response_body_on_success_and_error() -> None:
    storage = object.__new__(MinIOStorage)
    storage.bucket = "aviation-lake"
    storage.client = MagicMock()

    df = pl.DataFrame({"icao24": ["7500a1"], "altitude_m": [3500.0]})
    buf = io.BytesIO()
    df.write_parquet(buf)

    ok_body = _FakeBody(buf.getvalue())
    storage.client.get_object.return_value = {"Body": ok_body}
    result = storage.read_parquet("bronze/opensky/sample.parquet")
    assert result.equals(df)
    assert ok_body.closed is True

    err_body = _FakeBody(b"", raise_on_read=True)
    storage.client.get_object.return_value = {"Body": err_body}
    with pytest.raises(OSError, match="simulated stream failure"):
        storage.read_parquet("bronze/opensky/broken.parquet")
    assert err_body.closed is True


def test_loader_skips_already_loaded_keys_without_s3_download() -> None:
    conn = _FakeConn(
        loaded_keys={
            "bronze/opensky/year=2026/batch_1.parquet",
            "bronze/opensky/year=2026/batch_2.parquet",
        }
    )
    fake_storage = MagicMock(spec=MinIOStorage)
    new_df = pl.DataFrame(
        [
            {
                "event_hash": "a" * 64,
                "batch_id": "b3",
                "snapshot_ts_utc": "2026-12-03T10:00:00Z",
                "icao24": "7500a1",
                "callsign": "MAS370",
                "origin_country": "Malaysia",
                "time_position": 1764756000,
                "last_contact": 1764756000,
                "longitude": 101.7,
                "latitude": 2.7,
                "baro_altitude": 3000.0,
                "on_ground": False,
                "velocity": 200.0,
                "true_track": 90.0,
                "vertical_rate": 0.0,
            }
        ]
    )
    fake_storage.read_parquet.return_value = new_df

    summary = _load_keys_into_table(
        conn,  # type: ignore[arg-type]
        fake_storage,
        "opensky_states",
        OPENSKY_COLUMNS,
        "event_hash",
        [
            "bronze/opensky/year=2026/batch_1.parquet",
            "bronze/opensky/year=2026/batch_2.parquet",
            "bronze/opensky/year=2026/batch_3.parquet",
        ],
    )

    assert summary == {"rows_read": 1, "rows_inserted": 1, "files_skipped": 2}
    fake_storage.read_parquet.assert_called_once_with("bronze/opensky/year=2026/batch_3.parquet")
    assert conn.transaction_count == 1
    assert "bronze/opensky/year=2026/batch_3.parquet" in conn.loaded_keys

    sql_statements = [sql for sql, _ in conn.executed]
    assert any("ON CONFLICT (event_hash) DO NOTHING" in sql for sql in sql_statements)
    assert any("INSERT INTO raw._loaded_files" in sql for sql in sql_statements)


def test_loader_airports_upsert_updates_changed_attributes_on_refresh() -> None:
    clause = _build_conflict_clause(AIRPORTS_COLUMNS, "airport_icao", upsert=True)
    assert clause.startswith("ON CONFLICT (airport_icao) DO UPDATE SET ")
    for col in AIRPORTS_COLUMNS:
        if col != "airport_icao":
            assert f"{col} = EXCLUDED.{col}" in clause
    assert "ingested_at_utc = NOW()" in clause

    # Even when bronze/airports/airports_reference.parquet is already in _loaded_files,
    # explicit refresh (force_reload=True) re-downloads and executes DO UPDATE SET.
    key = "bronze/airports/airports_reference.parquet"
    conn = _FakeConn(loaded_keys={key})
    fake_storage = MagicMock(spec=MinIOStorage)
    fake_storage.read_parquet.return_value = pl.DataFrame(
        [
            {
                "airport_icao": "WMKK",
                "airport_name": "Kuala Lumpur International Airport (Updated)",
                "airport_type": "large_airport",
                "iso_country": "MY",
                "municipality": "Sepang",
                "latitude_deg": 2.7456,
                "longitude_deg": 101.7099,
                "elevation_ft": 70.0,
            }
        ]
    )

    summary = _load_keys_into_table(
        conn,  # type: ignore[arg-type]
        fake_storage,
        "airports_reference",
        AIRPORTS_COLUMNS,
        "airport_icao",
        [key],
        upsert=True,
        force_reload=True,
    )

    assert summary == {"rows_read": 1, "rows_inserted": 1, "files_skipped": 0}
    fake_storage.read_parquet.assert_called_once_with(key)
    sql_statements = [sql for sql, _ in conn.executed]
    assert any("ON CONFLICT (airport_icao) DO UPDATE SET" in sql for sql in sql_statements)
    assert any("INSERT INTO raw._loaded_files" in sql for sql in sql_statements)


def test_raw_ddl_declares_secondary_indexes_for_queries_and_freshness() -> None:
    joined_ddl = "\n".join(DDL_STATEMENTS)
    expected_indexes = (
        "ON raw.opensky_states (snapshot_ts_utc)",
        "ON raw.opensky_states (icao24, snapshot_ts_utc)",
        "ON raw.opensky_states (ingested_at_utc)",
        "ON raw.metar_observations (obs_time_utc)",
        "ON raw.metar_observations (icao_id, obs_time_utc)",
        "ON raw.metar_observations (ingested_at_utc)",
    )
    for fragment in expected_indexes:
        assert fragment in joined_ddl
