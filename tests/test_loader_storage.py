import io
from contextlib import contextmanager
from datetime import date
from typing import Any, Self
from unittest.mock import MagicMock

import polars
import psycopg.sql
import pytest

from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import (
    AIRPORTS_COLUMNS,
    DDL_STATEMENTS,
    OPENSKY_COLUMNS,
    _build_conflict_clause,
    _load_keys_into_table,
    ensure_time_partitions,
)


def _render_query(query: Any) -> str:
    if isinstance(query, psycopg.sql.Composable):
        return query.as_string(None)
    return str(query)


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
        self.buffers: list[bytes] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def write(self, data: bytes | bytearray | memoryview) -> None:
        self.buffers.append(bytes(data))

    @property
    def csv_row_count(self) -> int:
        payload = b"".join(self.buffers).decode("utf-8")
        return len([line for line in payload.splitlines() if line.strip()])


class _FakeCursor:
    def __init__(
        self,
        loaded_keys: set[str],
        executed: list[tuple[str, Any]],
        raw_queries: list[Any],
    ) -> None:
        self._loaded_keys = loaded_keys
        self._executed = executed
        self._raw_queries = raw_queries
        self._last_results: list[tuple[Any, ...]] = []
        self.rowcount = 0
        self.copies: list[_FakeCopy] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: Any) -> None:
        return None

    def execute(self, query: Any, params: Any = None) -> None:
        self._raw_queries.append(query)
        rendered = _render_query(query)
        self._executed.append((rendered, params))
        if "SELECT s3_key FROM raw._loaded_files" in rendered:
            candidate_keys = params[0]
            self._last_results = [(k,) for k in candidate_keys if k in self._loaded_keys]
            self.rowcount = len(self._last_results)
        elif rendered.startswith("INSERT INTO raw._loaded_files"):
            self._loaded_keys.add(params[0])
            self.rowcount = 1
        elif rendered.startswith(("INSERT INTO raw.", 'INSERT INTO "raw".')):
            self.rowcount = self.copies[-1].csv_row_count if self.copies else 0
        else:
            self._last_results = []
            self.rowcount = 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._last_results

    def copy(self, query: Any) -> _FakeCopy:
        self._raw_queries.append(query)
        self._executed.append((_render_query(query), None))
        fake_copy = _FakeCopy()
        self.copies.append(fake_copy)
        return fake_copy


class _FakeConn:
    def __init__(self, loaded_keys: set[str] | None = None) -> None:
        self.loaded_keys: set[str] = set(loaded_keys or set())
        self.executed: list[tuple[str, Any]] = []
        self.raw_queries: list[Any] = []
        self.transaction_count = 0

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self.loaded_keys, self.executed, self.raw_queries)

    @contextmanager
    def transaction(self) -> Any:
        self.transaction_count += 1
        yield


def test_storage_write_parquet_streams_bytesio_without_getvalue_copy() -> None:
    storage = object.__new__(MinIOStorage)
    storage.bucket = "aviation-lake"
    storage.client = MagicMock()

    df = polars.DataFrame({"airport_icao": ["WMKK", "WSSS"], "elevation_ft": [69.0, 22.0]})
    storage.write_parquet(df, "bronze/airports/test.parquet")

    storage.client.put_object.assert_called_once()
    kwargs = storage.client.put_object.call_args.kwargs
    assert kwargs["Bucket"] == "aviation-lake"
    assert kwargs["Key"] == "bronze/airports/test.parquet"
    assert isinstance(kwargs["Body"], io.BytesIO)
    assert kwargs["Body"].tell() == 0

    roundtrip = polars.read_parquet(kwargs["Body"])
    assert roundtrip.equals(df)


def test_storage_read_parquet_closes_response_body_on_success_and_error() -> None:
    storage = object.__new__(MinIOStorage)
    storage.bucket = "aviation-lake"
    storage.client = MagicMock()

    df = polars.DataFrame({"icao24": ["7500a1"], "altitude_m": [3500.0]})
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


def test_loader_streams_csv_buffer_ensures_partitions_and_uses_composite_conflict_keys() -> None:
    conn = _FakeConn(
        loaded_keys={
            "bronze/opensky/year=2026/batch_1.parquet",
            "bronze/opensky/year=2026/batch_2.parquet",
        }
    )
    fake_storage = MagicMock(spec=MinIOStorage)
    new_df = polars.DataFrame(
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
        ("event_hash", "snapshot_ts_utc"),
        [
            "bronze/opensky/year=2026/batch_1.parquet",
            "bronze/opensky/year=2026/batch_2.parquet",
            "bronze/opensky/year=2026/batch_3.parquet",
        ],
        partition_ts_column="snapshot_ts_utc",
        days_ahead=7,
    )

    assert summary == {"rows_read": 1, "rows_inserted": 1, "files_skipped": 2}
    fake_storage.read_parquet.assert_called_once_with("bronze/opensky/year=2026/batch_3.parquet")
    assert "bronze/opensky/year=2026/batch_3.parquet" in conn.loaded_keys

    sql_statements = [stmt for stmt, _ in conn.executed]
    assert any("WITH (FORMAT CSV)" in stmt for stmt in sql_statements)
    assert any(
        'ON CONFLICT ("event_hash", "snapshot_ts_utc") DO NOTHING' in stmt
        for stmt in sql_statements
    )
    assert any("opensky_states_p20261203" in stmt for stmt in sql_statements)
    assert any("INSERT INTO raw._loaded_files" in stmt for stmt in sql_statements)


def test_ensure_time_partitions_provisions_rolling_days_ahead() -> None:
    conn = _FakeConn()
    created = ensure_time_partitions(
        conn,  # type: ignore[arg-type]
        days_ahead=7,
        extra_dates=[date(2026, 12, 5)],
    )
    assert len(created) >= 10
    assert "opensky_states_p20261205" in created
    sql_statements = [stmt for stmt, _ in conn.executed]
    assert any(
        'PARTITION OF "raw"."opensky_states" FOR VALUES FROM' in stmt for stmt in sql_statements
    )


def test_loader_airports_upsert_updates_changed_attributes_on_refresh() -> None:
    clause = _build_conflict_clause(AIRPORTS_COLUMNS, "airport_icao", upsert=True)
    assert isinstance(clause, psycopg.sql.Composed)
    rendered_clause = clause.as_string(None)
    assert rendered_clause.startswith('ON CONFLICT ("airport_icao") DO UPDATE SET ')
    for col in AIRPORTS_COLUMNS:
        if col != "airport_icao":
            assert f'"{col}" = EXCLUDED."{col}"' in rendered_clause
    assert "ingested_at_utc = NOW()" in rendered_clause

    key = "bronze/airports/airports_reference.parquet"
    conn = _FakeConn(loaded_keys={key})
    fake_storage = MagicMock(spec=MinIOStorage)
    fake_storage.read_parquet.return_value = polars.DataFrame(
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
    sql_statements = [stmt for stmt, _ in conn.executed]
    assert any('ON CONFLICT ("airport_icao") DO UPDATE SET' in stmt for stmt in sql_statements)
    assert any("INSERT INTO raw._loaded_files" in stmt for stmt in sql_statements)


def test_raw_ddl_declares_partitioned_opensky_text_hashes_and_metrics_table() -> None:
    joined_ddl = "\n".join(DDL_STATEMENTS)
    assert " CHAR(64)" not in joined_ddl
    assert "PRIMARY KEY (event_hash, snapshot_ts_utc)" in joined_ddl
    assert "PARTITION BY RANGE (snapshot_ts_utc)" in joined_ddl
    assert "event_hash TEXT PRIMARY KEY" in joined_ddl
    assert "raw.pipeline_run_metrics" in joined_ddl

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
