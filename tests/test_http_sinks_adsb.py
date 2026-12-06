from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import httpx
import polars as pl
import pytest

from aviation_ops.config import Settings
from aviation_ops.ingestion import http_client, metar, opensky
from aviation_ops.ingestion.http_client import (
    OpenSkyOAuth2TokenManager,
    compute_backoff_delay,
    get_json_with_retry,
    parse_retry_after_seconds,
)
from aviation_ops.ingestion.opensky import parse_adsb_v2_payload, parse_opensky_payload
from aviation_ops.ingestion.sinks import IngestionSink, S3ParquetSink
from aviation_ops.storage import MinIOStorage


class _RecordingSink:
    """In-memory test implementation of the IngestionSink protocol."""

    def __init__(self) -> None:
        self.batches: list[dict[str, Any]] = []
        self.references: list[tuple[str, pl.DataFrame]] = []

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
        self.batches.append(
            {
                "source": source,
                "valid_rows": valid_rows,
                "quarantined_rows": quarantined_rows,
                "schema_cols": list(schema.keys()),
                "batch_id": batch_id,
                "partition_ts_utc": partition_ts_utc,
                "file_prefix": file_prefix,
            }
        )
        if not valid_rows:
            return None
        part = partition_ts_utc.strftime("year=%Y/month=%m/day=%d")
        return f"memory://{source}/{part}/{file_prefix}_{batch_id}.parquet"

    def emit_reference_dataframe(self, df: pl.DataFrame, *, key: str) -> str:
        self.references.append((key, df))
        return key


def test_retry_after_parsing_and_jittered_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    assert parse_retry_after_seconds(None) is None
    assert parse_retry_after_seconds("  ") is None
    assert parse_retry_after_seconds("12") == 12.0
    assert parse_retry_after_seconds("999", max_delay=60.0) == 60.0

    future_http_date = format_datetime(datetime.now(UTC) + timedelta(seconds=15), usegmt=True)
    parsed_date_delay = parse_retry_after_seconds(future_http_date)
    assert parsed_date_delay is not None
    assert 10.0 <= parsed_date_delay <= 16.0

    monkeypatch.setattr(http_client.random, "uniform", lambda _low, high: high * 0.5)
    # Retry-After=10 overrides base_delay=2.0; 50% of 0.25*10 = +1.25s jitter -> 11.25s
    delay = compute_backoff_delay(2.0, retry_after=10.0, jitter_ratio=0.25)
    assert delay == pytest.approx(11.25)

    sleeps: list[float] = []
    monkeypatch.setattr(http_client.time, "sleep", lambda s: sleeps.append(s))

    rate_limited = httpx.Response(
        429,
        headers={"Retry-After": "9"},
        text="Too Many Requests",
        request=httpx.Request("GET", "https://example.test/api"),
    )
    ok_resp = httpx.Response(
        200,
        json={"ok": True},
        request=httpx.Request("GET", "https://example.test/api"),
    )
    fake_client = MagicMock()
    fake_client.__enter__.return_value = fake_client
    fake_client.get.side_effect = [rate_limited, ok_resp]
    monkeypatch.setattr(http_client.httpx, "Client", lambda **_: fake_client)

    result = get_json_with_retry("https://example.test/api", source_name="TestFeed")
    assert result == {"ok": True}
    assert sleeps == [pytest.approx(10.125)]


def test_opensky_oauth2_bearer_caching_and_401_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    manager = OpenSkyOAuth2TokenManager()
    monkeypatch.setattr(opensky, "_OAUTH2_MANAGER", manager)

    token_calls = 0
    seen_auth_headers: list[str | None] = []

    def _fake_client_factory(**kwargs: Any) -> MagicMock:
        headers = kwargs.get("headers") or {}
        client = MagicMock()
        client.__enter__.return_value = client

        def _post(url: str, data: dict[str, str]) -> httpx.Response:
            nonlocal token_calls
            token_calls += 1
            assert data["grant_type"] == "client_credentials"
            return httpx.Response(
                200,
                json={"access_token": f"tok_{token_calls}", "expires_in": 1800},
                request=httpx.Request("POST", url),
            )

        def _get(url: str, params: Any = None) -> httpx.Response:
            auth = headers.get("Authorization")
            seen_auth_headers.append(auth)
            if auth == "Bearer tok_1" and len(seen_auth_headers) == 2:
                return httpx.Response(401, request=httpx.Request("GET", url))
            return httpx.Response(
                200,
                json={"time": 1764734400, "states": []},
                request=httpx.Request("GET", url),
            )

        client.post.side_effect = _post
        client.get.side_effect = _get
        return client

    monkeypatch.setattr(http_client.httpx, "Client", _fake_client_factory)

    cfg = Settings(
        _env_file=None,
        opensky_client_id="my_client",
        opensky_client_secret="my_secret",
    )
    # Poll 1: fetches tok_1 and succeeds
    opensky.fetch_opensky_payload(cfg)
    # Poll 2: reuses cached tok_1 -> gets 401 -> invalidates & fetches tok_2 -> succeeds
    opensky.fetch_opensky_payload(cfg)

    assert token_calls == 2
    assert seen_auth_headers == ["Bearer tok_1", "Bearer tok_1", "Bearer tok_2"]


def test_opensky_17_field_vector_captures_geo_altitude_and_emergency_squawk() -> None:
    payload = {
        "time": 1764734400,
        "states": [
            [
                "7500a1",
                "MAS370  ",
                "Malaysia",
                1764734395,
                1764734399,
                101.7099,
                2.7456,
                3200.0,
                False,
                185.4,
                145.0,
                6.2,
                [101, 102],
                3315.5,
                "7700",
                True,
                0,
            ],
            [
                "7500b2",
                "BADGEO  ",
                "Malaysia",
                1764734395,
                1764734399,
                101.7,
                2.7,
                3000.0,
                False,
                180.0,
                90.0,
                0.0,
                None,
                True,  # Invalid boolean for geo_altitude -> quarantined with all 17 fields
                "1200",
                False,
                0,
            ],
        ],
    }
    valid_rows, quarantined, _ = parse_opensky_payload(payload, batch_id="b17")
    assert len(valid_rows) == 1
    assert len(quarantined) == 1

    row = valid_rows[0]
    assert row["geo_altitude"] == pytest.approx(3315.5)
    assert row["squawk"] == "7700"
    assert row["spi"] is True
    assert row["position_source"] == 0
    assert "sensors" not in row  # Scalar Parquet schema excludes variable int array
    assert quarantined[0]["raw_payload"]["squawk"] == "1200"


def test_adsb_v2_adapter_normalizes_units_filters_bbox_and_supports_multi_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adsb_v2_payload = {
        "now": 1764734400.8,
        "ac": [
            {
                "hex": "~76CD22",
                "flight": "SIA106  ",
                "cou": "Singapore",
                "alt_baro": "ground",
                "alt_geom": 50,
                "gs": 16.5,
                "track": 20.0,
                "baro_rate": 0,
                "squawk": "2241",
                "lat": 1.3644,
                "lon": 103.9915,
                "seen_pos": 1.0,
                "seen": 0.2,
                "spi": 0,
            },
            {
                "hex": "7500a1",
                "flight": "MAS370  ",
                "ownOp": "Malaysia Airlines",
                "alt_baro": 10000,  # ft -> 3048.0 m
                "alt_geom": 10400,  # ft -> 3169.92 m
                "gs": 250.0,  # kt -> 128.611 m/s
                "track": 315.0,
                "baro_rate": -1000,  # fpm -> -5.08 m/s
                "squawk": "7600",
                "lat": 2.7456,
                "lon": 101.7099,
                "seen_pos": 2.0,
                "seen": 1.0,
                "spi": 1,
            },
            {
                # Valid aircraft outside configured SEA bbox -> filtered out cleanly
                "hex": "a00001",
                "flight": "OUTSIDE ",
                "lat": 35.5494,
                "lon": 139.7798,
                "alt_baro": 5000,
                "gs": 200.0,
                "seen": 1.0,
            },
            {
                # Malformed aircraft (impossible lat=95.0) -> quarantined!
                "hex": "bad999",
                "flight": "GLITCH",
                "lat": 95.0,
                "lon": 101.7,
                "alt_baro": 5000,
                "gs": 200.0,
                "seen": 1.0,
            },
        ],
    }

    valid, quarantined, _ = parse_adsb_v2_payload(
        adsb_v2_payload,
        batch_id="v2_test",
        bbox=(0.8, 6.5, 99.5, 104.8),
    )
    assert len(valid) == 2
    assert len(quarantined) == 1

    by_icao = {r["icao24"]: r for r in valid}
    assert by_icao["76cd22"]["on_ground"] is True
    assert by_icao["76cd22"]["baro_altitude"] == 0.0
    assert by_icao["7500a1"]["baro_altitude"] == pytest.approx(3048.0)
    assert by_icao["7500a1"]["geo_altitude"] == pytest.approx(3169.92)
    assert by_icao["7500a1"]["velocity"] == pytest.approx(128.611)
    assert by_icao["7500a1"]["vertical_rate"] == pytest.approx(-5.08)
    assert by_icao["7500a1"]["squawk"] == "7600"
    assert by_icao["7500a1"]["spi"] is True

    # Verify multi-provider mode falls back to adsb.lol when OpenSky fails and emits via sink
    sink = _RecordingSink()
    assert isinstance(sink, IngestionSink)

    monkeypatch.setattr(
        opensky,
        "fetch_opensky_payload",
        MagicMock(side_effect=RuntimeError("OpenSky 429 quota exhausted")),
    )
    monkeypatch.setattr(
        opensky,
        "fetch_adsb_v2_payload",
        lambda _cfg, **_kw: adsb_v2_payload,
    )

    cfg = Settings(_env_file=None, adsb_provider="multi")
    emitted_key = opensky.ingest_opensky(settings=cfg, sink=sink)
    assert emitted_key is not None
    assert emitted_key.startswith("memory://opensky/year=2025/month=12/day=03/states_")
    assert len(sink.batches) == 1
    assert len(sink.batches[0]["valid_rows"]) == 2
    assert len(sink.batches[0]["quarantined_rows"]) == 1


def test_metar_partitions_by_obs_time_utc_and_s3_parquet_sink_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Simulate polling after midnight when latest METAR obsTime is 2026-12-03 23:50Z
    obs_epoch = int(datetime(2026, 12, 3, 23, 50, tzinfo=UTC).timestamp())
    monkeypatch.setattr(
        metar,
        "fetch_metar_payload",
        lambda _cfg: [
            {
                "icaoId": "WMKK",
                "obsTime": obs_epoch,
                "temp": 26.0,
                "wspd": 10.0,
                "visib": "10+",
                "fltCat": "VFR",
                "rawOb": "WMKK 032350Z 12010KT 9999 FEW020 26/24 Q1010",
            },
            {"icaoId": "WSSS", "obsTime": None, "rawOb": "BAD"},
        ],
    )

    fake_storage = MagicMock(spec=MinIOStorage)
    s3_sink = S3ParquetSink(settings=Settings(_env_file=None), storage=fake_storage)
    assert isinstance(s3_sink, IngestionSink)

    key = metar.ingest_metar(settings=Settings(_env_file=None), sink=s3_sink)
    assert key is not None
    assert key.startswith("bronze/metar/year=2026/month=12/day=03/metar_")

    fake_storage.write_parquet.assert_called_once()
    fake_storage.write_quarantine_jsonl.assert_called_once()
    q_key = fake_storage.write_quarantine_jsonl.call_args.args[1]
    assert q_key.startswith("quarantine/metar/year=2026/month=12/day=03/batch_")


def test_env_example_includes_expanded_apac_hub_presets() -> None:
    env_example = (Path(__file__).resolve().parents[1] / ".env.example").read_text(encoding="utf-8")
    assert "ADSB_PROVIDER=" in env_example
    assert "OPENSKY_CLIENT_ID=" in env_example
    apac_line = next(
        line for line in env_example.splitlines() if "RJTT" in line and "TARGET_HUBS=" in line
    )
    hubs = [h.strip() for h in apac_line.split("TARGET_HUBS=", 1)[1].split(",") if h.strip()]
    assert len(hubs) >= 15
