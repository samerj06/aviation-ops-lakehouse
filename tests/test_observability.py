import json
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest

from aviation_ops import observability
from aviation_ops.config import Settings


def test_structlog_json_logging_outputs_structured_event(
    capsys: pytest.CaptureFixture[str],
) -> None:
    observability.configure_logging(json_output=True, log_level="INFO")
    log = observability.get_logger("aviation_ops.test")
    log.info("test_structured_event", hub="WMKK", aircraft_count=42)

    captured = capsys.readouterr().out.strip().splitlines()[-1]
    parsed = json.loads(captured)
    assert parsed["event"] == "test_structured_event"
    assert parsed["hub"] == "WMKK"
    assert parsed["aircraft_count"] == 42
    assert "timestamp" in parsed


def test_quarantine_spike_alert_dispatches_to_slack_and_discord_webhooks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observability.reset_observability_state()
    monkeypatch.setattr(observability, "_is_postgres_reachable", lambda _cfg: False)

    posted: list[tuple[str, dict[str, str]]] = []

    def _fake_client_factory(**_: Any) -> MagicMock:
        client = MagicMock()
        client.__enter__.return_value = client

        def _post(url: str, json: dict[str, str]) -> httpx.Response:
            posted.append((url, json))
            return httpx.Response(200, request=httpx.Request("POST", url))

        client.post.side_effect = _post
        return client

    monkeypatch.setattr(observability.httpx, "Client", _fake_client_factory)

    slack_cfg = Settings(
        _env_file=None,
        alert_webhook_url="https://hooks.slack.com/services/T00/B00/XXX",
        quarantine_spike_threshold=0.05,
    )
    q_rate, reasons = observability.evaluate_ingestion_anomalies(
        source="opensky",
        provider="opensky",
        batch_id="spike_1",
        rows_valid=90,
        rows_quarantined=10,
        poll_ts_utc=datetime(2026, 12, 5, 4, 0, tzinfo=UTC),
        settings=slack_cfg,
    )
    assert q_rate == pytest.approx(0.10)
    assert len(reasons) == 1
    assert len(posted) == 1
    assert "text" in posted[0][1]
    assert "10.0%" in posted[0][1]["text"]

    discord_cfg = Settings(
        _env_file=None,
        alert_webhook_url="https://discord.com/api/webhooks/123/abc",
    )
    observability.dispatch_alert(
        alert_type="stale_dbt_source_freshness",
        message="Stale raw.opensky_states",
        settings=discord_cfg,
    )
    assert len(posted) == 2
    assert "content" in posted[1][1]


def test_consecutive_zero_row_daytime_polls_alert_and_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observability.reset_observability_state()
    monkeypatch.setattr(observability, "_is_postgres_reachable", lambda _cfg: False)

    cfg = Settings(_env_file=None, zero_row_daytime_threshold=3)
    daytime_utc = datetime(2026, 12, 5, 4, 0, tzinfo=UTC)
    nighttime_utc = datetime(2026, 12, 5, 18, 0, tzinfo=UTC)

    _, r_night = observability.evaluate_ingestion_anomalies(
        source="opensky",
        provider="opensky",
        batch_id="n1",
        rows_valid=0,
        rows_quarantined=0,
        poll_ts_utc=nighttime_utc,
        settings=cfg,
    )
    assert r_night == []

    _, r1 = observability.evaluate_ingestion_anomalies(
        source="opensky",
        provider="opensky",
        batch_id="d1",
        rows_valid=0,
        rows_quarantined=0,
        poll_ts_utc=daytime_utc,
        settings=cfg,
    )
    _, r2 = observability.evaluate_ingestion_anomalies(
        source="opensky",
        provider="opensky",
        batch_id="d2",
        rows_valid=0,
        rows_quarantined=0,
        poll_ts_utc=daytime_utc,
        settings=cfg,
    )
    _, r3 = observability.evaluate_ingestion_anomalies(
        source="opensky",
        provider="opensky",
        batch_id="d3",
        rows_valid=0,
        rows_quarantined=0,
        poll_ts_utc=daytime_utc,
        settings=cfg,
    )
    assert r1 == []
    assert r2 == []
    assert len(r3) == 1
    assert "3 consecutive daytime polls" in r3[0]

    _, r_reset = observability.evaluate_ingestion_anomalies(
        source="opensky",
        provider="opensky",
        batch_id="d4",
        rows_valid=25,
        rows_quarantined=0,
        poll_ts_utc=daytime_utc,
        settings=cfg,
    )
    assert r_reset == []


def test_prometheus_metrics_exposition_renders_registered_families(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observability.reset_observability_state()
    monkeypatch.setattr(observability, "_is_postgres_reachable", lambda _cfg: False)

    observability.record_ingestion_batch_metrics(
        source="metar",
        provider="aviationweather",
        batch_id="prom_1",
        status="success",
        api_latency_ms=85.5,
        rows_valid=16,
        rows_quarantined=0,
        settings=Settings(_env_file=None),
    )
    observability.record_dbt_metrics(dbt_build_ms=920.0, source_freshness_ok=True)

    text = observability.generate_metrics_text(sync_from_db=False).decode("utf-8")
    assert "aviation_ingestion_batches_total" in text
    assert "aviation_ingestion_rows_valid_total" in text
    assert "aviation_dbt_build_duration_ms 920.0" in text
    assert "aviation_dbt_source_freshness_ok 1.0" in text
