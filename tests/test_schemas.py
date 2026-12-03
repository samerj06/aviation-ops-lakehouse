import json
from pathlib import Path

from aviation_ops.ingestion.metar import parse_metar_payload
from aviation_ops.ingestion.opensky import parse_opensky_payload
from aviation_ops.ingestion.schemas import OpenSkyStateVector, validate_batch

FIXTURES_DIR = Path(__file__).parent / "fixtures"


def test_opensky_fixture_splits_valid_and_quarantined_rows() -> None:
    payload = json.loads((FIXTURES_DIR / "opensky_sample.json").read_text(encoding="utf-8"))
    valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id="test_batch_1")

    assert len(valid_rows) == 4
    assert len(quarantined) == 3
    assert snapshot_ts.tzinfo is not None

    # Verify callsign stripping and deterministic event hash presence
    callsigns = {row["icao24"]: row["callsign"] for row in valid_rows}
    assert callsigns["7500a1"] == "MAS370"
    assert callsigns["7582c9"] is None
    assert all(len(row["event_hash"]) == 64 for row in valid_rows)

    # Verify quarantine envelope contract
    for record in quarantined:
        assert record["batch_id"] == "test_batch_1"
        assert "rejected_at_utc" in record
        assert record["error_reason"]
        assert "raw_payload" in record


def test_metar_fixture_splits_valid_and_quarantined_rows() -> None:
    payload = json.loads((FIXTURES_DIR / "metar_sample.json").read_text(encoding="utf-8"))
    valid_rows, quarantined = parse_metar_payload(payload, batch_id="test_metar_1")

    assert len(valid_rows) == 4
    assert len(quarantined) == 2

    # Verify "10+" visibility string parsed cleanly to float 10.0
    wmkk = next(row for row in valid_rows if row["icao_id"] == "WMKK")
    assert wmkk["visibility_sm"] == 10.0
    assert wmkk["flight_category"] == "VFR"

    for record in quarantined:
        assert record["batch_id"] == "test_metar_1"
        assert record["error_reason"]
        assert "raw_payload" in record


def test_opensky_velocity_and_longitude_bounds_are_quarantined() -> None:
    bad_rows = [
        {
            "icao24": "abc123",
            "callsign": "FAST01",
            "origin_country": "Malaysia",
            "time_position": 1764734400,
            "last_contact": 1764734400,
            "longitude": 101.7,
            "latitude": 2.7,
            "baro_altitude": 10000.0,
            "on_ground": False,
            "velocity": 450.0,
            "true_track": 90.0,
            "vertical_rate": 0.0,
        },
        {
            "icao24": "abc124",
            "callsign": "LON999",
            "origin_country": "Malaysia",
            "time_position": 1764734400,
            "last_contact": 1764734400,
            "longitude": 185.0,
            "latitude": 2.7,
            "baro_altitude": 5000.0,
            "on_ground": False,
            "velocity": 180.0,
            "true_track": 90.0,
            "vertical_rate": 0.0,
        },
    ]

    valid, quarantined = validate_batch(bad_rows, OpenSkyStateVector, batch_id="edge_batch")
    assert valid == []
    assert len(quarantined) == 2
