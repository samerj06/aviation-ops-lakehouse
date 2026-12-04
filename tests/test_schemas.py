import json
from pathlib import Path
from unittest.mock import MagicMock

import httpx
import pytest

from aviation_ops.config import Settings
from aviation_ops.ingestion import airports, metar, opensky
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


@pytest.mark.parametrize(
    ("raw_visib", "expected"),
    [
        ("1/2", 0.5),
        ("1 1/2", 1.5),
        ("M1/4", 0.25),
        ("M1/4SM", 0.25),
        ("P6", 6.0),
        ("P6SM", 6.0),
        ("10+", 10.0),
    ],
)
def test_metar_fractional_and_prefixed_ifr_visibilities_parse_cleanly(
    raw_visib: str,
    expected: float,
) -> None:
    payload = [
        {
            "icaoId": "WMKK",
            "obsTime": 1764734400,
            "temp": 26.0,
            "wspd": 12.0,
            "visib": raw_visib,
            "fltCat": "IFR",
            "rawOb": f"WMKK 030400Z 24012KT {raw_visib}SM TSRA",
        }
    ]
    valid_rows, quarantined = parse_metar_payload(payload, batch_id="vis_batch")
    assert quarantined == []
    assert len(valid_rows) == 1
    assert valid_rows[0]["visibility_sm"] == pytest.approx(expected)


def test_metar_rejects_bool_coercion_and_invalid_visibility_fractions() -> None:
    payload = [
        {
            "icaoId": "WMKK",
            "obsTime": True,
            "temp": 28.0,
            "wspd": 5.0,
            "visib": "10+",
            "fltCat": "VFR",
            "rawOb": "WMKK BOOL TIME",
        },
        {
            "icaoId": "WSSS",
            "obsTime": 1764734400,
            "temp": 28.0,
            "wspd": 5.0,
            "visib": True,
            "fltCat": "VFR",
            "rawOb": "WSSS BOOL VIS",
        },
        {
            "icaoId": "WMKP",
            "obsTime": 1764734400,
            "temp": 28.0,
            "wspd": 5.0,
            "visib": "1/0",
            "fltCat": "VFR",
            "rawOb": "WMKP ZERO DIV",
        },
    ]
    valid_rows, quarantined = parse_metar_payload(payload, batch_id="bool_batch")
    assert valid_rows == []
    assert len(quarantined) == 3


def test_metar_and_opensky_quarantine_non_dict_and_missing_time_payloads() -> None:
    good_metar = {
        "icaoId": "WMKK",
        "obsTime": 1764734400,
        "temp": 29.0,
        "wspd": 8.0,
        "visib": "10+",
        "fltCat": "VFR",
        "rawOb": "WMKK 030400Z",
    }
    valid_metar, q_metar = parse_metar_payload(["bad_str", 42, good_metar], batch_id="non_dict")
    assert len(valid_metar) == 1
    assert len(q_metar) == 2

    # Non-dict top-level OpenSky JSON quarantined without AttributeError
    valid_os_1, q_os_1, _ = parse_opensky_payload(["not", "a", "dict"], batch_id="os_non_dict")
    assert valid_os_1 == []
    assert len(q_os_1) == 1

    # Missing or bool OpenSky 'time' quarantined instead of minting datetime.now() hashes
    sample_state = [
        "7500a1",
        "MAS370",
        "Malaysia",
        1764734400,
        1764734400,
        101.7,
        2.7,
        10000.0,
        False,
        200.0,
        90.0,
        0.0,
    ]
    for bad_payload in ({"states": [sample_state]}, {"time": True, "states": [sample_state]}):
        valid_os, q_os, _ = parse_opensky_payload(bad_payload, batch_id="os_bad_time")
        assert valid_os == []
        assert len(q_os) == 1
        assert "time" in q_os[0]["error_reason"].lower()


def test_html_json_error_retries_and_airports_4xx_fast_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[int] = []
    monkeypatch.setattr(metar.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setattr(airports.time, "sleep", lambda s: sleeps.append(s))

    # METAR: attempt 1 returns HTML body (JSONDecodeError -> ValueError), attempt 2 succeeds
    html_resp = httpx.Response(
        200,
        text="<html>502 Bad Gateway</html>",
        request=httpx.Request("GET", metar.METAR_URL),
    )
    ok_resp = httpx.Response(
        200,
        json=[{"icaoId": "WMKK"}],
        request=httpx.Request("GET", metar.METAR_URL),
    )
    fake_client = MagicMock()
    fake_client.__enter__.return_value = fake_client
    fake_client.get.side_effect = [html_resp, ok_resp]
    monkeypatch.setattr(metar.httpx, "Client", lambda **_: fake_client)

    data = metar.fetch_metar_payload(Settings())
    assert data == [{"icaoId": "WMKK"}]
    assert fake_client.get.call_count == 2
    assert sleeps == [2]

    # Airports: HTTP 404 must fail immediately without sleeping or retrying
    sleeps.clear()
    not_found_resp = httpx.Response(
        404,
        text="Not Found",
        request=httpx.Request("GET", airports.AIRPORTS_CSV_URL),
    )
    fake_airports_client = MagicMock()
    fake_airports_client.__enter__.return_value = fake_airports_client
    fake_airports_client.get.return_value = not_found_resp
    monkeypatch.setattr(airports.httpx, "Client", lambda **_: fake_airports_client)

    with pytest.raises(httpx.HTTPStatusError):
        airports.download_airports_csv()
    assert fake_airports_client.get.call_count == 1
    assert sleeps == []

    # OpenSky: HTML 200 body retries and recovers on next attempt
    monkeypatch.setattr(opensky.time, "sleep", lambda s: sleeps.append(s))
    os_html = httpx.Response(
        200,
        text="<html>proxy error</html>",
        request=httpx.Request("GET", opensky.OPENSKY_URL),
    )
    os_ok = httpx.Response(
        200,
        json={"time": 1764734400, "states": []},
        request=httpx.Request("GET", opensky.OPENSKY_URL),
    )
    fake_os_client = MagicMock()
    fake_os_client.__enter__.return_value = fake_os_client
    fake_os_client.get.side_effect = [os_html, os_ok]
    monkeypatch.setattr(opensky.httpx, "Client", lambda **_: fake_os_client)

    os_data = opensky.fetch_opensky_payload(Settings())
    assert os_data == {"time": 1764734400, "states": []}
    assert fake_os_client.get.call_count == 2
    assert sleeps == [2]
