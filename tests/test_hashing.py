from aviation_ops.ingestion.schemas import compute_event_hash


def test_compute_event_hash_is_deterministic_across_case_and_whitespace() -> None:
    h1 = compute_event_hash("opensky", "7500A1", "2026-12-03T04:00:00+00:00")
    h2 = compute_event_hash("  OPENSKY ", " 7500a1  ", "2026-12-03t04:00:00+00:00 ")

    assert h1 == h2
    assert len(h1) == 64
    assert all(ch in "0123456789abcdef" for ch in h1)


def test_compute_event_hash_is_sensitive_to_field_changes() -> None:
    base = compute_event_hash("opensky", "7500a1", "2026-12-03T04:00:00+00:00")
    diff_aircraft = compute_event_hash("opensky", "7500a2", "2026-12-03T04:00:00+00:00")
    diff_ts = compute_event_hash("opensky", "7500a1", "2026-12-03T04:01:00+00:00")

    assert base != diff_aircraft
    assert base != diff_ts


def test_compute_event_hash_handles_none_values() -> None:
    h1 = compute_event_hash("metar", "WMKK", None)
    h2 = compute_event_hash("metar", "wmkk", "")
    assert h1 == h2
    assert len(h1) == 64
