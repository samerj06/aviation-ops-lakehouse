import math
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import polars

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.http_client import (
    DEFAULT_RETRY_DELAYS_SECONDS,
    OpenSkyOAuth2TokenManager,
    get_json_with_retry,
)
from aviation_ops.ingestion.schemas import (
    OpenSkyStateVector,
    compute_event_hash,
    validate_batch,
)
from aviation_ops.ingestion.sinks import IngestionSink, resolve_sink
from aviation_ops.observability import get_logger, record_ingestion_batch_metrics
from aviation_ops.storage import MinIOStorage

logger = get_logger(__name__)

OPENSKY_URL = "https://opensky-network.org/api/states/all"
RETRY_DELAYS_SECONDS = DEFAULT_RETRY_DELAYS_SECONDS

_FEET_TO_METERS = 0.3048
_KNOTS_TO_MS = 0.514444
_FPM_TO_MS = 0.00508
_MAX_ADSB_V2_RADIUS_NM = 250

_OAUTH2_MANAGER = OpenSkyOAuth2TokenManager()

OPENSKY_POLARS_SCHEMA: dict[str, polars.DataType] = {
    "event_hash": polars.String(),
    "batch_id": polars.String(),
    "snapshot_ts_utc": polars.Datetime("us", "UTC"),
    "icao24": polars.String(),
    "callsign": polars.String(),
    "origin_country": polars.String(),
    "time_position": polars.Int64(),
    "last_contact": polars.Int64(),
    "longitude": polars.Float64(),
    "latitude": polars.Float64(),
    "baro_altitude": polars.Float64(),
    "on_ground": polars.Boolean(),
    "velocity": polars.Float64(),
    "true_track": polars.Float64(),
    "vertical_rate": polars.Float64(),
    "geo_altitude": polars.Float64(),
    "squawk": polars.String(),
    "spi": polars.Boolean(),
    "position_source": polars.Int64(),
}


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = min(
        1.0,
        max(
            0.0,
            math.sin(dlat / 2.0) ** 2
            + math.cos(math.radians(lat1))
            * math.cos(math.radians(lat2))
            * math.sin(dlon / 2.0) ** 2,
        ),
    )
    return 2.0 * 6371.0 * math.asin(math.sqrt(a))


def _compute_adsb_v2_query_circles(
    lamin: float,
    lamax: float,
    lomin: float,
    lomax: float,
) -> list[tuple[float, float, int]]:
    """Compute one or more <=250 NM query circles covering the configured bounding box."""
    center_lat = (lamin + lamax) / 2.0
    center_lon = (lomin + lomax) / 2.0
    corner_nm = math.ceil(_haversine_km(center_lat, center_lon, lamax, lomax) / 1.852)

    if corner_nm <= _MAX_ADSB_V2_RADIUS_NM:
        return [(center_lat, center_lon, max(corner_nm, 25))]

    step_deg = 6.0
    lat_steps = max(1, math.ceil((lamax - lamin) / step_deg))
    lon_steps = max(1, math.ceil((lomax - lomin) / step_deg))
    circles: list[tuple[float, float, int]] = []
    for i in range(lat_steps):
        lat = lamin + (i + 0.5) * ((lamax - lamin) / lat_steps)
        for j in range(lon_steps):
            lon = lomin + (j + 0.5) * ((lomax - lomin) / lon_steps)
            circles.append((round(lat, 4), round(lon, 4), _MAX_ADSB_V2_RADIUS_NM))
    return circles


def fetch_opensky_payload(settings: Settings) -> dict[str, Any]:
    """Fetch live ADS-B state vectors from OpenSky (with OAuth2 Bearer auth when configured)."""
    params = {
        "lamin": settings.airspace_lamin,
        "lamax": settings.airspace_lamax,
        "lomin": settings.airspace_lomin,
        "lomax": settings.airspace_lomax,
    }
    headers: dict[str, str] = {}
    if settings.has_opensky_oauth2:
        assert settings.opensky_client_id is not None
        assert settings.opensky_client_secret is not None
        token = _OAUTH2_MANAGER.get_bearer_token(
            token_url=settings.opensky_token_url,
            client_id=settings.opensky_client_id,
            client_secret=settings.opensky_client_secret,
        )
        headers["Authorization"] = f"Bearer {token}"

    try:
        data = get_json_with_retry(
            OPENSKY_URL,
            source_name="OpenSky",
            params=params,
            headers=headers or None,
            timeout=20.0,
            retry_delays=RETRY_DELAYS_SECONDS,
        )
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code == 401 and settings.has_opensky_oauth2:
            assert settings.opensky_client_id is not None
            assert settings.opensky_client_secret is not None
            _OAUTH2_MANAGER.invalidate(settings.opensky_token_url, settings.opensky_client_id)
            refreshed = _OAUTH2_MANAGER.get_bearer_token(
                token_url=settings.opensky_token_url,
                client_id=settings.opensky_client_id,
                client_secret=settings.opensky_client_secret,
            )
            data = get_json_with_retry(
                OPENSKY_URL,
                source_name="OpenSky",
                params=params,
                headers={"Authorization": f"Bearer {refreshed}"},
                timeout=20.0,
                retry_delays=RETRY_DELAYS_SECONDS,
            )
        else:
            raise

    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object from OpenSky, got {type(data).__name__}")
    return data


def fetch_adsb_v2_payload(settings: Settings, *, base_url: str, source_name: str) -> dict[str, Any]:
    """Fetch live ADS-B v2 JSON aircraft vectors from adsb.lol or airplanes.live."""
    circles = _compute_adsb_v2_query_circles(
        settings.airspace_lamin,
        settings.airspace_lamax,
        settings.airspace_lomin,
        settings.airspace_lomax,
    )
    clean_base = base_url.rstrip("/")
    merged_ac: list[Any] = []
    seen_hex: set[str] = set()
    latest_now: float | None = None

    for lat, lon, radius_nm in circles:
        url = f"{clean_base}/v2/point/{lat}/{lon}/{radius_nm}"
        data = get_json_with_retry(
            url,
            source_name=source_name,
            timeout=20.0,
            retry_delays=RETRY_DELAYS_SECONDS,
        )
        if not isinstance(data, dict):
            raise ValueError(f"Expected JSON object from {source_name}, got {type(data).__name__}")

        raw_now = data.get("now")
        if isinstance(raw_now, (int, float)) and not isinstance(raw_now, bool):
            now_val = float(raw_now)
            latest_now = max(latest_now, now_val) if latest_now is not None else now_val

        ac_list = data.get("ac")
        if not isinstance(ac_list, list):
            return {"now": raw_now, "ac": ac_list}

        for item in ac_list:
            if isinstance(item, dict):
                raw_hex = item.get("hex")
                if isinstance(raw_hex, str) and raw_hex.strip():
                    norm_hex = raw_hex.strip().lower()
                    if norm_hex in seen_hex:
                        continue
                    seen_hex.add(norm_hex)
            merged_ac.append(item)

    return {"now": latest_now, "ac": merged_ac}


def _models_to_valid_rows(
    valid_models: list[OpenSkyStateVector],
    *,
    batch_id: str,
    snapshot_ts_utc: datetime,
) -> list[dict[str, Any]]:
    valid_rows: list[dict[str, Any]] = []
    for model in valid_models:
        row_dict = model.model_dump(exclude={"sensors"})
        row_dict["snapshot_ts_utc"] = snapshot_ts_utc
        row_dict["batch_id"] = batch_id
        row_dict["event_hash"] = compute_event_hash(
            "opensky",
            model.icao24,
            snapshot_ts_utc.isoformat(),
        )
        valid_rows.append(row_dict)
    return valid_rows


def parse_opensky_payload(
    payload: Any,
    batch_id: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], datetime]:
    """Convert raw 17-field OpenSky state arrays into validated rows and quarantine records."""
    now_utc = datetime.now(UTC)
    if not isinstance(payload, dict):
        return (
            [],
            [
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": now_utc.isoformat(),
                    "error_reason": (
                        f"Expected JSON object for OpenSky payload, got {type(payload).__name__}"
                    ),
                    "raw_payload": payload,
                }
            ],
            now_utc,
        )

    raw_time = payload.get("time")
    if isinstance(raw_time, bool) or not isinstance(raw_time, (int, float)) or raw_time <= 0:
        raw_states_missing_time = payload.get("states")
        quarantine_items = (
            raw_states_missing_time
            if isinstance(raw_states_missing_time, list) and raw_states_missing_time
            else [payload]
        )
        quarantined_missing_time = [
            {
                "batch_id": batch_id,
                "rejected_at_utc": now_utc.isoformat(),
                "error_reason": f"Missing or invalid OpenSky snapshot 'time': {raw_time!r}",
                "raw_payload": item,
            }
            for item in quarantine_items
        ]
        return [], quarantined_missing_time, now_utc

    snapshot_ts_utc = datetime.fromtimestamp(int(raw_time), tz=UTC)

    raw_states = payload.get("states")
    if raw_states is None:
        raw_states = []
    elif not isinstance(raw_states, list):
        return (
            [],
            [
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": now_utc.isoformat(),
                    "error_reason": (
                        f"Expected list for OpenSky 'states', got {type(raw_states).__name__}"
                    ),
                    "raw_payload": raw_states,
                }
            ],
            snapshot_ts_utc,
        )

    mapped_records: list[dict[str, Any]] = []
    for row in raw_states:
        if not isinstance(row, list) or len(row) < 12:
            mapped_records.append({"raw_row": row})
            continue
        mapped_records.append(
            {
                "icao24": row[0],
                "callsign": row[1],
                "origin_country": row[2],
                "time_position": row[3],
                "last_contact": row[4],
                "longitude": row[5],
                "latitude": row[6],
                "baro_altitude": row[7],
                "on_ground": row[8],
                "velocity": row[9],
                "true_track": row[10],
                "vertical_rate": row[11],
                "sensors": row[12] if len(row) > 12 else None,
                "geo_altitude": row[13] if len(row) > 13 else None,
                "squawk": row[14] if len(row) > 14 else None,
                "spi": row[15] if len(row) > 15 else None,
                "position_source": row[16] if len(row) > 16 else None,
            }
        )

    valid_models, quarantined = validate_batch(mapped_records, OpenSkyStateVector, batch_id)
    valid_rows = _models_to_valid_rows(
        valid_models,
        batch_id=batch_id,
        snapshot_ts_utc=snapshot_ts_utc,
    )
    return valid_rows, quarantined, snapshot_ts_utc


def _convert_scaled_float(value: Any, scale: float) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return round(float(value) * scale, 3)
    return value


def parse_adsb_v2_payload(
    payload: Any,
    batch_id: str,
    *,
    bbox: tuple[float, float, float, float] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], datetime]:
    """Normalize readsb/adsb.lol/airplanes.live v2 aircraft dicts into OpenSkyStateVector rows."""
    now_utc = datetime.now(UTC)
    if not isinstance(payload, dict):
        return (
            [],
            [
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": now_utc.isoformat(),
                    "error_reason": (
                        f"Expected JSON object for ADS-B v2 payload, got {type(payload).__name__}"
                    ),
                    "raw_payload": payload,
                }
            ],
            now_utc,
        )

    raw_now = payload.get("now")
    if isinstance(raw_now, bool) or not isinstance(raw_now, (int, float)) or raw_now <= 0:
        ac_items = payload.get("ac")
        quarantine_items = ac_items if isinstance(ac_items, list) and ac_items else [payload]
        return (
            [],
            [
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": now_utc.isoformat(),
                    "error_reason": f"Missing or invalid ADS-B v2 snapshot 'now': {raw_now!r}",
                    "raw_payload": item,
                }
                for item in quarantine_items
            ],
            now_utc,
        )

    snapshot_epoch = int(raw_now)
    snapshot_ts_utc = datetime.fromtimestamp(snapshot_epoch, tz=UTC)
    raw_ac = payload.get("ac")
    if raw_ac is None:
        raw_ac = []
    elif not isinstance(raw_ac, list):
        return (
            [],
            [
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": now_utc.isoformat(),
                    "error_reason": (
                        f"Expected list for ADS-B v2 'ac', got {type(raw_ac).__name__}"
                    ),
                    "raw_payload": raw_ac,
                }
            ],
            snapshot_ts_utc,
        )

    pre_quarantined: list[dict[str, Any]] = []
    mapped_records: list[dict[str, Any]] = []

    for item in raw_ac:
        if not isinstance(item, dict):
            pre_quarantined.append(
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": now_utc.isoformat(),
                    "error_reason": (
                        f"Expected JSON object for ADS-B v2 aircraft, got {type(item).__name__}"
                    ),
                    "raw_payload": item,
                }
            )
            continue

        lat = item.get("lat")
        lon = item.get("lon")
        if (
            bbox is not None
            and isinstance(lat, (int, float))
            and not isinstance(lat, bool)
            and isinstance(lon, (int, float))
            and not isinstance(lon, bool)
            and -90.0 <= float(lat) <= 90.0
            and -180.0 <= float(lon) <= 180.0
        ):
            lamin, lamax, lomin, lomax = bbox
            if not (lamin <= float(lat) <= lamax and lomin <= float(lon) <= lomax):
                continue

        raw_alt_baro = item.get("alt_baro")
        if isinstance(raw_alt_baro, str) and raw_alt_baro.strip().lower() == "ground":
            on_ground: Any = True
            baro_altitude_m: Any = 0.0
        else:
            on_ground = bool(item.get("ground", False))
            baro_altitude_m = _convert_scaled_float(raw_alt_baro, _FEET_TO_METERS)

        raw_seen = item.get("seen", 0.0)
        last_contact: Any = (
            max(snapshot_epoch - int(float(raw_seen)), 0)
            if isinstance(raw_seen, (int, float)) and not isinstance(raw_seen, bool)
            else raw_seen
        )
        raw_seen_pos = item.get("seen_pos")
        time_position: Any = (
            max(snapshot_epoch - int(float(raw_seen_pos)), 0)
            if isinstance(raw_seen_pos, (int, float)) and not isinstance(raw_seen_pos, bool)
            else None
        )

        raw_rate = item.get("baro_rate")
        if raw_rate is None:
            raw_rate = item.get("geom_rate")

        raw_spi = item.get("spi")
        spi_bool: Any = bool(raw_spi) if raw_spi in (0, 1, False, True) else raw_spi

        raw_country = item.get("cou") or item.get("ownOp") or "UNKNOWN"
        origin_country = str(raw_country).strip() or "UNKNOWN"

        mapped_records.append(
            {
                "icao24": str(item.get("hex", "")).lstrip("~"),
                "callsign": item.get("flight"),
                "origin_country": origin_country,
                "time_position": time_position,
                "last_contact": last_contact,
                "longitude": lon,
                "latitude": lat,
                "baro_altitude": baro_altitude_m,
                "on_ground": on_ground,
                "velocity": _convert_scaled_float(item.get("gs"), _KNOTS_TO_MS),
                "true_track": item.get("track"),
                "vertical_rate": _convert_scaled_float(raw_rate, _FPM_TO_MS),
                "sensors": None,
                "geo_altitude": _convert_scaled_float(item.get("alt_geom"), _FEET_TO_METERS),
                "squawk": item.get("squawk"),
                "spi": spi_bool,
                "position_source": 0,
            }
        )

    valid_models, quarantined = validate_batch(mapped_records, OpenSkyStateVector, batch_id)
    valid_rows = _models_to_valid_rows(
        valid_models,
        batch_id=batch_id,
        snapshot_ts_utc=snapshot_ts_utc,
    )
    return valid_rows, pre_quarantined + quarantined, snapshot_ts_utc


def ingest_opensky(
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
    sink: IngestionSink | None = None,
) -> str | None:
    """Extract live ADS-B state vectors across configured provider(s), validate, and emit."""
    cfg = settings or get_settings()
    resolved_sink = resolve_sink(settings=cfg, storage=storage, sink=sink)
    batch_id = uuid.uuid4().hex[:12]
    bbox = (
        cfg.airspace_lamin,
        cfg.airspace_lamax,
        cfg.airspace_lomin,
        cfg.airspace_lomax,
    )

    provider = cfg.adsb_provider
    active_provider: str = provider
    t0 = time.perf_counter()

    try:
        if provider == "opensky":
            payload = fetch_opensky_payload(cfg)
            valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id)
        elif provider == "adsb_lol":
            payload = fetch_adsb_v2_payload(
                cfg,
                base_url=cfg.adsb_lol_base_url,
                source_name="adsb.lol",
            )
            valid_rows, quarantined, snapshot_ts = parse_adsb_v2_payload(
                payload,
                batch_id,
                bbox=bbox,
            )
        elif provider == "airplanes_live":
            payload = fetch_adsb_v2_payload(
                cfg,
                base_url=cfg.airplanes_live_base_url,
                source_name="airplanes.live",
            )
            valid_rows, quarantined, snapshot_ts = parse_adsb_v2_payload(
                payload,
                batch_id,
                bbox=bbox,
            )
        else:
            try:
                active_provider = "opensky"
                payload = fetch_opensky_payload(cfg)
                valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id)
            except Exception as exc:
                logger.warning(
                    "opensky_multi_feed_fallback",
                    batch_id=batch_id,
                    fallback_provider="adsb_lol",
                    error=str(exc),
                )
                active_provider = "adsb_lol"
                payload = fetch_adsb_v2_payload(
                    cfg,
                    base_url=cfg.adsb_lol_base_url,
                    source_name="adsb.lol",
                )
                valid_rows, quarantined, snapshot_ts = parse_adsb_v2_payload(
                    payload,
                    batch_id,
                    bbox=bbox,
                )
    except Exception as exc:
        latency_ms = (time.perf_counter() - t0) * 1000.0
        record_ingestion_batch_metrics(
            source="opensky",
            provider=active_provider,
            batch_id=batch_id,
            status="error",
            api_latency_ms=latency_ms,
            rows_valid=0,
            rows_quarantined=0,
            error_message=str(exc),
            settings=cfg,
        )
        raise

    latency_ms = (time.perf_counter() - t0) * 1000.0
    emitted_key = resolved_sink.emit_batch(
        "opensky",
        valid_rows,
        quarantined,
        schema=OPENSKY_POLARS_SCHEMA,
        batch_id=batch_id,
        partition_ts_utc=snapshot_ts,
        file_prefix="states",
    )
    record_ingestion_batch_metrics(
        source="opensky",
        provider=active_provider,
        batch_id=batch_id,
        status="success",
        api_latency_ms=latency_ms,
        rows_valid=len(valid_rows),
        rows_quarantined=len(quarantined),
        poll_ts_utc=snapshot_ts,
        settings=cfg,
    )
    logger.info(
        "opensky_batch_ingested",
        batch_id=batch_id,
        provider=active_provider,
        api_latency_ms=round(latency_ms, 2),
        rows_valid=len(valid_rows),
        rows_quarantined=len(quarantined),
        s3_key=emitted_key,
    )
    return emitted_key


if __name__ == "__main__":
    key = ingest_opensky()
    print(f"OpenSky Bronze Parquet key: {key}")
