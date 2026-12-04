import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
import polars as pl

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.schemas import (
    OpenSkyStateVector,
    compute_event_hash,
    validate_batch,
)
from aviation_ops.storage import MinIOStorage

logger = logging.getLogger(__name__)

OPENSKY_URL = "https://opensky-network.org/api/states/all"
RETRY_DELAYS_SECONDS = (2, 4, 8)

OPENSKY_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "event_hash": pl.String,
    "batch_id": pl.String,
    "snapshot_ts_utc": pl.Datetime("us", "UTC"),
    "icao24": pl.String,
    "callsign": pl.String,
    "origin_country": pl.String,
    "time_position": pl.Int64,
    "last_contact": pl.Int64,
    "longitude": pl.Float64,
    "latitude": pl.Float64,
    "baro_altitude": pl.Float64,
    "on_ground": pl.Boolean,
    "velocity": pl.Float64,
    "true_track": pl.Float64,
    "vertical_rate": pl.Float64,
}


def fetch_opensky_payload(settings: Settings) -> dict[str, Any]:
    """Fetch live ADS-B state vectors for the configured bounding box with exponential backoff."""
    params = {
        "lamin": settings.airspace_lamin,
        "lamax": settings.airspace_lamax,
        "lomin": settings.airspace_lomin,
        "lomax": settings.airspace_lomax,
    }
    headers = {"User-Agent": "aviation-ops-lakehouse/0.1"}

    last_error: Exception | None = None
    with httpx.Client(timeout=20.0, headers=headers) as client:
        for attempt, delay in enumerate(RETRY_DELAYS_SECONDS, start=1):
            try:
                response = client.get(OPENSKY_URL, params=params)
                if response.status_code == 429 or response.status_code >= 500:
                    raise httpx.HTTPStatusError(
                        f"Retryable HTTP {response.status_code} from OpenSky",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError(
                        f"Expected JSON object from OpenSky, got {type(data).__name__}"
                    )
                return data
            except (httpx.HTTPStatusError, httpx.RequestError, ValueError) as exc:
                last_error = exc
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if (
                    isinstance(exc, httpx.HTTPStatusError)
                    and status not in (None, 429)
                    and status < 500
                ):
                    raise
                logger.warning(
                    "OpenSky request attempt %d/%d failed (%s); retrying in %ds",
                    attempt,
                    len(RETRY_DELAYS_SECONDS),
                    exc,
                    delay,
                )
                if attempt < len(RETRY_DELAYS_SECONDS):
                    time.sleep(delay)

    raise RuntimeError(
        f"OpenSky API failed after {len(RETRY_DELAYS_SECONDS)} attempts"
    ) from last_error


def parse_opensky_payload(
    payload: Any,
    batch_id: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], datetime]:
    """Convert raw positional OpenSky state arrays into validated rows and quarantine records."""
    now_utc = datetime.now(timezone.utc)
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
    if (
        isinstance(raw_time, bool)
        or not isinstance(raw_time, (int, float))
        or raw_time <= 0
    ):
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

    snapshot_ts_utc = datetime.fromtimestamp(raw_time, tz=timezone.utc)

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
            }
        )

    valid_models, quarantined = validate_batch(mapped_records, OpenSkyStateVector, batch_id)
    valid_rows: list[dict[str, Any]] = []
    for model in valid_models:
        row_dict = model.model_dump()
        row_dict["snapshot_ts_utc"] = snapshot_ts_utc
        row_dict["batch_id"] = batch_id
        row_dict["event_hash"] = compute_event_hash(
            "opensky",
            model.icao24,
            snapshot_ts_utc.isoformat(),
        )
        valid_rows.append(row_dict)

    return valid_rows, quarantined, snapshot_ts_utc


def ingest_opensky(
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
) -> str | None:
    """Extract live OpenSky ADS-B state vectors, validate, and write Bronze Parquet + quarantine."""
    cfg = settings or get_settings()
    store = storage or MinIOStorage(cfg)
    batch_id = uuid.uuid4().hex[:12]

    payload = fetch_opensky_payload(cfg)
    valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id)
    partition = snapshot_ts.strftime("year=%Y/month=%m/day=%d")

    if quarantined:
        q_key = f"quarantine/opensky/{partition}/batch_{batch_id}.jsonl"
        store.write_quarantine_jsonl(quarantined, q_key)
        logger.info("Quarantined %d malformed OpenSky records -> %s", len(quarantined), q_key)

    if not valid_rows:
        logger.warning("No valid OpenSky records in batch %s", batch_id)
        return None

    df = pl.DataFrame(valid_rows, schema=OPENSKY_POLARS_SCHEMA)
    parquet_key = f"bronze/opensky/{partition}/states_{batch_id}.parquet"
    store.write_parquet(df, parquet_key)
    logger.info(
        "Wrote %d valid OpenSky records (%d quarantined) -> %s",
        len(valid_rows),
        len(quarantined),
        parquet_key,
    )
    return parquet_key


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    key = ingest_opensky()
    print(f"OpenSky Bronze Parquet key: {key}")
