import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any

import httpx
import polars as pl

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.schemas import (
    MetarObservation,
    compute_event_hash,
    validate_batch,
)
from aviation_ops.storage import MinIOStorage

logger = logging.getLogger(__name__)

METAR_URL = "https://aviationweather.gov/api/data/metar"
RETRY_DELAYS_SECONDS = (2, 4, 8)

METAR_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "event_hash": pl.String,
    "batch_id": pl.String,
    "icao_id": pl.String,
    "obs_time_utc": pl.Datetime("us", "UTC"),
    "temp_c": pl.Float64,
    "wind_speed_kt": pl.Float64,
    "visibility_sm": pl.Float64,
    "flight_category": pl.String,
    "raw_metar": pl.String,
}


def fetch_metar_payload(settings: Settings) -> list[dict[str, Any]]:
    """Fetch latest METAR observations for target hub airports with exponential backoff."""
    params = {
        "ids": ",".join(settings.target_hub_list),
        "format": "json",
    }
    headers = {"User-Agent": "aviation-ops-lakehouse/0.1"}

    last_error: Exception | None = None
    with httpx.Client(timeout=20.0, headers=headers) as client:
        for attempt, delay in enumerate(RETRY_DELAYS_SECONDS, start=1):
            try:
                response = client.get(METAR_URL, params=params)
                if response.status_code == 204:
                    return []
                if response.status_code == 429 or response.status_code >= 500:
                    raise httpx.HTTPStatusError(
                        f"Retryable HTTP {response.status_code} from AviationWeather",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, list):
                    raise ValueError(
                        f"Expected JSON list from AviationWeather, got {type(data).__name__}"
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
                    "METAR request attempt %d/%d failed (%s); retrying in %ds",
                    attempt,
                    len(RETRY_DELAYS_SECONDS),
                    exc,
                    delay,
                )
                if attempt < len(RETRY_DELAYS_SECONDS):
                    time.sleep(delay)

    raise RuntimeError(
        f"METAR API failed after {len(RETRY_DELAYS_SECONDS)} attempts"
    ) from last_error


def parse_metar_payload(
    payload: Any,
    batch_id: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Map AviationWeather METAR JSON objects into validated rows and quarantine records."""
    if not isinstance(payload, list):
        return [], [
            {
                "batch_id": batch_id,
                "rejected_at_utc": datetime.now(timezone.utc).isoformat(),
                "error_reason": (
                    f"Expected JSON list for METAR payload, got {type(payload).__name__}"
                ),
                "raw_payload": payload,
            }
        ]

    pre_quarantined: list[dict[str, Any]] = []
    mapped_records: list[dict[str, Any]] = []
    for item in payload:
        if not isinstance(item, dict):
            pre_quarantined.append(
                {
                    "batch_id": batch_id,
                    "rejected_at_utc": datetime.now(timezone.utc).isoformat(),
                    "error_reason": (
                        f"Expected JSON object for METAR record, got {type(item).__name__}"
                    ),
                    "raw_payload": item,
                }
            )
            continue
        mapped_records.append(
            {
                "icao_id": item.get("icaoId"),
                "obs_time_utc": item.get("obsTime"),
                "temp_c": item.get("temp"),
                "wind_speed_kt": item.get("wspd"),
                "visibility_sm": item.get("visib"),
                "flight_category": item.get("fltCat") or item.get("fltcat"),
                "raw_metar": item.get("rawOb"),
            }
        )

    valid_models, quarantined = validate_batch(mapped_records, MetarObservation, batch_id)
    all_quarantined = pre_quarantined + quarantined
    valid_rows: list[dict[str, Any]] = []
    for model in valid_models:
        row_dict = model.model_dump()
        row_dict["batch_id"] = batch_id
        row_dict["event_hash"] = compute_event_hash(
            "metar",
            model.icao_id,
            model.obs_time_utc.isoformat(),
        )
        valid_rows.append(row_dict)

    return valid_rows, all_quarantined


def ingest_metar(
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
) -> str | None:
    """Extract live METAR reports, validate, and write Bronze Parquet + quarantine to MinIO."""
    cfg = settings or get_settings()
    store = storage or MinIOStorage(cfg)
    batch_id = uuid.uuid4().hex[:12]

    payload = fetch_metar_payload(cfg)
    valid_rows, quarantined = parse_metar_payload(payload, batch_id)
    partition = datetime.now(timezone.utc).strftime("year=%Y/month=%m/day=%d")

    if quarantined:
        q_key = f"quarantine/metar/{partition}/batch_{batch_id}.jsonl"
        store.write_quarantine_jsonl(quarantined, q_key)
        logger.info("Quarantined %d malformed METAR records -> %s", len(quarantined), q_key)

    if not valid_rows:
        logger.warning("No valid METAR records in batch %s", batch_id)
        return None

    df = pl.DataFrame(valid_rows, schema=METAR_POLARS_SCHEMA)
    parquet_key = f"bronze/metar/{partition}/metar_{batch_id}.parquet"
    store.write_parquet(df, parquet_key)
    logger.info(
        "Wrote %d valid METAR records (%d quarantined) -> %s",
        len(valid_rows),
        len(quarantined),
        parquet_key,
    )
    return parquet_key


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    key = ingest_metar()
    print(f"METAR Bronze Parquet key: {key}")
