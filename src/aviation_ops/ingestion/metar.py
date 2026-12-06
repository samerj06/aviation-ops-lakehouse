import time
import uuid
from datetime import UTC, datetime
from typing import Any

import polars

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.http_client import DEFAULT_RETRY_DELAYS_SECONDS, get_json_with_retry
from aviation_ops.ingestion.schemas import (
    MetarObservation,
    compute_event_hash,
    validate_batch,
)
from aviation_ops.ingestion.sinks import IngestionSink, resolve_sink
from aviation_ops.observability import get_logger, record_ingestion_batch_metrics
from aviation_ops.storage import MinIOStorage

logger = get_logger(__name__)

METAR_URL = "https://aviationweather.gov/api/data/metar"
RETRY_DELAYS_SECONDS = DEFAULT_RETRY_DELAYS_SECONDS

METAR_POLARS_SCHEMA: dict[str, polars.DataType] = {
    "event_hash": polars.String(),
    "batch_id": polars.String(),
    "icao_id": polars.String(),
    "obs_time_utc": polars.Datetime("us", "UTC"),
    "temp_c": polars.Float64(),
    "wind_speed_kt": polars.Float64(),
    "visibility_sm": polars.Float64(),
    "flight_category": polars.String(),
    "raw_metar": polars.String(),
}


def fetch_metar_payload(settings: Settings) -> list[dict[str, Any]]:
    """Fetch latest METAR observations for target hub airports with retry/backoff."""
    params = {
        "ids": ",".join(settings.target_hub_list),
        "format": "json",
    }
    data = get_json_with_retry(
        METAR_URL,
        source_name="AviationWeather",
        params=params,
        timeout=20.0,
        retry_delays=RETRY_DELAYS_SECONDS,
        allow_204_empty_list=True,
    )
    if not isinstance(data, list):
        raise ValueError(f"Expected JSON list from AviationWeather, got {type(data).__name__}")
    return data


def parse_metar_payload(
    payload: Any,
    batch_id: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Map AviationWeather METAR JSON objects into validated rows and quarantine records."""
    if not isinstance(payload, list):
        return [], [
            {
                "batch_id": batch_id,
                "rejected_at_utc": datetime.now(UTC).isoformat(),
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
                    "rejected_at_utc": datetime.now(UTC).isoformat(),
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


def resolve_metar_partition_ts(valid_rows: list[dict[str, Any]]) -> datetime:
    """Derive Hive S3 partition timestamp from observation obs_time_utc to avoid midnight drift."""
    obs_timestamps: list[datetime] = [
        ts for row in valid_rows if isinstance((ts := row.get("obs_time_utc")), datetime)
    ]
    if obs_timestamps:
        return max(obs_timestamps)
    return datetime.now(UTC)


def ingest_metar(
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
    sink: IngestionSink | None = None,
) -> str | None:
    """Extract live METAR reports, validate, and emit Bronze Parquet + quarantine via sink."""
    cfg = settings or get_settings()
    resolved_sink = resolve_sink(settings=cfg, storage=storage, sink=sink)
    batch_id = uuid.uuid4().hex[:12]
    t0 = time.perf_counter()

    try:
        payload = fetch_metar_payload(cfg)
        valid_rows, quarantined = parse_metar_payload(payload, batch_id)
    except Exception as exc:
        latency_ms = (time.perf_counter() - t0) * 1000.0
        record_ingestion_batch_metrics(
            source="metar",
            provider="aviationweather",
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
    partition_ts = resolve_metar_partition_ts(valid_rows)
    emitted_key = resolved_sink.emit_batch(
        "metar",
        valid_rows,
        quarantined,
        schema=METAR_POLARS_SCHEMA,
        batch_id=batch_id,
        partition_ts_utc=partition_ts,
        file_prefix="metar",
    )
    record_ingestion_batch_metrics(
        source="metar",
        provider="aviationweather",
        batch_id=batch_id,
        status="success",
        api_latency_ms=latency_ms,
        rows_valid=len(valid_rows),
        rows_quarantined=len(quarantined),
        poll_ts_utc=partition_ts,
        settings=cfg,
    )
    logger.info(
        "metar_batch_ingested",
        batch_id=batch_id,
        api_latency_ms=round(latency_ms, 2),
        rows_valid=len(valid_rows),
        rows_quarantined=len(quarantined),
        s3_key=emitted_key,
    )
    return emitted_key


if __name__ == "__main__":
    key = ingest_metar()
    print(f"METAR Bronze Parquet key: {key}")
