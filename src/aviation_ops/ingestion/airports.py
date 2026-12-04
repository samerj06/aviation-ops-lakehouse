import csv
import io
import logging
import time

import httpx
import polars as pl

from aviation_ops.config import Settings, get_settings
from aviation_ops.storage import MinIOStorage

logger = logging.getLogger(__name__)

AIRPORTS_CSV_URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
AIRPORTS_BRONZE_KEY = "bronze/airports/airports_reference.parquet"
RETRY_DELAYS_SECONDS = (2, 4, 8)


def download_airports_csv() -> bytes:
    """Download global airport reference CSV from OurAirports with exponential backoff."""
    headers = {"User-Agent": "aviation-ops-lakehouse/0.1"}
    last_error: Exception | None = None

    with httpx.Client(timeout=30.0, follow_redirects=True, headers=headers) as client:
        for attempt, delay in enumerate(RETRY_DELAYS_SECONDS, start=1):
            try:
                response = client.get(AIRPORTS_CSV_URL)
                if response.status_code == 429 or response.status_code >= 500:
                    raise httpx.HTTPStatusError(
                        f"Retryable HTTP {response.status_code} from OurAirports",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                return response.content
            except (httpx.HTTPStatusError, httpx.RequestError) as exc:
                last_error = exc
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if (
                    isinstance(exc, httpx.HTTPStatusError)
                    and status not in (None, 429)
                    and status < 500
                ):
                    raise
                logger.warning(
                    "OurAirports download attempt %d/%d failed (%s); retrying in %ds",
                    attempt,
                    len(RETRY_DELAYS_SECONDS),
                    exc,
                    delay,
                )
                if attempt < len(RETRY_DELAYS_SECONDS):
                    time.sleep(delay)

    raise RuntimeError("OurAirports CSV download failed after retries") from last_error


def ingest_airports(
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
) -> str:
    """Download OurAirports CSV, filter to valid 4-char ICAO codes, and write Bronze Parquet."""
    cfg = settings or get_settings()
    store = storage or MinIOStorage(cfg)

    raw_csv = download_airports_csv()
    text_stream = io.StringIO(raw_csv.decode("utf-8", errors="replace"))
    csv_row_count = max(sum(1 for _ in csv.reader(text_stream)) - 1, 0)

    df = pl.read_csv(io.BytesIO(raw_csv), infer_schema_length=0, ignore_errors=True)
    parse_dropped = max(csv_row_count - df.height, 0)
    if parse_dropped > 0:
        logger.warning(
            "OurAirports CSV parser dropped %d malformed row(s) out of %d",
            parse_dropped,
            csv_row_count,
        )

    cleaned = (
        df.select(
            pl.col("ident")
            .cast(pl.String)
            .str.strip_chars()
            .str.to_uppercase()
            .alias("airport_icao"),
            pl.col("name").cast(pl.String).str.strip_chars().alias("airport_name"),
            pl.col("type").cast(pl.String).str.strip_chars().alias("airport_type"),
            pl.col("iso_country")
            .cast(pl.String)
            .str.strip_chars()
            .str.to_uppercase()
            .alias("iso_country"),
            pl.col("municipality").cast(pl.String).str.strip_chars().alias("municipality"),
            pl.col("latitude_deg").cast(pl.Float64, strict=False),
            pl.col("longitude_deg").cast(pl.Float64, strict=False),
            pl.col("elevation_ft").cast(pl.Float64, strict=False),
        )
        .filter(
            pl.col("airport_icao").is_not_null()
            & (pl.col("airport_icao").str.len_chars() == 4)
            & pl.col("airport_icao").str.contains(r"^[A-Z0-9]{4}$")
            & pl.col("latitude_deg").is_not_null()
            & pl.col("longitude_deg").is_not_null()
            & pl.col("latitude_deg").is_between(-90.0, 90.0)
            & pl.col("longitude_deg").is_between(-180.0, 180.0)
        )
        .unique(subset=["airport_icao"], keep="first")
    )

    store.write_parquet(cleaned, AIRPORTS_BRONZE_KEY)
    logger.info("Wrote %d valid ICAO airports -> %s", cleaned.height, AIRPORTS_BRONZE_KEY)
    return AIRPORTS_BRONZE_KEY


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    key = ingest_airports()
    print(f"Airports Bronze Parquet key: {key}")
