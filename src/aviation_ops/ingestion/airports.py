import csv
import io
import logging

import polars

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.http_client import DEFAULT_RETRY_DELAYS_SECONDS, get_bytes_with_retry
from aviation_ops.ingestion.sinks import IngestionSink, resolve_sink
from aviation_ops.storage import MinIOStorage

logger = logging.getLogger(__name__)

AIRPORTS_CSV_URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
AIRPORTS_BRONZE_KEY = "bronze/airports/airports_reference.parquet"
RETRY_DELAYS_SECONDS = DEFAULT_RETRY_DELAYS_SECONDS


def download_airports_csv() -> bytes:
    """Download global airport reference CSV from OurAirports with exponential backoff."""
    return get_bytes_with_retry(
        AIRPORTS_CSV_URL,
        source_name="OurAirports",
        timeout=30.0,
        follow_redirects=True,
        retry_delays=RETRY_DELAYS_SECONDS,
    )


def clean_airports_csv_bytes(raw_csv: bytes) -> polars.DataFrame:
    """Parse OurAirports CSV bytes and filter to valid 4-character ICAO airports."""
    text_stream = io.StringIO(raw_csv.decode("utf-8", errors="replace"))
    csv_row_count = max(sum(1 for _ in csv.reader(text_stream)) - 1, 0)

    df = polars.read_csv(io.BytesIO(raw_csv), infer_schema_length=0, ignore_errors=True)
    parse_dropped = max(csv_row_count - df.height, 0)
    if parse_dropped > 0:
        logger.warning(
            "OurAirports CSV parser dropped %d malformed row(s) out of %d",
            parse_dropped,
            csv_row_count,
        )

    return (
        df.select(
            polars.col("ident")
            .cast(polars.String)
            .str.strip_chars()
            .str.to_uppercase()
            .alias("airport_icao"),
            polars.col("name").cast(polars.String).str.strip_chars().alias("airport_name"),
            polars.col("type").cast(polars.String).str.strip_chars().alias("airport_type"),
            polars.col("iso_country")
            .cast(polars.String)
            .str.strip_chars()
            .str.to_uppercase()
            .alias("iso_country"),
            polars.col("municipality").cast(polars.String).str.strip_chars().alias("municipality"),
            polars.col("latitude_deg").cast(polars.Float64, strict=False),
            polars.col("longitude_deg").cast(polars.Float64, strict=False),
            polars.col("elevation_ft").cast(polars.Float64, strict=False),
        )
        .filter(
            polars.col("airport_icao").is_not_null()
            & (polars.col("airport_icao").str.len_chars() == 4)
            & polars.col("airport_icao").str.contains(r"^[A-Z0-9]{4}$")
            & polars.col("latitude_deg").is_not_null()
            & polars.col("longitude_deg").is_not_null()
            & polars.col("latitude_deg").is_between(-90.0, 90.0)
            & polars.col("longitude_deg").is_between(-180.0, 180.0)
        )
        .unique(subset=["airport_icao"], keep="first")
    )


def ingest_airports(
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
    sink: IngestionSink | None = None,
) -> str:
    """Download OurAirports CSV, filter to valid 4-char ICAO codes, and write Bronze Parquet."""
    cfg = settings or get_settings()
    resolved_sink = resolve_sink(settings=cfg, storage=storage, sink=sink)

    raw_csv = download_airports_csv()
    cleaned = clean_airports_csv_bytes(raw_csv)
    return resolved_sink.emit_reference_dataframe(cleaned, key=AIRPORTS_BRONZE_KEY)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    key = ingest_airports()
    print(f"Airports Bronze Parquet key: {key}")
