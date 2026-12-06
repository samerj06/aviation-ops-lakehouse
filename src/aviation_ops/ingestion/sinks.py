import logging
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Protocol, runtime_checkable

import polars

from aviation_ops.config import Settings, get_settings
from aviation_ops.storage import MinIOStorage

logger = logging.getLogger(__name__)


@runtime_checkable
class IngestionSink(Protocol):
    """Pluggable transport boundary separating payload validation from persistence/streaming."""

    def emit_batch(
        self,
        source: str,
        valid_rows: list[dict[str, Any]],
        quarantined_rows: list[dict[str, Any]],
        *,
        schema: Mapping[str, polars.DataType],
        batch_id: str,
        partition_ts_utc: datetime,
        file_prefix: str,
    ) -> str | None:
        """Persist or publish a validated micro-batch and its quarantined dead-letter records."""
        ...

    def emit_reference_dataframe(
        self,
        df: polars.DataFrame,
        *,
        key: str,
    ) -> str:
        """Persist a reference dataset DataFrame at a canonical key."""
        ...


class S3ParquetSink:
    """Bronze Lakehouse sink writing Hive-partitioned Parquet and JSONL dead-letter files."""

    def __init__(
        self,
        settings: Settings | None = None,
        storage: MinIOStorage | None = None,
    ) -> None:
        cfg = settings or get_settings()
        self.storage = storage or MinIOStorage(cfg)

    def emit_batch(
        self,
        source: str,
        valid_rows: list[dict[str, Any]],
        quarantined_rows: list[dict[str, Any]],
        *,
        schema: Mapping[str, polars.DataType],
        batch_id: str,
        partition_ts_utc: datetime,
        file_prefix: str,
    ) -> str | None:
        ts_utc = (
            partition_ts_utc.astimezone(UTC)
            if partition_ts_utc.tzinfo is not None
            else partition_ts_utc.replace(tzinfo=UTC)
        )
        partition = ts_utc.strftime("year=%Y/month=%m/day=%d")

        if quarantined_rows:
            q_key = f"quarantine/{source}/{partition}/batch_{batch_id}.jsonl"
            self.storage.write_quarantine_jsonl(quarantined_rows, q_key)
            logger.info(
                "Quarantined %d malformed %s records -> %s",
                len(quarantined_rows),
                source,
                q_key,
            )

        if not valid_rows:
            logger.warning("No valid %s records in batch %s", source, batch_id)
            return None

        df = polars.DataFrame(valid_rows, schema=dict(schema))
        parquet_key = f"bronze/{source}/{partition}/{file_prefix}_{batch_id}.parquet"
        self.storage.write_parquet(df, parquet_key)
        logger.info(
            "Wrote %d valid %s records (%d quarantined) -> %s",
            len(valid_rows),
            source,
            len(quarantined_rows),
            parquet_key,
        )
        return parquet_key

    def emit_reference_dataframe(
        self,
        df: polars.DataFrame,
        *,
        key: str,
    ) -> str:
        self.storage.write_parquet(df, key)
        logger.info("Wrote %d reference rows -> %s", df.height, key)
        return key


def resolve_sink(
    *,
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
    sink: IngestionSink | None = None,
) -> IngestionSink:
    """Resolve an explicit IngestionSink or wrap MinIOStorage in S3ParquetSink."""
    if sink is not None:
        return sink
    return S3ParquetSink(settings=settings, storage=storage)
