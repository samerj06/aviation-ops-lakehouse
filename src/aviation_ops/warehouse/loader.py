import io
import time
import uuid
from collections.abc import Iterable, Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any

import polars
import psycopg
import psycopg.sql

from aviation_ops.config import Settings, get_settings
from aviation_ops.observability import (
    METRICS_TABLE_DDL,
    get_logger,
    record_loader_table_metrics,
    record_run_metric,
)
from aviation_ops.storage import MinIOStorage

logger = get_logger(__name__)

DDL_STATEMENTS: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS raw;",
    """
    CREATE TABLE IF NOT EXISTS raw.opensky_states (
        event_hash TEXT NOT NULL,
        batch_id VARCHAR(64) NOT NULL,
        snapshot_ts_utc TIMESTAMPTZ NOT NULL,
        icao24 VARCHAR(16) NOT NULL,
        callsign VARCHAR(32),
        origin_country VARCHAR(128) NOT NULL,
        time_position BIGINT,
        last_contact BIGINT NOT NULL,
        longitude DOUBLE PRECISION NOT NULL,
        latitude DOUBLE PRECISION NOT NULL,
        baro_altitude DOUBLE PRECISION,
        on_ground BOOLEAN NOT NULL,
        velocity DOUBLE PRECISION,
        true_track DOUBLE PRECISION,
        vertical_rate DOUBLE PRECISION,
        geo_altitude DOUBLE PRECISION,
        squawk VARCHAR(16),
        spi BOOLEAN,
        position_source SMALLINT,
        ingested_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (event_hash, snapshot_ts_utc)
    ) PARTITION BY RANGE (snapshot_ts_utc);
    """,
    "ALTER TABLE raw.opensky_states ADD COLUMN IF NOT EXISTS geo_altitude DOUBLE PRECISION;",
    "ALTER TABLE raw.opensky_states ADD COLUMN IF NOT EXISTS squawk VARCHAR(16);",
    "ALTER TABLE raw.opensky_states ADD COLUMN IF NOT EXISTS spi BOOLEAN;",
    "ALTER TABLE raw.opensky_states ADD COLUMN IF NOT EXISTS position_source SMALLINT;",
    (
        "CREATE INDEX IF NOT EXISTS idx_opensky_states_snapshot_ts "
        "ON raw.opensky_states (snapshot_ts_utc);"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_opensky_states_icao24_snapshot_ts "
        "ON raw.opensky_states (icao24, snapshot_ts_utc);"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_opensky_states_ingested_at "
        "ON raw.opensky_states (ingested_at_utc);"
    ),
    """
    CREATE TABLE IF NOT EXISTS raw.metar_observations (
        event_hash TEXT PRIMARY KEY,
        batch_id VARCHAR(64) NOT NULL,
        icao_id VARCHAR(10) NOT NULL,
        obs_time_utc TIMESTAMPTZ NOT NULL,
        temp_c DOUBLE PRECISION,
        wind_speed_kt DOUBLE PRECISION,
        visibility_sm DOUBLE PRECISION,
        flight_category VARCHAR(16),
        raw_metar TEXT NOT NULL,
        ingested_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    (
        "CREATE INDEX IF NOT EXISTS idx_metar_obs_obs_time "
        "ON raw.metar_observations (obs_time_utc);"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_metar_obs_icao_obs_time "
        "ON raw.metar_observations (icao_id, obs_time_utc);"
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_metar_obs_ingested_at "
        "ON raw.metar_observations (ingested_at_utc);"
    ),
    """
    CREATE TABLE IF NOT EXISTS raw.airports_reference (
        airport_icao VARCHAR(10) PRIMARY KEY,
        airport_name TEXT,
        airport_type VARCHAR(64),
        iso_country VARCHAR(8),
        municipality TEXT,
        latitude_deg DOUBLE PRECISION NOT NULL,
        longitude_deg DOUBLE PRECISION NOT NULL,
        elevation_ft DOUBLE PRECISION,
        ingested_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS raw._loaded_files (
        s3_key TEXT PRIMARY KEY,
        loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
    *METRICS_TABLE_DDL,
)

_LEGACY_HASH_VIEW_MAP: dict[str, str] = {
    "opensky_states": "stg_opensky_states",
    "metar_observations": "stg_metar_observations",
}

OPENSKY_COLUMNS: tuple[str, ...] = (
    "event_hash",
    "batch_id",
    "snapshot_ts_utc",
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
)

METAR_COLUMNS: tuple[str, ...] = (
    "event_hash",
    "batch_id",
    "icao_id",
    "obs_time_utc",
    "temp_c",
    "wind_speed_kt",
    "visibility_sm",
    "flight_category",
    "raw_metar",
)

AIRPORTS_COLUMNS: tuple[str, ...] = (
    "airport_icao",
    "airport_name",
    "airport_type",
    "iso_country",
    "municipality",
    "latitude_deg",
    "longitude_deg",
    "elevation_ft",
)


def _create_daily_opensky_partition(cur: psycopg.Cursor[Any], part_day: date) -> str:
    """Create a single UTC daily range partition on raw.opensky_states idempotently."""
    part_name = f"opensky_states_p{part_day.strftime('%Y%m%d')}"
    next_day = part_day + timedelta(days=1)
    start_bound = f"{part_day.isoformat()} 00:00:00+00"
    end_bound = f"{next_day.isoformat()} 00:00:00+00"
    stmt = psycopg.sql.SQL(
        "CREATE TABLE IF NOT EXISTS {part} PARTITION OF {parent} "
        "FOR VALUES FROM ({start}) TO ({end});"
    ).format(
        part=psycopg.sql.Identifier("raw", part_name),
        parent=psycopg.sql.Identifier("raw", "opensky_states"),
        start=psycopg.sql.Literal(start_bound),
        end=psycopg.sql.Literal(end_bound),
    )
    cur.execute(stmt)
    return part_name


def ensure_time_partitions(
    conn: psycopg.Connection[Any],
    days_ahead: int = 7,
    *,
    extra_dates: Iterable[date] | None = None,
) -> list[str]:
    """Provision rolling daily partitions [today - 2, today + days_ahead] plus batch dates."""
    today_utc = datetime.now(UTC).date()
    target_dates: set[date] = {
        today_utc + timedelta(days=offset) for offset in range(-2, max(days_ahead, 0) + 1)
    }
    if extra_dates is not None:
        target_dates.update(extra_dates)

    created_names: list[str] = []
    with conn.transaction(), conn.cursor() as cur:
        for part_day in sorted(target_dates):
            created_names.append(_create_daily_opensky_partition(cur, part_day))
    return created_names


def _migrate_legacy_char_event_hash(cur: psycopg.Cursor[Any]) -> None:
    """Upgrade legacy CHAR(64) event_hash columns to TEXT on pre-existing volumes."""
    cur.execute(
        "SELECT table_name FROM information_schema.columns "
        "WHERE table_schema = 'raw' AND column_name = 'event_hash' AND data_type = 'character';"
    )
    legacy_tables = [row[0] for row in cur.fetchall() if row[0] in _LEGACY_HASH_VIEW_MAP]
    for table_name in legacy_tables:
        view_name = _LEGACY_HASH_VIEW_MAP[table_name]
        cur.execute(
            psycopg.sql.SQL("DROP VIEW IF EXISTS {view};").format(
                view=psycopg.sql.Identifier("staging", view_name)
            )
        )
        cur.execute(
            psycopg.sql.SQL(
                "ALTER TABLE {target} ALTER COLUMN event_hash TYPE TEXT USING rtrim(event_hash);"
            ).format(target=psycopg.sql.Identifier("raw", table_name))
        )


def _migrate_unpartitioned_opensky_states(cur: psycopg.Cursor[Any]) -> None:
    """Convert a legacy unpartitioned raw.opensky_states heap table to PARTITION BY RANGE."""
    cur.execute(
        "SELECT c.relkind FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'raw' AND c.relname = 'opensky_states';"
    )
    row = cur.fetchone()
    if row is None or row[0] not in ("r", b"r"):
        return

    logger.info("migrating_legacy_unpartitioned_table", table="raw.opensky_states")
    cur.execute("DROP VIEW IF EXISTS staging.stg_opensky_states;")
    cur.execute("DROP INDEX IF EXISTS raw.idx_opensky_states_snapshot_ts;")
    cur.execute("DROP INDEX IF EXISTS raw.idx_opensky_states_icao24_snapshot_ts;")
    cur.execute("DROP INDEX IF EXISTS raw.idx_opensky_states_ingested_at;")
    cur.execute("ALTER TABLE raw.opensky_states RENAME TO opensky_states_legacy_unpartitioned;")
    cur.execute(DDL_STATEMENTS[1])

    cur.execute(
        "SELECT DISTINCT (date_trunc('day', snapshot_ts_utc AT TIME ZONE 'UTC'))::date "
        "FROM raw.opensky_states_legacy_unpartitioned;"
    )
    existing_days = [r[0] for r in cur.fetchall() if isinstance(r[0], date)]
    for part_day in existing_days:
        _create_daily_opensky_partition(cur, part_day)

    cur.execute(
        "INSERT INTO raw.opensky_states SELECT * FROM raw.opensky_states_legacy_unpartitioned "
        "ON CONFLICT (event_hash, snapshot_ts_utc) DO NOTHING;"
    )
    cur.execute("DROP TABLE raw.opensky_states_legacy_unpartitioned;")


def ensure_raw_schema(
    conn: psycopg.Connection[Any],
    *,
    days_ahead: int = 7,
) -> None:
    """Create the raw schema, partitioned tables, metrics ledger, and rolling partitions."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(DDL_STATEMENTS[0])
        _migrate_legacy_char_event_hash(cur)
        _migrate_unpartitioned_opensky_states(cur)
        for stmt in DDL_STATEMENTS[1:]:
            cur.execute(stmt)
    ensure_time_partitions(conn, days_ahead=days_ahead)


def _get_loaded_keys(
    conn: psycopg.Connection[Any],
    candidate_keys: Sequence[str],
) -> set[str]:
    """Return the subset of candidate S3 keys already recorded in raw._loaded_files."""
    if not candidate_keys:
        return set()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT s3_key FROM raw._loaded_files WHERE s3_key = ANY(%s);",
            (list(candidate_keys),),
        )
        return {row[0] for row in cur.fetchall()}


def _normalize_conflict_columns(conflict_columns: str | Sequence[str]) -> tuple[str, ...]:
    if isinstance(conflict_columns, str):
        return (conflict_columns,)
    return tuple(conflict_columns)


def _build_conflict_clause(
    columns: Sequence[str],
    conflict_columns: str | Sequence[str],
    *,
    upsert: bool,
) -> psycopg.sql.Composed:
    """Build parameterized ON CONFLICT DO NOTHING or DO UPDATE SET clause for raw table loads."""
    conflict_tuple = _normalize_conflict_columns(conflict_columns)
    conflict_idents = psycopg.sql.SQL(", ").join(
        psycopg.sql.Identifier(col) for col in conflict_tuple
    )
    if not upsert:
        return psycopg.sql.SQL("ON CONFLICT ({conflict_cols}) DO NOTHING").format(
            conflict_cols=conflict_idents
        )
    conflict_set = set(conflict_tuple)
    update_columns = [col for col in columns if col not in conflict_set]
    assignments = psycopg.sql.SQL(", ").join(
        psycopg.sql.SQL("{col} = EXCLUDED.{col}").format(col=psycopg.sql.Identifier(col))
        for col in update_columns
    )
    return psycopg.sql.SQL(
        "ON CONFLICT ({conflict_cols}) DO UPDATE SET {assignments}, ingested_at_utc = NOW()"
    ).format(
        conflict_cols=conflict_idents,
        assignments=assignments,
    )


def _extract_utc_dates_from_df(df: polars.DataFrame, ts_col: str) -> list[date]:
    """Extract distinct UTC calendar dates from a timestamp or ISO-string Polars column."""
    if ts_col not in df.columns or df.height == 0:
        return []
    col_dtype = df.schema[ts_col]
    if isinstance(col_dtype, polars.Datetime):
        date_series = df.get_column(ts_col).dt.convert_time_zone("UTC").dt.date().drop_nulls()
    elif isinstance(col_dtype, polars.String):
        date_series = (
            df.get_column(ts_col)
            .str.to_datetime(time_zone="UTC", strict=False)
            .dt.date()
            .drop_nulls()
        )
    else:
        return []
    return [val for val in date_series.unique().to_list() if isinstance(val, date)]


def _prepare_dataframe_for_csv_copy(
    raw_df: polars.DataFrame,
    columns: Sequence[str],
) -> polars.DataFrame:
    """Align DataFrame columns and cast Null-typed columns to String for zero-loop CSV COPY."""
    exprs: list[polars.Expr] = []
    for col in columns:
        if col not in raw_df.columns or isinstance(raw_df.schema[col], polars.Null):
            exprs.append(polars.lit(None, dtype=polars.String).alias(col))
        else:
            exprs.append(polars.col(col))
    return raw_df.select(exprs)


def _load_keys_into_table(
    conn: psycopg.Connection[Any],
    storage: MinIOStorage,
    table_name: str,
    columns: Sequence[str],
    conflict_columns: str | Sequence[str],
    keys: Sequence[str],
    *,
    upsert: bool = False,
    force_reload: bool = False,
    partition_ts_column: str | None = None,
    days_ahead: int = 7,
) -> dict[str, int]:
    """Load Bronze Parquet keys into raw.<table_name> via bulk CSV buffer COPY."""
    parquet_keys = [k for k in keys if k and k.endswith(".parquet")]
    if not parquet_keys:
        logger.info("no_parquet_files_to_load", table=f"raw.{table_name}")
        return {"rows_read": 0, "rows_inserted": 0, "files_skipped": 0}

    already_loaded = set() if force_reload else _get_loaded_keys(conn, parquet_keys)
    pending_keys = [k for k in parquet_keys if k not in already_loaded]
    files_skipped = len(parquet_keys) - len(pending_keys)

    if files_skipped:
        logger.info(
            "skipping_already_loaded_parquet_files",
            table=f"raw.{table_name}",
            files_skipped=files_skipped,
        )
    if not pending_keys:
        return {"rows_read": 0, "rows_inserted": 0, "files_skipped": files_skipped}

    col_identifiers = psycopg.sql.SQL(", ").join(psycopg.sql.Identifier(col) for col in columns)
    conflict_clause = _build_conflict_clause(columns, conflict_columns, upsert=upsert)
    tmp_ident = psycopg.sql.Identifier(f"tmp_{table_name}")
    target_ident = psycopg.sql.Identifier("raw", table_name)

    drop_tmp_stmt = psycopg.sql.SQL("DROP TABLE IF EXISTS {tmp};").format(tmp=tmp_ident)
    create_tmp_stmt = psycopg.sql.SQL(
        "CREATE TEMP TABLE {tmp} (LIKE {target} INCLUDING DEFAULTS) ON COMMIT DROP;"
    ).format(tmp=tmp_ident, target=target_ident)
    copy_stmt = psycopg.sql.SQL("COPY {tmp} ({cols}) FROM STDIN WITH (FORMAT CSV)").format(
        tmp=tmp_ident,
        cols=col_identifiers,
    )
    insert_stmt = psycopg.sql.SQL(
        "INSERT INTO {target} ({cols}) SELECT {cols} FROM {tmp} {conflict};"
    ).format(
        target=target_ident,
        cols=col_identifiers,
        tmp=tmp_ident,
        conflict=conflict_clause,
    )

    total_read = 0
    total_inserted = 0
    t_start = time.perf_counter()

    for key in pending_keys:
        raw_df = storage.read_parquet(key)
        df = _prepare_dataframe_for_csv_copy(raw_df, columns)
        rows_read = df.height
        total_read += rows_read

        if partition_ts_column is not None and rows_read > 0:
            batch_dates = _extract_utc_dates_from_df(df, partition_ts_column)
            if batch_dates:
                ensure_time_partitions(conn, days_ahead=days_ahead, extra_dates=batch_dates)

        with conn.transaction(), conn.cursor() as cur:
            inserted = 0
            if rows_read > 0:
                cur.execute(drop_tmp_stmt)
                cur.execute(create_tmp_stmt)
                buf = io.BytesIO()
                df.write_csv(buf, include_header=False)
                with cur.copy(copy_stmt) as copy:
                    copy.write(buf.getbuffer())

                cur.execute(insert_stmt)
                inserted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
                total_inserted += inserted
                cur.execute(drop_tmp_stmt)

            cur.execute(
                "INSERT INTO raw._loaded_files (s3_key, loaded_at_utc) "
                "VALUES (%s, NOW()) "
                "ON CONFLICT (s3_key) DO UPDATE SET loaded_at_utc = EXCLUDED.loaded_at_utc;",
                (key,),
            )

        logger.info(
            "loaded_bronze_parquet_to_raw",
            s3_key=key,
            table=f"raw.{table_name}",
            rows_read=rows_read,
            rows_inserted=inserted,
        )

    duration_ms = (time.perf_counter() - t_start) * 1000.0
    record_loader_table_metrics(
        table_name=table_name,
        rows_read=total_read,
        rows_inserted=total_inserted,
        copy_duration_ms=duration_ms,
    )

    return {
        "rows_read": total_read,
        "rows_inserted": total_inserted,
        "files_skipped": files_skipped,
    }


def load_bronze_to_raw(
    opensky_keys: Sequence[str] | None = None,
    metar_keys: Sequence[str] | None = None,
    airports_keys: Sequence[str] | None = None,
    settings: Settings | None = None,
    storage: MinIOStorage | None = None,
) -> dict[str, dict[str, int]]:
    """Load Bronze Parquet objects from MinIO into PostgreSQL raw tables idempotently."""
    cfg = settings or get_settings()
    store = storage or MinIOStorage(cfg)
    run_id = f"load_{uuid.uuid4().hex[:12]}"

    resolved_opensky = (
        list(opensky_keys) if opensky_keys is not None else store.list_keys("bronze/opensky/")
    )
    resolved_metar = (
        list(metar_keys) if metar_keys is not None else store.list_keys("bronze/metar/")
    )
    resolved_airports = (
        list(airports_keys) if airports_keys is not None else store.list_keys("bronze/airports/")
    )

    t0 = time.perf_counter()
    with psycopg.connect(cfg.postgres_dsn, autocommit=True) as conn:
        ensure_raw_schema(conn, days_ahead=cfg.partition_days_ahead)
        results = {
            "airports_reference": _load_keys_into_table(
                conn,
                store,
                "airports_reference",
                AIRPORTS_COLUMNS,
                "airport_icao",
                resolved_airports,
                upsert=True,
                force_reload=airports_keys is not None,
            ),
            "opensky_states": _load_keys_into_table(
                conn,
                store,
                "opensky_states",
                OPENSKY_COLUMNS,
                ("event_hash", "snapshot_ts_utc"),
                resolved_opensky,
                partition_ts_column="snapshot_ts_utc",
                days_ahead=cfg.partition_days_ahead,
            ),
            "metar_observations": _load_keys_into_table(
                conn,
                store,
                "metar_observations",
                METAR_COLUMNS,
                "event_hash",
                resolved_metar,
            ),
        }
        copy_duration_ms = (time.perf_counter() - t0) * 1000.0
        agg_read = sum(tbl["rows_read"] for tbl in results.values())
        agg_inserted = sum(tbl["rows_inserted"] for tbl in results.values())
        copy_rps = agg_read / max(copy_duration_ms / 1000.0, 1e-9) if agg_read > 0 else 0.0

        record_run_metric(
            run_id=run_id,
            component="loader",
            provider="postgres_copy_csv",
            status="success",
            rows_read=agg_read,
            rows_inserted=agg_inserted,
            copy_duration_ms=copy_duration_ms,
            copy_rows_per_sec=copy_rps,
            settings=cfg,
            conn=conn,
        )

    logger.info(
        "raw_warehouse_load_summary",
        run_id=run_id,
        copy_duration_ms=round(copy_duration_ms, 2),
        results=results,
    )
    return results


if __name__ == "__main__":
    summary = load_bronze_to_raw()
    print("Load summary:", summary)
