import logging
from typing import Sequence

import psycopg

from aviation_ops.config import Settings, get_settings
from aviation_ops.storage import MinIOStorage

logger = logging.getLogger(__name__)

DDL_STATEMENTS: tuple[str, ...] = (
    "CREATE SCHEMA IF NOT EXISTS raw;",
    """
    CREATE TABLE IF NOT EXISTS raw.opensky_states (
        event_hash CHAR(64) PRIMARY KEY,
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
        ingested_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,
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
        event_hash CHAR(64) PRIMARY KEY,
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
)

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


def ensure_raw_schema(conn: psycopg.Connection) -> None:
    """Create the raw schema and target tables idempotently."""
    with conn.transaction():
        with conn.cursor() as cur:
            for stmt in DDL_STATEMENTS:
                cur.execute(stmt)


def _get_loaded_keys(
    conn: psycopg.Connection,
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


def _build_conflict_clause(columns: Sequence[str], conflict_column: str, upsert: bool) -> str:
    """Build ON CONFLICT DO NOTHING or DO UPDATE SET clause for raw table loads."""
    if not upsert:
        return f"ON CONFLICT ({conflict_column}) DO NOTHING"
    update_columns = [col for col in columns if col != conflict_column]
    set_assignments = ", ".join(f"{col} = EXCLUDED.{col}" for col in update_columns)
    return (
        f"ON CONFLICT ({conflict_column}) DO UPDATE SET "
        f"{set_assignments}, ingested_at_utc = NOW()"
    )


def _load_keys_into_table(
    conn: psycopg.Connection,
    storage: MinIOStorage,
    table_name: str,
    columns: Sequence[str],
    conflict_column: str,
    keys: Sequence[str],
    *,
    upsert: bool = False,
    force_reload: bool = False,
) -> dict[str, int]:
    """Load Bronze Parquet keys into raw.<table_name> atomically with raw._loaded_files ledger."""
    parquet_keys = [k for k in keys if k and k.endswith(".parquet")]
    if not parquet_keys:
        logger.info("No Parquet files to load for raw.%s", table_name)
        return {"rows_read": 0, "rows_inserted": 0, "files_skipped": 0}

    already_loaded = set() if force_reload else _get_loaded_keys(conn, parquet_keys)
    pending_keys = [k for k in parquet_keys if k not in already_loaded]
    files_skipped = len(parquet_keys) - len(pending_keys)

    if files_skipped:
        logger.info(
            "Skipping %d already-loaded Parquet file(s) for raw.%s",
            files_skipped,
            table_name,
        )
    if not pending_keys:
        return {"rows_read": 0, "rows_inserted": 0, "files_skipped": files_skipped}

    col_list = ", ".join(columns)
    conflict_clause = _build_conflict_clause(columns, conflict_column, upsert=upsert)
    tmp_table = f"tmp_{table_name}"
    total_read = 0
    total_inserted = 0

    for key in pending_keys:
        df = storage.read_parquet(key).select(columns)
        rows_read = df.height
        total_read += rows_read

        with conn.transaction():
            with conn.cursor() as cur:
                inserted = 0
                if rows_read > 0:
                    cur.execute(
                        f"CREATE TEMP TABLE {tmp_table} "
                        f"(LIKE raw.{table_name} INCLUDING DEFAULTS) ON COMMIT DROP;"
                    )
                    with cur.copy(f"COPY {tmp_table} ({col_list}) FROM STDIN") as copy:
                        for row in df.iter_rows():
                            copy.write_row(row)

                    cur.execute(
                        f"INSERT INTO raw.{table_name} ({col_list}) "
                        f"SELECT {col_list} FROM {tmp_table} "
                        f"{conflict_clause};"
                    )
                    inserted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
                    total_inserted += inserted

                cur.execute(
                    "INSERT INTO raw._loaded_files (s3_key, loaded_at_utc) "
                    "VALUES (%s, NOW()) "
                    "ON CONFLICT (s3_key) DO UPDATE SET loaded_at_utc = EXCLUDED.loaded_at_utc;",
                    (key,),
                )

        logger.info(
            "Loaded %s -> raw.%s (rows_read=%d, rows_inserted=%d)",
            key,
            table_name,
            rows_read,
            inserted,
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

    resolved_opensky = (
        list(opensky_keys) if opensky_keys is not None else store.list_keys("bronze/opensky/")
    )
    resolved_metar = (
        list(metar_keys) if metar_keys is not None else store.list_keys("bronze/metar/")
    )
    resolved_airports = (
        list(airports_keys) if airports_keys is not None else store.list_keys("bronze/airports/")
    )

    with psycopg.connect(cfg.postgres_dsn) as conn:
        ensure_raw_schema(conn)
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
                "event_hash",
                resolved_opensky,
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

    logger.info("Raw warehouse load summary: %s", results)
    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    summary = load_bronze_to_raw()
    print("Load summary:", summary)
