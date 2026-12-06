import argparse
import io
import json
import math
import statistics
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars
import psycopg

from aviation_ops.config import Settings, get_settings
from aviation_ops.ingestion.opensky import OPENSKY_POLARS_SCHEMA, parse_opensky_payload
from aviation_ops.ingestion.sinks import S3ParquetSink
from aviation_ops.storage import MinIOStorage
from aviation_ops.warehouse.loader import OPENSKY_COLUMNS, load_bronze_to_raw

DASHBOARD_SQL_QUERIES: tuple[str, ...] = (
    """
    SELECT t.telemetry_sk, t.icao24, COALESCE(t.callsign, t.icao24) AS display_callsign,
           t.nearest_hub_icao, t.snapshot_ts_utc, t.latitude_deg, t.longitude_deg,
           t.altitude_m, t.velocity_ms, t.vertical_rate_ms, t.flight_phase, t.distance_to_hub_km
    FROM marts.fct_aircraft_telemetry AS t
    WHERE t.snapshot_ts_utc >= NOW() - INTERVAL '24 hours'
      AND t.snapshot_ts_utc = (
          SELECT MAX(snapshot_ts_utc)
          FROM marts.fct_aircraft_telemetry
          WHERE snapshot_ts_utc >= NOW() - INTERVAL '24 hours'
      );
    """,
    """
    SELECT airport_icao, airport_name, iso_country, latitude_deg, longitude_deg, elevation_ft
    FROM marts.dim_airports
    WHERE is_target_hub IS TRUE
    ORDER BY airport_icao;
    """,
    """
    SELECT airport_icao, airport_name, obs_hour_utc, unique_aircraft_count,
           descending_count, climbing_count, cruising_count, ground_count,
           avg_approach_speed_ms, temp_c, wind_speed_kt, visibility_sm,
           flight_category, is_adverse_weather
    FROM marts.mart_hub_congestion_hourly
    ORDER BY obs_hour_utc ASC, airport_icao ASC;
    """,
    """
    WITH ranked AS (
        SELECT w.airport_icao, a.airport_name, w.obs_time_utc, w.temp_c,
               w.wind_speed_kt, w.visibility_sm, w.flight_category, w.raw_metar,
               ROW_NUMBER() OVER (PARTITION BY w.airport_icao ORDER BY w.obs_time_utc DESC) AS rn
        FROM marts.fct_weather_hourly AS w
        LEFT JOIN marts.dim_airports AS a ON w.airport_icao = a.airport_icao
    )
    SELECT airport_icao, airport_name, obs_time_utc, temp_c, wind_speed_kt,
           visibility_sm, flight_category, raw_metar
    FROM ranked
    WHERE rn = 1
    ORDER BY airport_icao;
    """,
)


class _InMemoryParquetSink:
    """In-memory Parquet sink measuring authentic Polars Parquet serialization without S3 I/O."""

    def __init__(self) -> None:
        self.buffers: dict[str, bytes] = {}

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
        if quarantined_rows:
            _ = "\n".join(json.dumps(r, default=str) for r in quarantined_rows)
        if not valid_rows:
            return None
        df = polars.DataFrame(valid_rows, schema=dict(schema))
        buf = io.BytesIO()
        df.write_parquet(buf)
        part = partition_ts_utc.astimezone(UTC).strftime("year=%Y/month=%m/day=%d")
        key = f"bronze/{source}/{part}/{file_prefix}_{batch_id}.parquet"
        self.buffers[key] = buf.getvalue()
        return key

    def emit_reference_dataframe(self, df: polars.DataFrame, *, key: str) -> str:
        buf = io.BytesIO()
        df.write_parquet(buf)
        self.buffers[key] = buf.getvalue()
        return key


def build_synthetic_opensky_payload(
    row_count: int,
    *,
    base_epoch: int = 1764914400,
) -> dict[str, Any]:
    """Generate deterministic 17-field OpenSky positional arrays (~1% quarantined rows)."""
    states: list[list[Any]] = []
    for idx in range(row_count):
        if idx % 100 == 99:
            states.append(
                [
                    f"bad{idx:05x}",
                    "ERR999  ",
                    "Malaysia",
                    base_epoch - 1,
                    base_epoch,
                    101.7,
                    95.0,
                    3000.0,
                    False,
                    180.0,
                    90.0,
                    0.0,
                    None,
                    3090.0,
                    "1200",
                    False,
                    0,
                ]
            )
            continue

        lat = 1.2 + (idx % 50) * 0.09
        lon = 100.1 + (idx % 45) * 0.09
        on_ground = idx % 10 == 0
        alt = 0.0 if on_ground else float(1200 + (idx % 25) * 400)
        vel = 8.0 if on_ground else float(95 + (idx % 30) * 5)
        vrate = 0.0 if on_ground else float(((idx % 7) - 3) * 2.1)
        states.append(
            [
                f"{idx + 1:06x}",
                f"BMK{idx % 9999:04d} ",
                "Malaysia" if idx % 2 == 0 else "Singapore",
                base_epoch - 1,
                base_epoch,
                lon,
                lat,
                alt,
                on_ground,
                vel,
                float((idx * 17) % 360),
                vrate,
                None,
                alt + 85.0,
                "7700" if idx == 0 else "2201",
                False,
                0,
            ]
        )

    return {"time": base_epoch, "states": states}


def _percentile(sorted_values: Sequence[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (len(sorted_values) - 1) * pct
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_values[low]
    weight = rank - low
    return sorted_values[low] * (1.0 - weight) + sorted_values[high] * weight


def _can_reach_warehouse(settings: Settings) -> bool:
    try:
        with (
            psycopg.connect(settings.postgres_dsn, connect_timeout=2) as conn,
            conn.cursor() as cur,
        ):
            cur.execute("SELECT 1;")
        storage = MinIOStorage(settings)
        storage.client.head_bucket(Bucket=storage.bucket)
        return True
    except Exception:
        return False


def run_benchmark_scale(
    row_count: int,
    *,
    offline: bool,
    query_iterations: int,
    settings: Settings,
) -> dict[str, Any]:
    """Benchmark a single scale tier (e.g. 10K, 100K, 1M rows)."""
    payload = build_synthetic_opensky_payload(row_count, base_epoch=1764914400 + row_count)
    batch_id = f"bench_{row_count}"

    if offline:
        mem_sink = _InMemoryParquetSink()
        t0 = time.perf_counter()
        valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id)
        key = mem_sink.emit_batch(
            "opensky",
            valid_rows,
            quarantined,
            schema=OPENSKY_POLARS_SCHEMA,
            batch_id=batch_id,
            partition_ts_utc=snapshot_ts,
            file_prefix="states",
        )
        ingest_ms = (time.perf_counter() - t0) * 1000.0
        ingest_rps = row_count / max(ingest_ms / 1000.0, 1e-9)

        assert key is not None
        raw_parquet = mem_sink.buffers[key]

        # Measure Parquet decode + zero-loop Polars write_csv(buf) buffer streaming stage
        t_copy = time.perf_counter()
        df = polars.read_parquet(io.BytesIO(raw_parquet)).select(list(OPENSKY_COLUMNS))
        csv_buf = io.BytesIO()
        df.write_csv(csv_buf, include_header=False)
        _ = csv_buf.getbuffer()
        copy_stage_ms = (time.perf_counter() - t_copy) * 1000.0
        copy_rps = df.height / max(copy_stage_ms / 1000.0, 1e-9)

        query_samples_ms: list[float] = []
        for _ in range(max(query_iterations, 1)):
            tq = time.perf_counter()
            max_ts = df["snapshot_ts_utc"].max()
            _ = df.filter(polars.col("snapshot_ts_utc") == max_ts)
            _ = df.group_by("on_ground").agg(
                polars.col("icao24").n_unique(),
                polars.col("velocity").mean(),
            )
            query_samples_ms.append((time.perf_counter() - tq) * 1000.0)
        query_samples_ms.sort()

        return {
            "rows": row_count,
            "mode": "offline",
            "valid_rows": len(valid_rows),
            "quarantined_rows": len(quarantined),
            "parquet_bytes": len(raw_parquet),
            "ingest_ms": round(ingest_ms, 2),
            "ingest_rows_per_sec": round(ingest_rps, 0),
            "copy_ms": round(copy_stage_ms, 2),
            "copy_rows_per_sec": round(copy_rps, 0),
            "dbt_build_ms": None,
            "query_p50_ms": round(statistics.median(query_samples_ms), 2),
            "query_p95_ms": round(_percentile(query_samples_ms, 0.95), 2),
        }

    storage = MinIOStorage(settings)
    s3_sink = S3ParquetSink(settings=settings, storage=storage)

    t0 = time.perf_counter()
    valid_rows, quarantined, snapshot_ts = parse_opensky_payload(payload, batch_id)
    key = s3_sink.emit_batch(
        "opensky",
        valid_rows,
        quarantined,
        schema=OPENSKY_POLARS_SCHEMA,
        batch_id=batch_id,
        partition_ts_utc=snapshot_ts,
        file_prefix="states",
    )
    ingest_ms = (time.perf_counter() - t0) * 1000.0
    ingest_rps = row_count / max(ingest_ms / 1000.0, 1e-9)

    t_copy = time.perf_counter()
    load_bronze_to_raw(
        opensky_keys=[key] if key else [],
        metar_keys=[],
        airports_keys=[],
        settings=settings,
        storage=storage,
    )
    copy_ms = (time.perf_counter() - t_copy) * 1000.0
    copy_rps = len(valid_rows) / max(copy_ms / 1000.0, 1e-9)

    from aviation_ops.orchestration.flows import _run_dbt_command

    t_dbt = time.perf_counter()
    _run_dbt_command(["build"], check=True)
    dbt_ms = (time.perf_counter() - t_dbt) * 1000.0

    query_samples_ms = []
    with psycopg.connect(settings.postgres_dsn) as conn, conn.cursor() as cur:
        for _ in range(max(query_iterations, 1)):
            tq = time.perf_counter()
            for sql_query in DASHBOARD_SQL_QUERIES:
                cur.execute(sql_query)
                _ = cur.fetchall()
            query_samples_ms.append((time.perf_counter() - tq) * 1000.0)
    query_samples_ms.sort()

    return {
        "rows": row_count,
        "mode": "live_warehouse",
        "valid_rows": len(valid_rows),
        "quarantined_rows": len(quarantined),
        "ingest_ms": round(ingest_ms, 2),
        "ingest_rows_per_sec": round(ingest_rps, 0),
        "copy_ms": round(copy_ms, 2),
        "copy_rows_per_sec": round(copy_rps, 0),
        "dbt_build_ms": round(dbt_ms, 2),
        "query_p50_ms": round(statistics.median(query_samples_ms), 2),
        "query_p95_ms": round(_percentile(query_samples_ms, 0.95), 2),
    }


def format_markdown_table(results: Sequence[dict[str, Any]]) -> str:
    mode = results[0]["mode"] if results else "offline"
    copy_col = "Postgres Bulk COPY" if mode == "live_warehouse" else "Parquet Read + write_csv()"
    query_col = "Dashboard SQL p95" if mode == "live_warehouse" else "Polars Frame p95 (Offline)"
    header = (
        "| Batch Scale | Ingest + Parquet (ms) | Ingest (rows/s) | "
        f"{copy_col} (ms) | {copy_col} (rows/s) | dbt build (ms) | {query_col} (ms) |"
    )
    lines = [
        f"### Pipeline Scale Benchmark ({mode})",
        "",
        header,
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for row in results:
        dbt_val = row["dbt_build_ms"]
        dbt_str = f"{dbt_val:,.1f}" if dbt_val is not None else "N/A (offline)"
        lines.append(
            f"| {row['rows']:,} | {row['ingest_ms']:,.1f} | {int(row['ingest_rows_per_sec']):,} | "
            f"{row['copy_ms']:,.1f} | {int(row['copy_rows_per_sec']):,} | "
            f"{dbt_str} | {row['query_p95_ms']:,.2f} |"
        )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark aviation-ops-lakehouse pipeline stages across row scales."
    )
    parser.add_argument(
        "--scales",
        default="10000,100000,1000000",
        help="Comma-separated batch row counts (default: 10000,100000,1000000).",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Force offline in-memory Parquet & CSV buffer benchmark without Docker services.",
    )
    parser.add_argument(
        "--query-iterations",
        type=int,
        default=15,
        help="Iterations used to compute p50/p95 query latencies.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write JSON benchmark results.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)

    scales = [int(part.strip()) for part in args.scales.split(",") if part.strip()]
    settings = get_settings()
    use_offline = args.offline or not _can_reach_warehouse(settings)
    if use_offline and not args.offline:
        print(
            "NOTE: PostgreSQL/MinIO not reachable; running in offline in-memory benchmark mode "
            "(start Docker via `make up` for full COPY + dbt build + Postgres marts p95 timings)."
        )

    results = [
        run_benchmark_scale(
            scale,
            offline=use_offline,
            query_iterations=args.query_iterations,
            settings=settings,
        )
        for scale in scales
    ]
    print(format_markdown_table(results))

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
