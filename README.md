# Live Aviation Operations & Flight Delay Lakehouse

An end-to-end batch & near-real-time data engineering lakehouse that monitors live airspace traffic and weather conditions across the **Southeast Asia / Malaysia–Singapore Corridor** (`WMKK` KLIA, `WSSS` Singapore Changi, `WMKP` Penang, `WMSA` Subang) — with configurable presets scaling to **16+ Asia-Pacific hubs**.

---

## 1. Problem Statement

Airport operations centers, airlines, and ground-handling teams need continuous visibility into airspace congestion around major hubs. Raw ADS-B aircraft transponder broadcasts arrive with real-world telemetry defects — blank callsigns, missing coordinates, impossible altitudes or velocities, and duplicate pings — while local weather conditions (low visibility, gusting winds, IFR ceilings reported via METAR) directly drive holding patterns and arrival delays.

This platform ingests live data from public aviation feeds, enforces strict Pydantic v2 contracts with non-blocking dead-letter quarantine, routes validated batches through a pluggable `IngestionSink` into immutable Bronze Parquet files in S3-compatible storage (MinIO), loads PostgreSQL 16 idempotently using parameterized `psycopg.sql` `COPY` operations, models a tested incremental Star Schema in dbt Core, and serves an operational Streamlit + Plotly dashboard querying only Gold `marts.*` tables.

---

## 2. System Architecture

```mermaid
flowchart TD
    A1["ADS-B State Vectors<br/>(OpenSky OAuth2 / adsb.lol / airplanes.live)"] --> H["Unified HTTP Client<br/>(Retry-After + Jittered Backoff)"]
    A2["AviationWeather.gov API<br/>(Live Hourly METAR JSON)"] --> H
    A3["OurAirports Reference<br/>(Global ICAO CSV)"] --> H
    A4["Recorded 6h Squall Seed<br/>(data/recorded_squall — make demo)"] -.-> V

    H --> V["Pydantic v2 17-Field Contracts<br/>+ Canonical SHA-256 Event Hashing"]
    V --> SINK["IngestionSink Protocol<br/>(S3ParquetSink)"]
    SINK -->|Valid Rows| B["MinIO S3 Bronze Layer<br/>bronze/source/year=YYYY/month=MM/day=DD/*.parquet"]
    SINK -->|Rejected Rows| Q["MinIO Dead-Letter Quarantine<br/>quarantine/source/.../batch_id.jsonl"]
    Q -.-> CLI["CLI Quarantine Inspector<br/>(aviation-ops quarantine inspect)"]

    B --> L["Idempotent Postgres COPY Loader<br/>(psycopg.sql Identifiers + _loaded_files Ledger)"]
    L --> R["PostgreSQL 16 raw.*<br/>opensky_states · metar_observations · airports_reference"]

    subgraph DBT["dbt Core Project (PostgreSQL)"]
        S["dbt Staging (Views)<br/>stg_opensky_states · stg_metar_observations · stg_airports"]
        I["dbt Intermediate (Incremental Merge)<br/>int_aircraft_flight_phases (LAG Window)<br/>int_aircraft_nearest_hub (Haversine SQL)"]
        M["dbt Marts (Star Schema)<br/>dim_airports · dim_aircraft<br/>fct_aircraft_telemetry (incremental)<br/>fct_weather_hourly (incremental)<br/>mart_hub_congestion_hourly"]
        S --> I --> M
    end

    R --> S
    M --> D["Streamlit + Plotly Dashboard<br/>(Queries ONLY marts.*)"]

    CI["GitHub Actions CI (uv.lock)<br/>ruff · mypy --strict · sqlfluff · pytest · dbt parse"] -.->|Static & Unit Gates| V
    CI -.->|SQL Lint & DAG Parse| DBT
```

---

## 3. Data Model & Grain Table (Gold / `marts` Layer)

| Table Name | Materialization | Exact Grain | Key Columns & Business Logic |
| --- | --- | --- | --- |
| `marts.dim_airports` | `table` | 1 row per airport ICAO code | `airport_icao` (PK), `airport_name`, `iso_country`, `latitude_deg`, `longitude_deg`, `elevation_ft`, `is_target_hub` |
| `marts.dim_aircraft` | `table` | 1 row per unique transponder `icao24` | `icao24` (PK), `origin_country`, `latest_callsign`, `first_seen_utc`, `last_seen_utc` |
| `marts.fct_aircraft_telemetry` | `incremental` (`merge`) | 1 row per `(icao24, snapshot_ts_utc)` | `telemetry_sk` (PK), `icao24` (FK), `nearest_hub_icao` (FK), `altitude_m`, `velocity_ms`, `vertical_rate_ms`, `on_ground`, `flight_phase` (`GROUND`, `CLIMB`, `CRUISE`, `DESCENT`), `distance_to_hub_km` |
| `marts.fct_weather_hourly` | `incremental` (`merge`) | 1 row per `(airport_icao, obs_hour_utc)` | `weather_sk` (PK), `airport_icao` (FK), `temp_c`, `wind_speed_kt`, `visibility_sm`, `flight_category` (`VFR`, `MVFR`, `IFR`, `LIFR`, `UNKNOWN`), `raw_metar` |
| `marts.mart_hub_congestion_hourly` | `table` | 1 row per `(airport_icao, obs_hour_utc)` | Joins `fct_aircraft_telemetry` (`distance_to_hub_km <= 50`) + `fct_weather_hourly`: `unique_aircraft_count`, `descending_count`, `climbing_count`, `cruising_count`, `ground_count`, `avg_approach_speed_ms`, `flight_category`, `is_adverse_weather` |

---

## 4. Quickstart (3 Commands After Setup)

### Prerequisites
- Python 3.11+ and [`uv`](https://docs.astral.sh/uv/) (recommended; standard `venv` + `pip` also supported)
- Docker Desktop (running, with Docker Compose v2)

### One-Time Setup
```bash
cp .env.example .env
uv sync --frozen --extra dev
```

### Run the Entire Platform in 3 Commands
```bash
# 1. Boot PostgreSQL 16 + MinIO (digest-pinned) and bootstrap s3://aviation-lake
docker compose up -d --wait

# 2. Run the end-to-end Prefect pipeline (live APIs -> Bronze Parquet -> Postgres raw -> dbt build)
uv run python -m aviation_ops.orchestration.flows
# Or replay a deterministic 6-hour multi-hub monsoon squall dataset offline in ~15 seconds:
# make demo

# 3. Launch the live operational dashboard
uv run streamlit run dashboard/app.py
```

### Operational Utilities & Quality Gates

```bash
# Replay 6-hour recorded monsoon squall offline (VFR -> MVFR -> IFR -> LIFR -> VFR + squawk 7700)
make demo

# Inspect dead-letter quarantine logs in MinIO
make quarantine-inspect
uv run aviation-ops quarantine inspect --source opensky --limit 10 --json

# Run pipeline scale benchmark across 10K, 100K, and 1M rows
make benchmark

# Static analysis, strict typing, SQL linting, unit tests, and offline dbt parse
make lint
make test
cd dbt_aviation && uv run dbt parse --profiles-dir .
```

---

## 5. Data Quality, Security & Quarantine Strategy

1. **Strict Ingestion Contracts (Pydantic v2):**
   - **ADS-B State Vectors (17-Field OpenSky + Normalized `adsb.lol` / `airplanes.live`):** Rejects boolean numeric coercion, blank/null `icao24`, coordinates outside `[-90, 90]` / `[-180, 180]`, `baro_altitude` outside `[-500, 20000]` m, `geo_altitude` outside `[-500, 25000]` m, and `velocity` outside `[0, 400]` m/s while preserving emergency `squawk` (`7700`/`7600`) codes.
   - **AviationWeather METAR:** Rejects observations missing `icaoId` or `obsTime`, or with `temp_c` outside `[-90, 65]` °C. Parses fractional IFR visibilities (`"1/2"`, `"1 1/2"`, `"M1/4SM"`, `"10+"`) and partitions Bronze S3 keys by `obs_time_utc` to eliminate midnight UTC wall-clock drift.
2. **Dead-Letter Quarantine (Non-Blocking):** Malformed rows never block valid records in the same batch. Rejected records are written to `s3://aviation-lake/quarantine/{source}/year=YYYY/month=MM/day=DD/batch_{batch_id}.jsonl` with `batch_id`, `rejected_at_utc`, `error_reason`, and `raw_payload`, and can be audited via `aviation-ops quarantine inspect`.
3. **SHA-256 `TEXT` Idempotency & Parameterized SQL:** Every raw event receives a canonical 64-char SHA-256 `event_hash` stored as `TEXT PRIMARY KEY`. `loader.py` constructs dynamic table/column identifiers exclusively via `psycopg.sql.Identifier`, tracks processed objects in `raw._loaded_files`, URL-encodes DSN credentials via `urllib.parse.quote_plus`, and refuses default secrets when `APP_ENV=prod`.
4. **Automated Static, SQL & Warehouse Quality Gates:** Locked `uv.lock` (`dbt-core>=1.8,<1.12`), extended Ruff rules (`E`, `F`, `I`, `B`, `UP`, `SIM`, `PTH`, `RUF`), `mypy --strict`, `sqlfluff` (`postgres` dialect), 54 `pytest` unit & transpiled SQL tests, 36 dbt data tests, and 5 native dbt SQL unit tests.

---

## 6. Baseline Scale Benchmark Metrics

Measured via `scripts/benchmark_pipeline.py --scales 10000,100000,1000000` (Python 3.11.9, Polars 2.2, Pydantic v2.14, 17-field ADS-B vectors with 1% quarantined rows):

| Batch Scale | Ingest + Validation + Parquet (ms) | Ingest Throughput (rows/s) | Parquet Read + `iter_rows()` (ms) | Row-Tuple Stream (rows/s) | Polars Frame Query p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **10,000** | 126.4 | 79,125 | 23.2 | 426,516 | 2.07 |
| **100,000** | 1,245.7 | 80,276 | 115.6 | 856,550 | 6.24 |
| **1,000,000** | 18,986.9 | 52,668 | 1,454.3 | 680,740 | 91.63 |

*(Run `make benchmark` with Docker Compose services active to additionally record live PostgreSQL `COPY`, `dbt build`, and `marts.*` SQL p95 latencies on your host hardware.)*

---

## 7. Trade-offs & Known Limitations

- **ADS-B Polling Cadence vs. Event Streaming:** `ADSB_PROVIDER` supports OpenSky OAuth2 client credentials alongside high-rate `adsb.lol` / `airplanes.live` endpoints (`multi` failover) routed through the `IngestionSink` protocol, but execution still runs as micro-batches rather than continuous sub-5-second Kafka/Redpanda stream consumers.
- **Full-Rebuild Gold Dimension/Mart & Unpartitioned Postgres Heaps:** Intermediate and fact tables (`fct_aircraft_telemetry`, `fct_weather_hourly`) use lookback-aware `merge` incrementals, whereas `dim_aircraft` and `mart_hub_congestion_hourly` materialize as full `table` rebuilds and `raw.*` tables remain unpartitioned heaps with row-by-row `iter_rows()` `COPY`.
- **SQL Haversine vs. PostGIS Spatial Indexing:** Computing clamped Haversine distances in pure SQL is fast across 4–16 regional hubs with zero extension dependencies; scaling to hundreds/thousands of airports or terminal approach polygons warrants PostGIS `GEOGRAPHY` + GiST KNN indexing.
- **Single-Node PostgreSQL vs. Hot/Cold Iceberg Lakehouse:** Multi-billion-row historical retention would pair a rolling partitioned PostgreSQL/PostGIS hot store with S3 Apache Iceberg + DuckDB cold storage.
