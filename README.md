# Live Aviation Operations & Flight Delay Lakehouse

An end-to-end batch & near-real-time data engineering lakehouse that monitors live airspace traffic and weather conditions across the **Southeast Asia / Malaysia–Singapore Corridor** (`WMKK` KLIA, `WSSS` Singapore Changi, `WMKP` Penang, `WMSA` Subang).

---

## 1. Problem Statement

Airport operations centers, airlines, and ground-handling teams need continuous visibility into airspace congestion around major hubs. Raw ADS-B aircraft transponder broadcasts arrive with real-world telemetry defects — blank callsigns, missing coordinates, impossible altitudes or velocities, and duplicate pings — while local weather conditions (low visibility, gusting winds, IFR ceilings reported via METAR) directly drive holding patterns and arrival delays.

This platform ingests live data from three public sources, enforces strict schema validation with dead-letter quarantine, persists immutable Bronze Parquet files in S3-compatible storage (MinIO), loads PostgreSQL idempotently, models a tested incremental Star Schema in dbt Core, and serves an operational Streamlit + Plotly dashboard querying only Gold `marts.*` tables.

---

## 2. System Architecture

```mermaid
flowchart TD
    A1["OpenSky Network REST API<br/>(Live ADS-B State Vectors)"] --> P["Prefect 3 Orchestration<br/>(aviation-ops-pipeline)"]
    A2["AviationWeather.gov API<br/>(Live Hourly METAR JSON)"] --> P
    A3["OurAirports Reference<br/>(Global ICAO CSV)"] --> P

    P --> V["Pydantic v2 Contracts<br/>+ SHA-256 Event Hashing"]
    V -->|Valid Rows| B["MinIO S3 Bronze Layer<br/>bronze/source/year=YYYY/month=MM/day=DD/*.parquet"]
    V -->|Rejected Rows| Q["MinIO Dead-Letter Quarantine<br/>quarantine/source/.../batch_id.jsonl"]

    B --> L["Idempotent Postgres COPY Loader<br/>(ON CONFLICT event_hash DO NOTHING)"]
    L --> R["PostgreSQL 16 raw.*<br/>opensky_states · metar_observations · airports_reference"]

    subgraph DBT["dbt Core Project (PostgreSQL)"]
        S["dbt Staging (Views)<br/>stg_opensky_states · stg_metar_observations · stg_airports"]
        I["dbt Intermediate (Incremental)<br/>int_aircraft_flight_phases (LAG Window)<br/>int_aircraft_nearest_hub (Haversine SQL)"]
        M["dbt Marts (Star Schema)<br/>dim_airports · dim_aircraft<br/>fct_aircraft_telemetry (incremental)<br/>fct_weather_hourly (incremental)<br/>mart_hub_congestion_hourly"]
        S --> I --> M
    end

    R --> S
    M --> D["Streamlit + Plotly Dashboard<br/>(Queries ONLY marts.*)"]

    CI["GitHub Actions CI (Offline)<br/>ruff · pytest · dbt parse"] -.->|Lint & Unit Tests| V
    CI -.->|Offline DAG Parse| DBT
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
- Python 3.11+
- Docker Desktop (running, with Docker Compose v2)

### One-Time Setup
```bash
cp .env.example .env
python -m venv .venv
# Activate .venv (Windows PowerShell: .\.venv\Scripts\Activate.ps1 | macOS/Linux: source .venv/bin/activate)
pip install -e ".[dev]"
```

### Run the Entire Platform in 3 Commands
```bash
# 1. Boot PostgreSQL 16 + MinIO and wait until services & aviation-lake bucket bootstrap finish
docker compose up -d --wait

# 2. Run the end-to-end Prefect pipeline (Bronze Parquet -> Postgres raw -> dbt build & tests)
python -m aviation_ops.orchestration.flows

# 3. Launch the live operational dashboard
streamlit run dashboard/app.py
```

### Quality Gates & Verification

Offline checks (lint + isolated unit tests + offline dbt DAG parse, matching GitHub Actions CI):
```bash
ruff check .
pytest -v
dbt parse --project-dir dbt_aviation --profiles-dir dbt_aviation
```

Warehouse dbt tests (requires PostgreSQL running and populated by step 2 above; the `dev` target in `dbt_aviation/profiles.yml` defaults to the `.env.example` credentials, `--target prod` strictly requires `POSTGRES_*` environment variables, and `Makefile` auto-loads `.env`):
```bash
dbt test --project-dir dbt_aviation --profiles-dir dbt_aviation
# Or via Make (automatically exports custom .env overrides):
make dbt-test
```

---

## 5. Data Quality & Quarantine Strategy

1. **Strict Ingestion Contracts (Pydantic v2):**
   - **OpenSky ADS-B:** Rejects blank/null `icao24`, coordinates outside `[-90, 90]` / `[-180, 180]`, `baro_altitude` outside `[-500, 20000]` m, and `velocity` outside `[0, 400]` m/s.
   - **AviationWeather METAR:** Rejects observations missing `icaoId` or `obsTime`, or with `temp_c` outside `[-90, 65]` °C. Normalizes string visibilities such as `"10+"` to floats.
2. **Dead-Letter Quarantine (Non-Blocking):** Malformed rows never crash valid records in the same batch. Every rejected record is written to `s3://aviation-lake/quarantine/{source}/year=YYYY/month=MM/day=DD/batch_{batch_id}.jsonl` with `batch_id`, `rejected_at_utc`, `error_reason`, and `raw_payload`.
3. **SHA-256 Idempotency:** Every raw event receives a deterministic 64-char SHA-256 `event_hash` computed from canonicalized lowercase/trimmed keys. Loading into PostgreSQL uses `COPY ... FROM STDIN` into a temp table followed by `INSERT ... ON CONFLICT (event_hash) DO NOTHING` inside a single transaction — re-running on identical Parquet files inserts `0` duplicates.
4. **dbt Warehouse Tests (36 Data Tests + 5 Native Unit Tests):** Primary key `not_null` & `unique`, foreign key `relationships` to `dim_airports` and `dim_aircraft`, `accepted_values` on `flight_phase` and `flight_category`, singular grain/bounds checks (`assert_valid_hub_distances.sql`, `assert_unique_congestion_grain.sql`, `assert_unique_telemetry_grain.sql`, `assert_valid_physical_bounds.sql`), `dbt source freshness` SLAs, and native dbt 1.8+ SQL `unit_tests`.

---

## 6. Trade-offs & Known Limitations

- **OpenSky Anonymous API Rate Limits:** Running without paid/authenticated OpenSky credentials enforces polling limits (~10s resolution and daily anonymous credit caps). In production, we would use OAuth2/authenticated OpenSky credentials or a commercial ADS-B feed (e.g., ADS-B Exchange / FlightAware Firehose) with scheduled intervals.
- **SQL Haversine vs. PostGIS Spatial Indexing:** Computing Haversine distances in pure SQL against 4 target hubs is fast and portable with zero Postgres extension dependencies. Scaling to thousands of global airports or geofenced approach polygons would warrant **PostGIS (`ST_DWithin` + GiST spatial indexes)** to avoid `O(aircraft × hubs)` scans.
- **Batch Micro-Polling (Prefect) vs. Streaming (Kafka/Redpanda):** Prefect micro-batch polling every 60+ seconds fits a lightweight local lakehouse and matches OpenSky's anonymous refresh cadence. True sub-second runway conflict alerting would require an event bus (Kafka/Redpanda) + stateful stream processing (Flink / Bytewax).
- **MinIO Container Registry Migration:** Because upstream MinIO removed free `minio/minio` images from Docker Hub, `docker-compose.yml` uses Chainguard's public, zero-login `cgr.dev/chainguard/minio:latest-dev` and `cgr.dev/chainguard/minio-client:latest-dev` images for frictionless portability on any machine.
- **Single-Node PostgreSQL vs. Distributed Lakehouse Engine:** PostgreSQL 16 + MinIO Parquet cleanly separates immutable object storage from relational analytics at regional scale. Multi-terabyte historical archives would migrate Bronze/Silver Parquet into **Apache Iceberg / Delta Lake** queried via DuckDB, Trino, or Snowflake.
