-- Singular test: enforce 1 row per (icao24, snapshot_ts_utc) grain in fct_aircraft_telemetry
select
    icao24,
    snapshot_ts_utc,
    count(*) as row_count
from {{ ref('fct_aircraft_telemetry') }}
group by icao24, snapshot_ts_utc
having count(*) > 1
