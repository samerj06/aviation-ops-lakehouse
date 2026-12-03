with telemetry as (
    select * from {{ ref('stg_opensky_states') }}
),

with_lag as (
    select
        *,
        lag(altitude_m) over (
            partition by icao24
            order by snapshot_ts_utc
        ) as prev_altitude_m
    from telemetry
)

select
    event_hash,
    batch_id,
    snapshot_ts_utc,
    snapshot_hour_utc,
    icao24,
    callsign,
    origin_country,
    time_position_utc,
    last_contact_utc,
    latitude_deg,
    longitude_deg,
    altitude_m,
    prev_altitude_m,
    on_ground,
    velocity_ms,
    heading_deg,
    vertical_rate_ms,
    case
        when on_ground is true then 'GROUND'
        when vertical_rate_ms > 1.5 then 'CLIMB'
        when vertical_rate_ms < -1.5 then 'DESCENT'
        when vertical_rate_ms is null and (altitude_m - prev_altitude_m) > 30 then 'CLIMB'
        when vertical_rate_ms is null and (altitude_m - prev_altitude_m) < -30 then 'DESCENT'
        else 'CRUISE'
    end as flight_phase,
    ingested_at_utc
from with_lag