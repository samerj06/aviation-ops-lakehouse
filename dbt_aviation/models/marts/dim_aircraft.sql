{{
    config(
        indexes=[
            {'columns': ['icao24'], 'unique': True},
        ]
    )
}}

with telemetry as (
    select * from {{ ref('stg_opensky_states') }}
),

latest_meta as (
    select
        icao24,
        origin_country,
        row_number() over (
            partition by icao24
            order by snapshot_ts_utc desc, event_hash desc
        ) as rn
    from telemetry
),

latest_callsign as (
    select
        icao24,
        callsign,
        row_number() over (
            partition by icao24
            order by snapshot_ts_utc desc, event_hash desc
        ) as rn
    from telemetry
    where callsign is not null
),

bounds as (
    select
        icao24,
        min(snapshot_ts_utc) as first_seen_utc,
        max(snapshot_ts_utc) as last_seen_utc
    from telemetry
    group by icao24
)

select
    b.icao24,
    m.origin_country,
    c.callsign as latest_callsign,
    b.first_seen_utc,
    b.last_seen_utc
from bounds as b
inner join latest_meta as m
    on b.icao24 = m.icao24
   and m.rn = 1
left join latest_callsign as c
    on b.icao24 = c.icao24
   and c.rn = 1