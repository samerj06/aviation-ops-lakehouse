with source as (
    select * from {{ source('raw', 'opensky_states') }}
),

cleaned as (
    select
        event_hash::text as event_hash,
        batch_id::varchar(64) as batch_id,
        snapshot_ts_utc::timestamptz as snapshot_ts_utc,
        date_trunc('hour', snapshot_ts_utc::timestamptz) as snapshot_hour_utc,
        lower(trim(icao24))::varchar(16) as icao24,
        nullif(upper(trim(callsign)), '')::varchar(32) as callsign,
        trim(origin_country)::varchar(128) as origin_country,
        case
            when time_position is not null then to_timestamp(time_position)
        end as time_position_utc,
        to_timestamp(last_contact) as last_contact_utc,
        latitude::double precision as latitude_deg,
        longitude::double precision as longitude_deg,
        baro_altitude::double precision as altitude_m,
        geo_altitude::double precision as geo_altitude_m,
        on_ground::boolean as on_ground,
        velocity::double precision as velocity_ms,
        true_track::double precision as heading_deg,
        vertical_rate::double precision as vertical_rate_ms,
        nullif(trim(squawk), '')::varchar(16) as squawk,
        spi::boolean as spi,
        position_source::smallint as position_source,
        ingested_at_utc::timestamptz as ingested_at_utc
    from source
    where
        icao24 is not null
        and trim(icao24) <> ''
        and latitude between -90 and 90
        and longitude between -180 and 180
)

select * from cleaned
