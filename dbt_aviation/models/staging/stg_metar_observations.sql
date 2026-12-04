with source as (
    select * from {{ source('raw', 'metar_observations') }}
),

normalized as (
    select
        trim(event_hash)::varchar(64) as event_hash,
        batch_id::varchar(64) as batch_id,
        upper(trim(icao_id))::varchar(10) as airport_icao,
        obs_time_utc::timestamptz as obs_time_utc,
        date_trunc('hour', obs_time_utc::timestamptz) as obs_hour_utc,
        temp_c::double precision as temp_c,
        wind_speed_kt::double precision as wind_speed_kt,
        visibility_sm::double precision as visibility_sm,
        -- Emit 'UNKNOWN' rather than fabricating 'VFR' when both flight_category and
        -- visibility_sm are absent. Note: visibility_sm thresholds are a visibility-only
        -- fallback when upstream fltCat is missing (cloud ceilings are not parsed here).
        coalesce(
            nullif(upper(trim(flight_category)), ''),
            case
                when visibility_sm is null then 'UNKNOWN'
                when visibility_sm < 1.0 then 'LIFR'
                when visibility_sm < 3.0 then 'IFR'
                when visibility_sm <= 5.0 then 'MVFR'
                else 'VFR'
            end
        )::varchar(16) as flight_category,
        trim(raw_metar) as raw_metar,
        ingested_at_utc::timestamptz as ingested_at_utc
    from source
    where icao_id is not null
      and obs_time_utc is not null
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by airport_icao, obs_hour_utc
            order by obs_time_utc desc, ingested_at_utc desc
        ) as row_num
    from normalized
)

select
    event_hash,
    batch_id,
    airport_icao,
    obs_time_utc,
    obs_hour_utc,
    temp_c,
    wind_speed_kt,
    visibility_sm,
    flight_category,
    raw_metar,
    ingested_at_utc
from deduplicated
where row_num = 1