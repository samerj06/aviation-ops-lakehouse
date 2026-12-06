{{
    config(
        materialized='incremental',
        unique_key='weather_sk',
        incremental_strategy='merge',
        indexes=[
            {'columns': ['weather_sk'], 'unique': True},
            {'columns': ['obs_hour_utc']},
            {'columns': ['airport_icao', 'obs_time_utc']},
        ]
    )
}}

with metar as (
    select * from {{ ref('stg_metar_observations') }}
)

select
    md5(
        airport_icao || '|' || to_char(obs_hour_utc at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS')
    ) as weather_sk,
    airport_icao,
    obs_hour_utc,
    obs_time_utc,
    temp_c,
    wind_speed_kt,
    visibility_sm,
    flight_category,
    raw_metar
from metar
{% if is_incremental() %}
where
    obs_hour_utc >= (
        select
            coalesce(
                max(existing.obs_hour_utc) - interval '2 hours',
                '1970-01-01'::timestamptz
            )
        from {{ this }} as existing
    )
{% endif %}
