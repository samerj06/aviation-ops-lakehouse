{{
    config(
        materialized='incremental',
        unique_key=['airport_icao', 'obs_hour_utc'],
        incremental_strategy='merge',
        indexes=[
            {'columns': ['airport_icao', 'obs_hour_utc'], 'unique': True},
            {'columns': ['obs_hour_utc', 'airport_icao']},
        ]
    )
}}

with
{% if is_incremental() %}
cutoff as (
    select
        coalesce(
            max(obs_hour_utc) - interval '3 hours',
            '1970-01-01'::timestamptz
        ) as lookback_hour_utc
    from {{ this }}
),
{% endif %}

hub_traffic as (
    select
        nearest_hub_icao as airport_icao,
        snapshot_hour_utc as obs_hour_utc,
        count(distinct icao24) as unique_aircraft_count,
        count(distinct case when flight_phase = 'DESCENT' then icao24 end) as descending_count,
        count(distinct case when flight_phase = 'CLIMB' then icao24 end) as climbing_count,
        count(distinct case when flight_phase = 'CRUISE' then icao24 end) as cruising_count,
        count(distinct case when flight_phase = 'GROUND' then icao24 end) as ground_count,
        round(
            avg(case when flight_phase = 'DESCENT' then velocity_ms end)::numeric,
            2
        )::double precision as avg_approach_speed_ms
    from {{ ref('fct_aircraft_telemetry') }}
    where
        distance_to_hub_km <= 50.0
        {% if is_incremental() %}
        and snapshot_ts_utc >= (select c.lookback_hour_utc from cutoff as c)
        and snapshot_hour_utc >= (select c.lookback_hour_utc from cutoff as c)
        {% endif %}
    group by nearest_hub_icao, snapshot_hour_utc
),

weather as (
    select *
    from {{ ref('fct_weather_hourly') }}
    {% if is_incremental() %}
    where obs_hour_utc >= (select c.lookback_hour_utc from cutoff as c)
    {% endif %}
),

airports as (
    select
        airport_icao,
        airport_name
    from {{ ref('dim_airports') }}
)

select
    coalesce(t.airport_icao, w.airport_icao) as airport_icao,
    a.airport_name,
    coalesce(t.obs_hour_utc, w.obs_hour_utc) as obs_hour_utc,
    coalesce(t.unique_aircraft_count, 0) as unique_aircraft_count,
    coalesce(t.descending_count, 0) as descending_count,
    coalesce(t.climbing_count, 0) as climbing_count,
    coalesce(t.cruising_count, 0) as cruising_count,
    coalesce(t.ground_count, 0) as ground_count,
    t.avg_approach_speed_ms,
    w.temp_c,
    w.wind_speed_kt,
    w.visibility_sm,
    w.flight_category,
    case
        when w.airport_icao is null then null
        when
            w.flight_category in ('MVFR', 'IFR', 'LIFR')
            or w.wind_speed_kt >= 15.0
            or w.visibility_sm < 5.0
            then true
        when
            w.flight_category = 'UNKNOWN'
            and w.wind_speed_kt is null
            and w.visibility_sm is null
            then null
        else false
    end as is_adverse_weather
from hub_traffic as t
full outer join weather as w
    on
        t.airport_icao = w.airport_icao
        and t.obs_hour_utc = w.obs_hour_utc
left join airports as a
    on coalesce(t.airport_icao, w.airport_icao) = a.airport_icao
