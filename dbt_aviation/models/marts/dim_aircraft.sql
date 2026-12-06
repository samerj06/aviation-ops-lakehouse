{{
    config(
        materialized='incremental',
        unique_key='icao24',
        incremental_strategy='merge',
        indexes=[
            {'columns': ['icao24'], 'unique': True},
        ]
    )
}}

with
{% if is_incremental() %}
cutoff as (
    select
        coalesce(
            max(last_seen_utc) - interval '15 minutes',
            '1970-01-01'::timestamptz
        ) as lookback_cutoff_utc
    from {{ this }}
),
{% endif %}

telemetry as (
    select *
    from {{ ref('stg_opensky_states') }}
    {% if is_incremental() %}
    where snapshot_ts_utc >= (select c.lookback_cutoff_utc from cutoff as c)
    {% endif %}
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
),

incoming as (
    select
        b.icao24,
        m.origin_country,
        c.callsign,
        b.first_seen_utc,
        b.last_seen_utc
    from bounds as b
    inner join latest_meta as m
        on
            b.icao24 = m.icao24
            and m.rn = 1
    left join latest_callsign as c
        on
            b.icao24 = c.icao24
            and c.rn = 1
)

{% if is_incremental() %}
select
    incoming.icao24,
    case
        when
            existing.last_seen_utc is not null
            and incoming.last_seen_utc < existing.last_seen_utc
            then existing.origin_country
        else incoming.origin_country
    end as origin_country,
    case
        when
            existing.last_seen_utc is not null
            and incoming.last_seen_utc < existing.last_seen_utc
            then coalesce(existing.latest_callsign, incoming.callsign)
        else coalesce(incoming.callsign, existing.latest_callsign)
    end as latest_callsign,
    least(existing.first_seen_utc, incoming.first_seen_utc) as first_seen_utc,
    greatest(existing.last_seen_utc, incoming.last_seen_utc) as last_seen_utc
from incoming
left join {{ this }} as existing
    on incoming.icao24 = existing.icao24
{% else %}
select
    icao24,
    origin_country,
    callsign as latest_callsign,
    first_seen_utc,
    last_seen_utc
from incoming
{% endif %}
