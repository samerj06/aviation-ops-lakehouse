{{
    config(
        materialized='incremental',
        unique_key=['event_hash', 'snapshot_ts_utc'],
        incremental_strategy='merge',
        partition_by_column='snapshot_ts_utc',
        pre_hook="{{ ensure_model_partitions(this, 'snapshot_ts_utc', days_ahead=7) }}",
        post_hook="{{ ensure_model_partitions(this, 'snapshot_ts_utc', days_ahead=7) }}",
        indexes=[
            {'columns': ['snapshot_ts_utc']},
            {'columns': ['event_hash', 'snapshot_ts_utc'], 'unique': True},
        ]
    )
}}

with
{% if is_incremental() %}
cutoff as (
    select
        coalesce(
            max(snapshot_ts_utc) - interval '30 minutes',
            '1970-01-01'::timestamptz
        ) as lag_context_cutoff_utc,
        coalesce(
            max(snapshot_ts_utc) - interval '15 minutes',
            '1970-01-01'::timestamptz
        ) as lookback_cutoff_utc
    from {{ this }}
),
{% endif %}

telemetry as (
    select *
    from {{ ref('stg_opensky_states') }}
    {% if is_incremental() %}
    where snapshot_ts_utc >= (select c.lag_context_cutoff_utc from cutoff as c)
    {% endif %}
),

with_lag as (
    select
        *,
        lag(altitude_m) over (
            partition by icao24
            order by snapshot_ts_utc, event_hash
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
{% if is_incremental() %}
where snapshot_ts_utc >= (select c.lookback_cutoff_utc from cutoff as c)
{% endif %}
