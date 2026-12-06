{{
    config(
        materialized='incremental',
        unique_key=['event_hash', 'snapshot_ts_utc'],
        incremental_strategy='merge',
        partition_by_column='snapshot_ts_utc',
        pre_hook="{{ ensure_model_partitions(this, 'snapshot_ts_utc', days_ahead=7) }}",
        post_hook="{{ ensure_model_partitions(this, 'snapshot_ts_utc', days_ahead=7) }}",
        indexes=[
            {'columns': ['event_hash', 'snapshot_ts_utc'], 'unique': True},
            {'columns': ['snapshot_ts_utc']},
            {'columns': ['nearest_hub_icao', 'snapshot_hour_utc']},
        ]
    )
}}

with
{% if is_incremental() %}
cutoff as (
    select
        coalesce(
            max(snapshot_ts_utc) - interval '15 minutes',
            '1970-01-01'::timestamptz
        ) as lookback_cutoff_utc
    from {{ this }}
),
{% endif %}

flight_phases as (
    select *
    from {{ ref('int_aircraft_flight_phases') }}
    {% if is_incremental() %}
    where snapshot_ts_utc >= (select c.lookback_cutoff_utc from cutoff as c)
    {% endif %}
),

nearest_hubs as (
    select *
    from {{ ref('int_aircraft_nearest_hub') }}
    {% if is_incremental() %}
    where snapshot_ts_utc >= (select c.lookback_cutoff_utc from cutoff as c)
    {% endif %}
)

select
    fp.event_hash as telemetry_sk,
    fp.event_hash,
    fp.icao24,
    fp.callsign,
    nh.nearest_hub_icao,
    fp.snapshot_ts_utc,
    fp.snapshot_hour_utc,
    fp.latitude_deg,
    fp.longitude_deg,
    fp.altitude_m,
    fp.velocity_ms,
    fp.vertical_rate_ms,
    fp.heading_deg,
    fp.on_ground,
    fp.flight_phase,
    nh.distance_to_hub_km
from flight_phases as fp
inner join nearest_hubs as nh
    on
        fp.event_hash = nh.event_hash
        and fp.snapshot_ts_utc = nh.snapshot_ts_utc
