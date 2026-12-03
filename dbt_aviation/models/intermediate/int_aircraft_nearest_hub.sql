with aircraft as (
    select
        event_hash,
        latitude_deg,
        longitude_deg
    from {{ ref('stg_opensky_states') }}
),

target_hubs as (
    select
        airport_icao,
        latitude_deg as hub_lat_deg,
        longitude_deg as hub_lon_deg
    from {{ ref('stg_airports') }}
    where is_target_hub is true
),

distances as (
    select
        a.event_hash,
        h.airport_icao as nearest_hub_icao,
        2 * 6371.0 * asin(
            sqrt(
                least(
                    1.0,
                    greatest(
                        0.0,
                        power(sin(radians(h.hub_lat_deg - a.latitude_deg) / 2.0), 2)
                        + cos(radians(a.latitude_deg))
                        * cos(radians(h.hub_lat_deg))
                        * power(sin(radians(h.hub_lon_deg - a.longitude_deg) / 2.0), 2)
                    )
                )
            )
        ) as distance_to_hub_km
    from aircraft as a
    cross join target_hubs as h
),

ranked as (
    select
        event_hash,
        nearest_hub_icao,
        round(distance_to_hub_km::numeric, 2)::double precision as distance_to_hub_km,
        row_number() over (
            partition by event_hash
            order by distance_to_hub_km asc, nearest_hub_icao asc
        ) as rn
    from distances
)

select
    event_hash,
    nearest_hub_icao,
    distance_to_hub_km
from ranked
where rn = 1