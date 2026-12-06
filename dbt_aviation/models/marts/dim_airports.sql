{{
    config(
        indexes=[
            {'columns': ['airport_icao'], 'unique': True},
        ]
    )
}}

select
    airport_icao,
    airport_name,
    airport_type,
    iso_country,
    municipality,
    latitude_deg,
    longitude_deg,
    elevation_ft,
    is_target_hub
from {{ ref('stg_airports') }}
