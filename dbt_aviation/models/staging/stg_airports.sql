{% set cleaned_hubs = namespace(items=[]) %}
{% for hub in env_var('TARGET_HUBS', 'WMKK,WSSS,WMKP,WMSA').split(',') %}
{% set code = hub.strip().upper() | replace("'", "") %}
{% if code %}
{% set cleaned_hubs.items = cleaned_hubs.items + [code] %}
{% endif %}
{% endfor %}

with source as (
    select * from {{ source('raw', 'airports_reference') }}
)

select
    upper(trim(airport_icao))::varchar(10) as airport_icao,
    trim(airport_name) as airport_name,
    trim(airport_type)::varchar(64) as airport_type,
    upper(trim(iso_country))::varchar(8) as iso_country,
    nullif(trim(municipality), '') as municipality,
    latitude_deg::double precision as latitude_deg,
    longitude_deg::double precision as longitude_deg,
    elevation_ft::double precision as elevation_ft,
    {% if cleaned_hubs.items %}
    (
        upper(trim(airport_icao)) in (
            {% for hub in cleaned_hubs.items %}
            '{{ hub }}'{% if not loop.last %}, {% endif %}
            {% endfor %}
        )
    ) as is_target_hub,
    {% else %}
    false as is_target_hub,
    {% endif %}
    ingested_at_utc::timestamptz as ingested_at_utc
from source
where
    airport_icao is not null
    and latitude_deg between -90 and 90
    and longitude_deg between -180 and 180
