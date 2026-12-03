-- Singular test: fails if any telemetry record has a null or negative hub distance
select
    telemetry_sk,
    icao24,
    nearest_hub_icao,
    distance_to_hub_km
from {{ ref('fct_aircraft_telemetry') }}
where distance_to_hub_km is null
   or distance_to_hub_km < 0