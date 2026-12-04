-- Singular test: enforce 1 row per (airport_icao, obs_hour_utc) grain in mart_hub_congestion_hourly
select
    airport_icao,
    obs_hour_utc,
    count(*) as row_count
from {{ ref('mart_hub_congestion_hourly') }}
group by airport_icao, obs_hour_utc
having count(*) > 1
