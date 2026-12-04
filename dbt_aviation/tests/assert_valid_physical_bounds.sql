-- Singular test: verify physical telemetry and weather bounds in Gold marts
select
    'fct_aircraft_telemetry' as source_model,
    telemetry_sk as record_key
from {{ ref('fct_aircraft_telemetry') }}
where (altitude_m is not null and (altitude_m < -500.0 or altitude_m > 20000.0))
   or (velocity_ms is not null and (velocity_ms < 0.0 or velocity_ms > 400.0))

union all

select
    'fct_weather_hourly' as source_model,
    weather_sk as record_key
from {{ ref('fct_weather_hourly') }}
where (temp_c is not null and (temp_c < -90.0 or temp_c > 65.0))
   or (wind_speed_kt is not null and wind_speed_kt < 0.0)
   or (visibility_sm is not null and visibility_sm < 0.0)
