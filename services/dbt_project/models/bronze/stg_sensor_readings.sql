/*
  stg_sensor_readings
  -------------------
  Bronze staging layer: direct views over raw_sensor_readings table.
  Light data type casting and location extraction.
*/

select
    event_id,
    event_type,
    sensor_id,
    cast(temperature as numeric(10,4)) as temperature,
    cast(humidity as numeric(10,4)) as humidity,
    cast(pressure as numeric(10,4)) as pressure,
    cast(battery_pct as numeric(6,2)) as battery_pct,
    cast(lat as numeric(12,8)) as latitude,
    cast(lon as numeric(12,8)) as longitude,
    status,
    produced_at::timestamptz as produced_at,
    ingested_at::timestamptz as ingested_at,
    source_file
from {{ source('bronze', 'raw_sensor_readings') }}
