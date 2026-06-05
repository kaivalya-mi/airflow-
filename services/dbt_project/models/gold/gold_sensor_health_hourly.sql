/*
  gold_sensor_health_hourly
  -------------------------
  Purpose : Per-sensor hourly health summary for the ops dashboard.
            Aggregates readings, anomaly counts, error rates, and
            geo-bounds (useful if sensors move).
*/

{{ config(materialized = 'table') }}

with silver as (
    select * from {{ ref('silver_sensor_readings') }}
),

agg as (
    select
        sensor_id,
        produced_hour                                   as window_hour,
        -- Volume
        count(*)                                        as reading_count,
        -- Temperature stats
        round(avg(temperature), 4)                      as avg_temp,
        round(min(temperature), 4)                      as min_temp,
        round(max(temperature), 4)                      as max_temp,
        round(stddev(temperature), 4)                   as std_temp,
        -- Humidity / pressure
        round(avg(humidity), 4)                         as avg_humidity,
        round(avg(pressure), 4)                         as avg_pressure,
        -- Battery
        round(min(battery_pct), 2)                      as min_battery_pct,
        round(avg(battery_pct), 2)                      as avg_battery_pct,
        -- Geo bounds (useful for mobile sensors)
        min(latitude)                                   as min_lat,
        max(latitude)                                   as max_lat,
        min(longitude)                                  as min_lon,
        max(longitude)                                  as max_lon,
        -- Health indicators
        sum(case when is_temp_anomaly then 1 else 0 end)    as anomaly_count,
        sum(case when is_battery_low  then 1 else 0 end)    as low_battery_count,
        sum(case when is_error        then 1 else 0 end)    as error_count,
        sum(case when is_warning      then 1 else 0 end)    as warning_count,
        -- Derived rates
        round(
            sum(case when is_error then 1 else 0 end)::numeric / nullif(count(*), 0) * 100,
            4
        )                                               as error_rate_pct,
        round(
            sum(case when is_temp_anomaly then 1 else 0 end)::numeric / nullif(count(*), 0) * 100,
            4
        )                                               as anomaly_rate_pct,
        -- Overall status: ERROR > WARN > OK
        case
            when sum(case when is_error then 1 else 0 end) > 0 then 'ERROR'
            when sum(case when is_warning then 1 else 0 end) > 0 then 'WARN'
            else 'OK'
        end                                             as window_status,
        current_timestamp                               as dbt_updated_at
    from silver
    group by sensor_id, produced_hour
)

select * from agg
