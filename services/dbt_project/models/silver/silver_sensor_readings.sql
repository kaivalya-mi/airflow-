/*
  silver_sensor_readings
  ----------------------
  Purpose : Deduplicated sensor readings with statistical anomaly detection.
            - Z-score computed per sensor over a rolling 1-hour window
            - is_anomaly flag set when |z_score| > 3
            - Battery low flag for alerting pipelines
*/

{{ config(
    materialized = 'incremental',
    unique_key   = 'event_id',
    incremental_strategy = 'merge',
    on_schema_change = 'append_new_columns',
) }}

with deduped as (
    select
        *,
        row_number() over (
            partition by event_id
            order by ingested_at desc
        ) as row_num
    from {{ ref('stg_sensor_readings') }}

    {% if is_incremental() %}
    where produced_at >= now() - interval '{{ var("lookback_days") }} days'
    {% endif %}
),

base as (
    select * from deduped where row_num = 1
),

with_stats as (
    select
        *,
        avg(temperature) over (
            partition by sensor_id
            order by produced_at
            range between interval '1 hour' preceding and current row
        )                                               as temp_rolling_avg_1h,
        stddev(temperature) over (
            partition by sensor_id
            order by produced_at
            range between interval '1 hour' preceding and current row
        )                                               as temp_rolling_std_1h
    from base
),

enriched as (
    select
        event_id,
        sensor_id,
        temperature,
        humidity,
        pressure,
        battery_pct,
        latitude,
        longitude,
        status,
        produced_at,
        ingested_at,
        source_file,
        date_trunc('hour', produced_at)::timestamp as produced_hour,
        produced_at::date                           as produced_date,
        -- Z-score anomaly detection
        temp_rolling_avg_1h,
        temp_rolling_std_1h,
        round(
            (temperature - temp_rolling_avg_1h)
            / nullif(temp_rolling_std_1h, 0),
            4
        )                                               as temp_z_score,
        case
            when abs(
                (temperature - temp_rolling_avg_1h)
                / nullif(temp_rolling_std_1h, 0)
            ) > 3 then true
            else false
        end                                             as is_temp_anomaly,
        -- Operational flags
        battery_pct < 20                                as is_battery_low,
        status = 'ERROR'                                as is_error,
        status = 'WARN'                                 as is_warning
    from with_stats
)

select * from enriched
