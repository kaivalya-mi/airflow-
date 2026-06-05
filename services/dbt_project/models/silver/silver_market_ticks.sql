/*
  silver_market_ticks
  -------------------
  Purpose  : Deduplicated, enriched market tick table.
             - Deduplication by event_id (producer can retry, so duplicates
               will appear in bronze)
             - Spread (ask - bid) computed
             - price_change_pct relative to the previous tick for the same
               symbol within the same hour (window function)

  Materialization : incremental, unique_key = event_id
                    Airflow runs this after every MinIO-to-Postgres load cycle.
                    The `lookback_days` var guards against late-arriving data.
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
            order by ingested_at desc    -- keep the latest ingest if retried
        ) as row_num
    from {{ ref('stg_market_ticks') }}

    {% if is_incremental() %}
    -- Only process records produced in the last N days to keep the query fast
    where produced_at >= now() - interval '{{ var("lookback_days") }} days'
    {% endif %}
),

base as (
    select * from deduped where row_num = 1
),

enriched as (
    select
        event_id,
        symbol,
        price,
        bid,
        ask,
        volume,
        exchange,
        produced_at,
        ingested_at,
        source_file,
        date_trunc('hour', produced_at)::timestamp as produced_hour,
        produced_at::date                           as produced_date,
        -- Derived metrics
        round(ask - bid, 8)                             as spread,
        round((ask - bid) / nullif(price, 0) * 100, 6) as spread_pct,
        -- Previous tick price within the same hour per symbol (for pct change)
        lag(price) over (
            partition by symbol, date_trunc('hour', produced_at)
            order by produced_at
        )                                               as prev_price,
        round(
            (price - lag(price) over (
                partition by symbol, date_trunc('hour', produced_at)
                order by produced_at
            )) / nullif(lag(price) over (
                partition by symbol, date_trunc('hour', produced_at)
                order by produced_at
            ), 0) * 100,
            6
        )                                               as price_change_pct
    from base
)

select * from enriched
