/*
  gold_market_ohlcv_hourly
  ------------------------
  Purpose  : OHLCV (Open/High/Low/Close/Volume) candlestick aggregates per
             symbol per hour. This is the canonical "serving" table for
             dashboards, ML feature stores, and downstream APIs.

  Materialization : table (full rebuild each run – aggregates are idempotent
                   and relatively fast given Silver is already filtered)
*/

{{ config(
    materialized = 'table',
    indexes = [
        {'columns': ['symbol', 'candle_hour'], 'unique': true},
    ]
) }}

with silver as (
    select * from {{ ref('silver_market_ticks') }}
),

ohlcv as (
    select
        symbol,
        produced_hour                                   as candle_hour,
        exchange,
        -- Open = price of first tick in the hour
        first_value(price) over (
            partition by symbol, produced_hour, exchange
            order by produced_at
            rows between unbounded preceding and unbounded following
        )                                               as open_price,
        max(price)                                      as high_price,
        min(price)                                      as low_price,
        -- Close = price of last tick in the hour
        last_value(price) over (
            partition by symbol, produced_hour, exchange
            order by produced_at
            rows between unbounded preceding and unbounded following
        )                                               as close_price,
        sum(volume)                                     as total_volume,
        count(*)                                        as tick_count,
        avg(spread)                                     as avg_spread,
        avg(spread_pct)                                 as avg_spread_pct,
        min(produced_at)                                as period_start,
        max(produced_at)                                as period_end
    from silver
    group by symbol, produced_hour, exchange, price, produced_at
),

deduplicated as (
    select distinct
        symbol,
        candle_hour,
        exchange,
        open_price,
        high_price,
        low_price,
        close_price,
        total_volume,
        tick_count,
        round(avg_spread, 8)                            as avg_spread,
        round(avg_spread_pct, 6)                        as avg_spread_pct,
        period_start,
        period_end,
        round((close_price - open_price) / nullif(open_price, 0) * 100, 4)
                                                        as candle_return_pct,
        current_timestamp                               as dbt_updated_at
    from ohlcv
)

select * from deduplicated
