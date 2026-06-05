/*
  stg_market_ticks
  ----------------
  Bronze staging layer: direct views over raw_market_ticks table.
  Just light data type casting and timestamp handling.
*/

select
    event_id,
    event_type,
    symbol,
    cast(price as numeric(20,8)) as price,
    cast(bid as numeric(20,8)) as bid,
    cast(ask as numeric(20,8)) as ask,
    cast(volume as numeric(20,8)) as volume,
    exchange,
    produced_at::timestamptz as produced_at,
    ingested_at::timestamptz as ingested_at,
    source_file
from {{ source('bronze', 'raw_market_ticks') }}
