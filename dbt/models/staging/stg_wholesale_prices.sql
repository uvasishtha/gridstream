select interval_start, interval_end,
       timezone('America/Los_Angeles', interval_start)::date as trade_date,
       market_run_id, node, price_type, price_per_mwh, source, ingested_at
from {{ source('gridstream', 'wholesale_prices') }}
