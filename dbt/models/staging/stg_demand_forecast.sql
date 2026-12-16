select interval_start, interval_end,
       timezone('America/Los_Angeles', interval_start)::date as trade_date,
       market_run_id, area, demand_mw, source, ingested_at
from {{ source('gridstream', 'demand_forecast') }}
