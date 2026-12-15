select interval_start, interval_end,
       timezone('America/Los_Angeles', interval_start)::date as trade_date,
       area, demand_mw, source, ingested_at
from {{ source('gridstream', 'actual_demand') }}
