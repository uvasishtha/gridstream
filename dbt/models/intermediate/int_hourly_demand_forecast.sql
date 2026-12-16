select date_trunc('hour', interval_start) as interval_start,
       date_trunc('hour', interval_start) + interval '1 hour' as interval_end,
       trade_date, market_run_id, area,
       avg(demand_mw) as demand_mw,
       count(*) as source_intervals
from {{ ref('stg_demand_forecast') }}
where market_run_id = 'DAM'
group by 1, 2, 3, 4, 5
