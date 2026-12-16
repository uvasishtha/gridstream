select date_trunc('hour', interval_start) as interval_start,
       date_trunc('hour', interval_start) + interval '1 hour' as interval_end,
       trade_date, area, avg(demand_mw) as demand_mw,
       count(*) as source_intervals,
       extract(hour from timezone('America/Los_Angeles', date_trunc('hour', interval_start))) as local_hour,
       extract(isodow from timezone('America/Los_Angeles', date_trunc('hour', interval_start))) as local_day_of_week
from {{ ref('stg_actual_demand') }}
group by 1, 2, 3, 4
