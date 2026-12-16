select trade_date, interval_start, interval_end, market_run_id, area, demand_mw,
       extract(hour from timezone('America/Los_Angeles', interval_start)) as local_hour,
       case when extract(isodow from timezone('America/Los_Angeles', interval_start)) between 1 and 5
                  and extract(hour from timezone('America/Los_Angeles', interval_start)) between 16 and 20
            then 'peak' else 'off_peak' end as analytical_peak_bucket
from {{ ref('int_hourly_demand_forecast') }}
