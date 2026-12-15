select trade_date, area, analytical_peak_bucket, count(*) as intervals,
       avg(demand_mw) as average_demand_mw
from {{ ref('mart_hourly_demand') }}
group by trade_date, area, analytical_peak_bucket
