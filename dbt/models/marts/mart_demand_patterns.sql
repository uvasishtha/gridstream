select area, local_day_of_week, local_hour, count(*) as observations,
       avg(demand_mw) as average_demand_mw,
       quantile_cont(demand_mw, 0.5) as median_demand_mw,
       quantile_cont(demand_mw, 0.9) as p90_demand_mw
from {{ ref('mart_hourly_actual_demand') }}
group by area, local_day_of_week, local_hour
