-- Keep each CAISO area distinct because these geographic aggregates can overlap.
select trade_date, area, count(*) as hourly_intervals,
       avg(demand_mw) as average_demand_mw,
       max(demand_mw) as peak_demand_mw,
       sum(demand_mw) as energy_mwh
from {{ ref('mart_hourly_demand') }}
group by trade_date, area
