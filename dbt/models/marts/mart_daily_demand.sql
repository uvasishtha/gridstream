-- CA ISO-TAC provides the system series. Do not sum overlapping subareas.
select trade_date, area, count(*) as hourly_intervals,
       avg(demand_mw) as average_demand_mw,
       max(demand_mw) as peak_demand_mw,
       sum(demand_mw) as energy_mwh
from {{ ref('mart_hourly_demand') }}
where area = 'CA ISO-TAC'
group by trade_date, area
