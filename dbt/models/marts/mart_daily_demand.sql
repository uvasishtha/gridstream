-- CA ISO-TAC provides the system series. Do not sum overlapping subareas.
select trade_date, area, count(*) as hourly_intervals,
       avg(demand_mw) as average_demand_mw,
       max(demand_mw) as peak_demand_mw,
       sum(demand_mw) as energy_mwh
from {{ ref('stg_demand_forecast') }}
where area = 'CA ISO-TAC' and market_run_id = 'DAM'
group by trade_date, area
