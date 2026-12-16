with actual_hourly as (
    select date_trunc('hour', interval_start) as interval_start, area,
           avg(demand_mw) as actual_mw
    from {{ ref('stg_actual_demand') }}
    group by 1, 2
)
select f.interval_start, f.trade_date, f.area, f.market_run_id,
       f.demand_mw as forecast_mw, a.actual_mw,
       f.demand_mw - a.actual_mw as forecast_error_mw
from {{ ref('int_hourly_demand_forecast') }} f
inner join actual_hourly a
    on f.interval_start = a.interval_start and f.area = a.area
