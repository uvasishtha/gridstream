select f.interval_start, f.trade_date, f.area, f.market_run_id,
       f.demand_mw as forecast_mw, a.demand_mw as actual_mw,
       f.demand_mw - a.demand_mw as forecast_error_mw
from {{ ref('stg_demand_forecast') }} f
inner join {{ ref('stg_actual_demand') }} a
    on f.interval_start = a.interval_start and f.area = a.area
where f.market_run_id = 'DAM'
