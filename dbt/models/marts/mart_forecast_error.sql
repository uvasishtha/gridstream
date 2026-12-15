select trade_date, area, count(*) as matched_intervals,
       avg(abs(forecast_error_mw)) as mae_mw,
       sqrt(avg(forecast_error_mw * forecast_error_mw)) as rmse_mw
from {{ ref('int_forecast_actual') }}
group by trade_date, area
