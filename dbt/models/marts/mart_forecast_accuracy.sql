select trade_date, area, count(*) as matched_intervals,
       sum(abs(actual_mw)) as absolute_actual_mwh,
       avg(abs(forecast_error_mw)) as mae_mw,
       sqrt(avg(forecast_error_mw * forecast_error_mw)) as rmse_mw,
       avg(forecast_error_mw) as bias_mw,
       100.0 * sum(abs(forecast_error_mw)) / nullif(sum(abs(actual_mw)), 0) as wape_percent
from {{ ref('int_forecast_actual') }}
group by trade_date, area
