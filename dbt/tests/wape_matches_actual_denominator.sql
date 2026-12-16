select trade_date, area
from {{ ref('mart_forecast_accuracy') }}
where (absolute_actual_mwh = 0 and wape_percent is not null)
   or (absolute_actual_mwh > 0 and wape_percent is null)
