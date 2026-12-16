select trade_date, market_run_id, node, price_type, count(*) as hourly_intervals,
       avg(price_per_mwh) as average_price_per_mwh,
       min(price_per_mwh) as minimum_price_per_mwh,
       max(price_per_mwh) as maximum_price_per_mwh
from {{ ref('mart_hourly_prices') }}
group by trade_date, market_run_id, node, price_type
