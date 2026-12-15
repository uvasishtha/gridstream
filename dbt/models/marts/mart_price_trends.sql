select trade_date, market_run_id, node, price_type, count(*) as intervals,
       avg(price_per_mwh) as average_price_per_mwh,
       min(price_per_mwh) as minimum_price_per_mwh,
       max(price_per_mwh) as maximum_price_per_mwh
from {{ ref('stg_wholesale_prices') }}
group by trade_date, market_run_id, node, price_type
