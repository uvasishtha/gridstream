select trade_date, market_run_id, node, price_type, count(*) as hourly_intervals,
       avg(price_per_mwh) as average_price_per_mwh,
       min(price_per_mwh) as minimum_price_per_mwh,
       max(price_per_mwh) as maximum_price_per_mwh,
       stddev_pop(price_per_mwh) as price_volatility_stddev_per_mwh,
       coalesce(max(abs(change_from_previous_interval)), 0) as largest_hourly_price_change_per_mwh,
       count(*) filter (where abs(change_from_previous_interval) >= 100) as large_hourly_changes
from {{ ref('mart_hourly_prices') }}
group by trade_date, market_run_id, node, price_type
