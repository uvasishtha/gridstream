with hourly as (
    select date_trunc('hour', interval_start) as interval_start,
           date_trunc('hour', interval_start) + interval '1 hour' as interval_end,
           trade_date, market_run_id, node, price_type, avg(price_per_mwh) as price_per_mwh,
           count(*) as source_intervals
    from {{ ref('stg_wholesale_prices') }}
    group by 1, 2, 3, 4, 5, 6
)
select interval_start, interval_end, trade_date, market_run_id, node, price_type,
       price_per_mwh, source_intervals,
       price_per_mwh - lag(price_per_mwh) over (
           partition by market_run_id, node, price_type order by interval_start
       ) as change_from_previous_interval
from hourly
