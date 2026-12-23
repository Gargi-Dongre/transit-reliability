select
    income_quartile,
    count(*) as routes,
    min(route_median_income) as min_route_income,
    max(route_median_income) as max_route_income,
    sum(arrivals * on_time_rate) / sum(arrivals) as on_time_rate,
    approx_percentile(median_delay_s, 0.5) as typical_route_median_delay_s,
    sum(headway_pairs * bunching_rate) / nullif(sum(headway_pairs), 0) as bunching_rate,
    cast(sum(silent_ghosts) as double) / nullif(sum(evaluated_trips), 0) as ghost_rate,
    sum(evaluated_trips) as evaluated_trips,
    sum(arrivals) as arrivals
from {{ ref('mart_route_equity') }}
group by 1