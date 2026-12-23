with r as (
    select
        w.route_id, w.route_short_name, w.route_long_name,
        w.arrivals, w.on_time_rate, w.median_delay_s,
        w.headway_pairs, w.bunching_rate,
        w.evaluated_trips, w.silent_ghosts, w.ghost_rate,
        e.route_median_income, e.route_mean_income,
        e.tracts_served, e.stops, e.stops_with_income
    from {{ ref('mart_worst_routes') }} w
    join {{ source('lake', 'equity_route_income') }} e on e.route_id = w.route_id
    where e.route_median_income is not null
)
select *, ntile(4) over (order by route_median_income) as income_quartile
from r