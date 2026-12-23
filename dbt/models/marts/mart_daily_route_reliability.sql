with trips as (
    select service_date, route_id,
           count(*) as evaluated_trips,
           count_if(status = 'silent_ghost') as silent_ghosts,
           count_if(status = 'announced_cancellation') as announced_cancellations
    from {{ ref('stg_trip_status') }}
    where is_evaluated
    group by 1, 2
),
arr as (
    select service_date, route_id,
           count(*) as arrivals,
           approx_percentile(delay_seconds, 0.5) as median_delay_s,
           approx_percentile(delay_seconds, 0.9) as p90_delay_s,
           avg(case when is_on_time then 1.0 else 0.0 end) as on_time_rate
    from {{ ref('stg_arrivals') }}
    group by 1, 2
),
bun as (
    select service_date, route_id,
           count(*) as headway_pairs,
           count_if(is_bunched) as bunched_pairs
    from {{ ref('stg_bunching') }}
    group by 1, 2
),
keys as (
    select service_date, route_id from trips
    union select service_date, route_id from arr
    union select service_date, route_id from bun
)
select
    k.service_date,
    k.route_id,
    r.route_short_name,
    r.route_long_name,
    coalesce(t.evaluated_trips, 0) as evaluated_trips,
    coalesce(t.silent_ghosts, 0) as silent_ghosts,
    coalesce(t.announced_cancellations, 0) as announced_cancellations,
    case when t.evaluated_trips > 0
         then cast(t.silent_ghosts as double) / t.evaluated_trips end as ghost_rate,
    a.arrivals,
    a.median_delay_s,
    a.p90_delay_s,
    a.on_time_rate,
    b.headway_pairs,
    b.bunched_pairs,
    case when b.headway_pairs > 0
         then cast(b.bunched_pairs as double) / b.headway_pairs end as bunching_rate
from keys k
left join trips t on t.service_date = k.service_date and t.route_id = k.route_id
left join arr a on a.service_date = k.service_date and a.route_id = k.route_id
left join bun b on b.service_date = k.service_date and b.route_id = k.route_id
left join {{ ref('stg_routes') }} r on r.route_id = k.route_id