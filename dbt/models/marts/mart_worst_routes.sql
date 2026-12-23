with trips as (
    select route_id,
           count(*) as evaluated_trips,
           count_if(status = 'silent_ghost') as silent_ghosts
    from {{ ref('stg_trip_status') }}
    where is_evaluated
    group by 1
),
arr as (
    select route_id,
           count(*) as arrivals,
           approx_percentile(delay_seconds, 0.5) as median_delay_s,
           avg(case when is_on_time then 1.0 else 0.0 end) as on_time_rate
    from {{ ref('stg_arrivals') }}
    group by 1
),
bun as (
    select route_id,
           count(*) as headway_pairs,
           avg(case when is_bunched then 1.0 else 0.0 end) as bunching_rate
    from {{ ref('stg_bunching') }}
    group by 1
)
select
    a.route_id,
    r.route_short_name,
    r.route_long_name,
    a.arrivals,
    a.median_delay_s,
    a.on_time_rate,
    b.headway_pairs,
    b.bunching_rate,
    t.evaluated_trips,
    t.silent_ghosts,
    case when t.evaluated_trips > 0
         then cast(t.silent_ghosts as double) / t.evaluated_trips end as ghost_rate,
    rank() over (order by a.on_time_rate asc) as on_time_rank_worst,
    rank() over (order by b.bunching_rate desc) as bunching_rank_worst
from arr a
left join bun b on b.route_id = a.route_id
left join trips t on t.route_id = a.route_id
left join {{ ref('stg_routes') }} r on r.route_id = a.route_id
where a.arrivals >= 500