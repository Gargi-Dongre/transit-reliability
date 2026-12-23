select
    b.route_id,
    b.direction_id,
    b.stop_id,
    s.stop_name,
    s.stop_lat,
    s.stop_lon,
    count(*) as headway_pairs,
    count_if(b.is_bunched) as bunched_pairs,
    avg(case when b.is_bunched then 1.0 else 0.0 end) as bunching_rate
from {{ ref('stg_bunching') }} b
left join {{ ref('stg_stops') }} s on s.stop_id = b.stop_id
group by 1, 2, 3, 4, 5, 6
having count(*) >= 20