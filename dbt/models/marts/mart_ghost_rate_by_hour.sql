select
    start_hour_local,
    count(*) as evaluated_trips,
    count_if(status = 'silent_ghost') as silent_ghosts,
    count_if(status = 'announced_cancellation') as announced_cancellations,
    cast(count_if(status = 'silent_ghost') as double) / count(*) as ghost_rate
from {{ ref('stg_trip_status') }}
where is_evaluated
group by 1