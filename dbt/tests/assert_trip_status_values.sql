select status, count(*) as n
from {{ ref('stg_trip_status') }}
where status not in ('observed', 'announced_cancellation', 'silent_ghost', 'not_evaluated')
group by 1