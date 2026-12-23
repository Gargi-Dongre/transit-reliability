select
    service_date,
    trip_id,
    route_id,
    direction_id,
    scheduled_start,
    scheduled_end,
    status,
    hour(scheduled_start at time zone 'America/New_York') as start_hour_local,
    status <> 'not_evaluated' as is_evaluated
from {{ source('lake', 'gold_trip_status') }}