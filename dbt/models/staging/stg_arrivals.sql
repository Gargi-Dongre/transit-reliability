select
    service_date,
    trip_id,
    route_id,
    direction_id,
    stop_id,
    stop_sequence,
    vehicle_id,
    arrival_time,
    scheduled_arrival,
    delay_seconds,
    delay_seconds between -60 and 360 as is_on_time
from {{ source('lake', 'gold_arrivals') }}