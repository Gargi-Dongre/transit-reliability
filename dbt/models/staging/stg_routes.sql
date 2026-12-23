select route_id, route_short_name, route_long_name
from {{ source('lake', 'gtfs_routes') }}
where route_type = '3'