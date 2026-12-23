select *
from {{ ref('mart_daily_route_reliability') }}
where ghost_rate not between 0 and 1
   or on_time_rate not between 0 and 1
   or bunching_rate not between 0 and 1