select service_date, route_id, count(*) as n
from {{ ref('mart_daily_route_reliability') }}
group by 1, 2
having count(*) > 1