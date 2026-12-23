select *
from {{ ref('stg_arrivals') }}
where abs(delay_seconds) > 10800