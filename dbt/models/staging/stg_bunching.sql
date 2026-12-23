select *
from {{ source('lake', 'gold_bunching') }}
where scheduled_headway_s >= 300