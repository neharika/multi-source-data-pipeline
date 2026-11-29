select
    event_id,
    count(*) as row_count

from {{ ref('fact_subscription_events') }}

group by event_id

having count(*) > 1