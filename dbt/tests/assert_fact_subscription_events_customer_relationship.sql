select
    f.event_id,
    f.customer_sk

from {{ ref('fact_subscription_events') }} as f

left join {{ ref('dim_customer') }} as d
    on f.customer_sk = d.customer_sk

where d.customer_sk is null