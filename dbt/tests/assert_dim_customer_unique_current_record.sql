select
    source_system,
    source_customer_id,
    count(*) as current_record_count

from {{ ref('dim_customer') }}

where is_current = true

group by
    source_system,
    source_customer_id

having count(*) > 1