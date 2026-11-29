select
    order_id,
    count(*) as row_count

from {{ ref('fact_orders') }}

group by order_id

having count(*) > 1