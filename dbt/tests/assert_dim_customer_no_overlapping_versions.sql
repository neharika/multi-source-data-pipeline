with customer_versions as (

    select
        customer_sk,
        source_system,
        source_customer_id,
        valid_from,
        valid_to,

        lead(valid_from) over (
            partition by source_system, source_customer_id
            order by valid_from, customer_sk
        ) as next_valid_from

    from {{ ref('dim_customer') }}

)

select
    customer_sk,
    source_system,
    source_customer_id,
    valid_from,
    valid_to,
    next_valid_from

from customer_versions

where
    next_valid_from is not null
    and (
        valid_to is null
        or valid_to > next_valid_from
    )