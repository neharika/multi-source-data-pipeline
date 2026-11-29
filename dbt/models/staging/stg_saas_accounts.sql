with source as (

    select *
    from {{ source('saas_raw', 'accounts') }}

),

standardized as (

    select
        account_id as source_customer_id,
        name as customer_name,
        account_type,
        industry,
        employee_count,
        country,
        signup_date,
        acquisition_channel

    from source

)

select *
from standardized