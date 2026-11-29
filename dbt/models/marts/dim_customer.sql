{{
    config(
        materialized='table',
        alias='dbt_dim_customer'
    )
}}

select
    customer_sk,
    source_system,
    source_customer_id,
    customer_name,
    email,
    country,
    city,
    industry,
    employee_count,
    account_type,
    lifecycle_stage,
    acquisition_channel,
    valid_from,
    valid_to,
    is_current

from {{ source('mart', 'dim_customer') }}