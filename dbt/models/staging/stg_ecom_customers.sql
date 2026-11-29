
with source as (

    select *
    from {{ source('ecom_raw', 'customers') }}

),

standardized as (

    select
        customer_id as source_customer_id,
        trim(concat_ws(' ', first_name, last_name)) as customer_name,
        created_at,
        dob,
        gender,
        primary_email,
        primary_phone,
        country,
        state,
        city,
        is_email_verified,
        is_phone_verified,
        marketing_opt_in,
        lifecycle_stage,
        acquisition_channel,
        source,
        utm_campaign,
        utm_medium,
        utm_source

    from source

)

select *
from standardized
