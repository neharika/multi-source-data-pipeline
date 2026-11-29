with source as (

    select *
    from {{ source('saas_raw', 'subscription_events') }}

),

standardized as (

    select
        event_id,
        subscription_id,
        user_id,
        event_type,
        event_time,
        from_plan,
        to_plan,
        mrr_delta,
        account_id as source_customer_id,
        actor_user_id,
        seats_delta

    from source

)

select *
from standardized