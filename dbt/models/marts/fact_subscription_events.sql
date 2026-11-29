{{
    config(
        materialized='table',
        alias='dbt_fact_subscription_events'
    )
}}

select
    event_id,
    customer_sk,
    subscription_id,
    user_id,
    actor_user_id,
    event_type,
    event_time,
    from_plan,
    to_plan,
    mrr_delta,
    seats_delta

from {{ source('mart', 'fact_subscription_events') }}