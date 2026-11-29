
{{
    config(
        materialized='table',
        alias='dbt_fact_subscription_events'
    )
}}

with events as (

    select *
    from {{ ref('stg_saas_subscription_events') }}

),

customers as (

    select *
    from {{ ref('dim_customer') }}

),

enriched_events as (

    select
        events.event_id,
        customers.customer_sk,
        events.subscription_id,
        events.user_id,
        events.actor_user_id,
        events.event_type,
        events.event_time,
        events.from_plan,
        events.to_plan,
        cast(events.mrr_delta as numeric(12,2)) as mrr_delta,
        events.seats_delta

    from events

    inner join customers
        on customers.source_system = 'saas'
        and customers.source_customer_id = events.source_customer_id
        and (events.event_time AT TIME ZONE 'UTC') >= customers.valid_from
        and (
            (events.event_time AT TIME ZONE 'UTC') < customers.valid_to
            or customers.valid_to is null
        )

)

select *
from enriched_events
