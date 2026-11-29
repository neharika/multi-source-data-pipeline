{{
    config(
        materialized='table',
        alias='dbt_fact_orders'
    )
}}

select
    order_id,
    customer_sk,
    created_at,
    status,
    payment_status,
    subtotal,
    discount,
    tax,
    shipping_fee,
    total

from {{ source('mart', 'fact_orders') }}