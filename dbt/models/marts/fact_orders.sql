
{{
    config(
        materialized='table',
        alias='dbt_fact_orders'
    )
}}

with orders as (

    select *
    from {{ ref('stg_ecom_orders') }}

),

customers as (

    select *
    from {{ ref('dim_customer') }}

),

enriched_orders as (

    select
        orders.order_id,
        customers.customer_sk,
        orders.created_at,
        orders.status,
        orders.payment_status,
        cast(orders.subtotal as numeric(12,2)) as subtotal,
        cast(orders.discount as numeric(12,2)) as discount,
        cast(orders.tax as numeric(12,2)) as tax,
        cast(orders.shipping_fee as numeric(12,2)) as shipping_fee,
        cast(orders.total as numeric(12,2)) as total

    from orders

    inner join customers
        on customers.source_system = 'ecom'
        and customers.source_customer_id = orders.source_customer_id
        and orders.created_at >= customers.valid_from
        and (
            orders.created_at < customers.valid_to
            or customers.valid_to is null
        )

)

select *
from enriched_orders
