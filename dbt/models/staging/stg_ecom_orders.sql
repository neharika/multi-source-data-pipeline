with source as (

    select *
    from {{ source('ecom_raw', 'orders') }}

),

standardized as (

    select
        order_id,
        order_number,
        created_at,
        customer_id as source_customer_id,
        session_id,
        cart_id,
        price_list_id,
        status,
        subtotal,
        discount,
        tax,
        shipping_fee,
        total,
        payment_status,
        shipping_address_id,
        billing_address_id,
        applied_coupon_id,
        applied_promo_id

    from source

)

select *
from standardized