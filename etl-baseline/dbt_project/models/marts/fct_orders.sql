with orders as (
    select * from {{ ref('stg_orders') }}
),

payments as (
    select
        order_id,
        sum(amount_usd) as total_amount_usd
    from {{ ref('stg_payments') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.status,
    coalesce(p.total_amount_usd, 0.0) as total_amount_usd
from orders o
left join payments p
    on o.order_id = p.order_id
