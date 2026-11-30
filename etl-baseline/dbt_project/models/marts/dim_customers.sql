with customers as (
    select * from {{ ref('stg_customers') }}
),

order_stats as (
    select
        customer_id,
        count(*) as order_count,
        sum(total_amount_usd) as lifetime_value_usd
    from {{ ref('fct_orders') }}
    group by customer_id
)

select
    c.customer_id,
    c.full_name,
    c.email,
    c.country,
    coalesce(s.order_count, 0) as order_count,
    coalesce(s.lifetime_value_usd, 0.0) as lifetime_value_usd
from customers c
left join order_stats s
    on c.customer_id = s.customer_id
