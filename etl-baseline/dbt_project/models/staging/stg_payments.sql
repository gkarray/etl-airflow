select
    payment_id,
    order_id,
    payment_method,
    amount_cents::numeric / 100.0 as amount_usd,
    paid_at::timestamp as paid_at
from {{ source('raw_ecommerce', 'raw_payments') }}
