select
    customer_id,
    full_name,
    email,
    country,
    created_at::timestamp as created_at
from {{ source('raw_ecommerce', 'raw_customers') }}
