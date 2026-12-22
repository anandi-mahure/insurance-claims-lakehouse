select
    policy_id,
    customer_id,
    product,
    start_date,
    end_date,
    annual_premium,
    updated_at
from {{ source('silver', 'policies') }}
