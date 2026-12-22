select
    payment_id,
    claim_id,
    payment_date,
    amount as payment_amount,
    method as payment_method
from {{ source('silver', 'payments') }}
