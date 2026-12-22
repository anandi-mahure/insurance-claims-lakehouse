select
    customer_id,
    first_name || ' ' || last_name as customer_name,
    email,
    region
from {{ source('silver', 'customers') }}
