select customer_id, customer_name, email, region
from {{ ref('stg_customers') }}
