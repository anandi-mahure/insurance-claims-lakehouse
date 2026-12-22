select
    claim_id,
    policy_id,
    claim_type,
    claim_date,
    reported_date,
    status as claim_status,
    claim_amount
from {{ source('silver', 'claims_trusted') }}
