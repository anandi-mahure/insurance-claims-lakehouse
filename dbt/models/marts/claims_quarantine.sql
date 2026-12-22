select claim_id, policy_id, claim_date, status as claim_status, claim_amount, failed_rules
from {{ source('silver', 'claims_quarantined') }}
