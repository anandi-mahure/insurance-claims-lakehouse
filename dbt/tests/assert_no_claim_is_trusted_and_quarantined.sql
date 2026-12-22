select f.claim_id
from {{ ref('fct_claims') }} as f
join {{ ref('claims_quarantine') }} as q on f.claim_id = q.claim_id
