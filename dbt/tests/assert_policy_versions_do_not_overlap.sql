select a.policy_id
from {{ ref('dim_policies') }} as a
join {{ ref('dim_policies') }} as b
    on a.policy_id = b.policy_id
    and a.policy_key <> b.policy_key
    and a.valid_from < b.valid_to
    and b.valid_from < a.valid_to
