-- One row per trusted claim, joined to the policy as it was on the claim date.
with payments as (
    -- aggregate before the join, so several payments cannot multiply a claim
    select claim_id, sum(payment_amount) as paid_amount, max(payment_date) as last_payment_date
    from {{ ref('stg_payments') }}
    group by claim_id
)

select
    c.claim_id,
    p.policy_key,
    p.customer_id,
    c.claim_date,
    c.reported_date,
    c.claim_type,
    c.claim_status,
    c.claim_amount,
    coalesce(pay.paid_amount, 0) as paid_amount,
    {{ dbt.datediff('c.claim_date', 'c.reported_date', 'day') }} as days_to_report,
    pay.last_payment_date
from {{ ref('stg_claims') }} as c
left join {{ ref('dim_policies') }} as p
    on c.policy_id = p.policy_id
    and cast(c.claim_date as timestamp) >= p.valid_from
    and cast(c.claim_date as timestamp) < p.valid_to
left join payments as pay on c.claim_id = pay.claim_id
