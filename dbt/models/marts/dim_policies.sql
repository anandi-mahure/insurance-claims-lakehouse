-- Type 2 history: one row per version of a policy.
-- valid_to equals the next version's valid_from exactly, so any moment
-- matches one version, never none and never two.
with versions as (
    select
        *,
        row_number() over (partition by policy_id order by updated_at) as version_number,
        lead(updated_at) over (partition by policy_id order by updated_at) as next_updated_at
    from {{ ref('stg_policies') }}
)

select
    policy_id || '-' || version_number as policy_key,
    policy_id,
    customer_id,
    product,
    start_date,
    end_date,
    annual_premium,
    -- the first version covers the whole start day, not from the hour it was saved
    case when version_number = 1 then cast(start_date as timestamp) else updated_at end as valid_from,
    coalesce(next_updated_at, timestamp '9999-12-31 00:00:00') as valid_to,
    next_updated_at is null as is_current
from versions
