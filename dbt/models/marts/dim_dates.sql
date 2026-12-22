with bounds as (
    select min(claim_date) as first_day, max(claim_date) as last_day
    from {{ ref('stg_claims') }}
),

days as (
    select unnest(generate_series(cast(first_day as timestamp), cast(last_day as timestamp), interval 1 day)) as day
    from bounds
)

select
    cast(day as date) as date_day,
    year(day) as year,
    quarter(day) as quarter,
    month(day) as month,
    cast(date_trunc('month', day) as date) as month_start
from days
