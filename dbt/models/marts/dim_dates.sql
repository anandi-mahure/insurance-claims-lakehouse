with bounds as (
    select min(claim_date) as first_day, max(claim_date) as last_day
    from {{ ref('stg_claims') }}
),

days as (
    {% if target.type == 'databricks' -%}
    select explode(sequence(first_day, last_day, interval 1 day)) as day
    {%- else -%}
    select unnest(generate_series(cast(first_day as timestamp), cast(last_day as timestamp), interval 1 day)) as day
    {%- endif %}
    from bounds
)

select
    cast(day as date) as date_day,
    year(day) as year,
    quarter(day) as quarter,
    month(day) as month,
    cast(date_trunc('month', day) as date) as month_start
from days
