-- The joins in fct_claims must not add, lose or change a single claim.
with silver as (
    select count(*) as claims, sum(claim_amount) as total from {{ ref('stg_claims') }}
),
gold as (
    select count(*) as claims, sum(claim_amount) as total from {{ ref('fct_claims') }}
)
select * from silver, gold
where silver.claims <> gold.claims or silver.total <> gold.total
