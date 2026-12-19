-- At least 99% of sales must land in a district matched to an HPI area.
with d as (
    select district_name, sum(sales) as sales, max(area_code) is not null as matched
    from {{ ref('fct_price_vs_hpi') }}
    group by district_name
),
r as (
    select sum(case when matched then sales else 0 end) / sum(sales) as pct_matched
    from d
)
select pct_matched from r where pct_matched < 0.99