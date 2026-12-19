-- Gold must account for every non-deleted silver sale. Returns a row if it does not.
with g as (select sum(sales) as n from {{ ref('fct_price_vs_hpi') }}),
     s as (select count(*) as n from {{ ref('stg_sales') }})
select g.n as gold_sales, s.n as silver_rows
from g cross join s
where g.n <> s.n