select district_name, month_start, count(*) as n
from {{ ref('fct_price_vs_hpi') }}
group by district_name, month_start
having count(*) > 1