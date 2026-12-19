select district_name, month_start, property_type, is_new_build, count(*) as n
from {{ ref('fct_price_vs_hpi_by_type') }}
group by district_name, month_start, property_type, is_new_build
having count(*) > 1