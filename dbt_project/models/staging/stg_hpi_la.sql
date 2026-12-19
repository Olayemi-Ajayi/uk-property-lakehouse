{{ config(materialized='view') }}

select
    {{ norm_name('region_name') }} as join_key,
    month_start,
    area_code,
    averageprice      as hpi_average_price,
    `index`           as hpi_index,
    c_12m_pct_change  as hpi_12m_pct_change,
    detachedprice,
    semidetachedprice,
    terracedprice,
    flatprice
from {{ source('property', 'silver_hpi') }}
where substr(area_code, 1, 3) in ('E06', 'E07', 'E08', 'E09', 'W06')