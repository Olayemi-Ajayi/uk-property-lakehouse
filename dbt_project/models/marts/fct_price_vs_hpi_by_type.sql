with s as (
    select
        district_name,
        month_start,
        property_type,
        coalesce(is_new_build, false)  as is_new_build,
        count(*)                       as sales,
        avg(price)                     as avg_price,
        percentile_approx(price, 0.5)  as median_price
    from {{ ref('stg_sales') }}
    where ppd_category = 'A'
      and property_type in ('D', 'S', 'T', 'F')
    group by district_name, month_start, property_type, coalesce(is_new_build, false)
),

matched as (
    select s.*, k.area_code
    from s
    join {{ ref('fct_price_vs_hpi') }} k
        on s.district_name = k.district_name
       and s.month_start = k.month_start
    where k.area_code is not null
),

priced as (
    select
        m.*,
        case m.property_type
            when 'D' then h.detachedprice
            when 'S' then h.semidetachedprice
            when 'T' then h.terracedprice
            when 'F' then h.flatprice
        end as hpi_type_price
    from matched m
    join {{ ref('stg_hpi_la') }} h
        on h.area_code = m.area_code
       and h.month_start = m.month_start
)

select
    *,
    round(try_divide(avg_price, hpi_type_price), 3) as paid_vs_hpi_ratio
from priced