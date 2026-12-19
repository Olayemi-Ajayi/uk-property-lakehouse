with sales as (
    select
        district_name,
        month_start,
        count(*)                       as sales,
        percentile_approx(price, 0.5)  as median_price,
        avg(price)                     as avg_price
    from {{ ref('stg_sales') }}
    group by district_name, month_start
),

keyed as (
    select
        s.*,
        coalesce(a.hpi_key, {{ norm_name('s.district_name') }}) as join_key
    from sales s
    left join {{ ref('district_alias') }} a
        on {{ norm_name('s.district_name') }} = a.ppd_key
)

select
    k.district_name,
    k.month_start,
    h.area_code,
    k.sales,
    k.median_price,
    k.avg_price,
    h.hpi_average_price,
    h.hpi_index,
    h.hpi_12m_pct_change,
    round(try_divide(k.avg_price, h.hpi_average_price), 3) as paid_vs_hpi_ratio
from keyed k
left join {{ ref('stg_hpi_la') }} h
    on k.join_key = h.join_key
   and k.month_start = h.month_start