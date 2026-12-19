{{ config(materialized='view') }}

select
    upper(trim(district))       as district_name,
    trunc(transfer_date, 'MM')  as month_start,
    price,
    property_type,
    is_new_build,
    ppd_category
from {{ source('property', 'silver_ppd') }}
where not is_deleted
  and transfer_date is not null