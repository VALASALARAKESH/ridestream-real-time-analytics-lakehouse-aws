select v.vendor_id, sum(f.total_revenue) as revenue
from {{ source('taxi_source', 'fact_trips') }} f join {{ source('taxi_source', 'dim_vendor') }} v on f.vendor_key=v.vendor_key
group by v.vendor_id
