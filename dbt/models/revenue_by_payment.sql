select p.payment_type, sum(f.total_revenue) as revenue
from {{ source('taxi_source', 'fact_trips') }} f join {{ source('taxi_source', 'dim_payment') }} p on f.payment_key=p.payment_key
group by p.payment_type
