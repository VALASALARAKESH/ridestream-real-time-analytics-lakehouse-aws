select l.pickup_borough,l.pickup_location,l.dropoff_borough,l.dropoff_location,sum(f.total_revenue) as revenue,sum(f.total_trips) as trips
from {{ source('taxi_source', 'fact_trips') }} f join {{ source('taxi_source', 'dim_location') }} l on f.location_key=l.location_key
group by 1,2,3,4 order by revenue desc limit 10
