select * from {{ source('taxi_source','fact_trips') }} where total_revenue < 0
