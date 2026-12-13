select trip_date, sum(total_fare)/nullif(sum(total_trips),0) as avg_daily_fare
from {{ source('taxi_source', 'fact_trips') }} group by trip_date
