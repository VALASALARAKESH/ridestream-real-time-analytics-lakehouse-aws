select vendor_key, payment_key, location_key, trip_date, count(*) as n
from {{ source('taxi_source','fact_trips') }} group by 1,2,3,4 having count(*) > 1
