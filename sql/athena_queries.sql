-- revenue
select v.vendor_id, sum(f.total_revenue) as revenue
from fact_trips f join dim_vendor v on f.vendor_key=v.vendor_key
group by v.vendor_id;

-- daily_average_fare
select trip_date, sum(total_fare)/nullif(sum(total_trips),0) as avg_daily_fare
from fact_trips group by trip_date;

-- revenue_by_payment
select p.payment_type, sum(f.total_revenue) as revenue
from fact_trips f join dim_payment p on f.payment_key=p.payment_key
group by p.payment_type;

-- top_routes
select l.pickup_borough,l.pickup_location,l.dropoff_borough,l.dropoff_location,sum(f.total_revenue) as revenue,sum(f.total_trips) as trips
from fact_trips f join dim_location l on f.location_key=l.location_key
group by 1,2,3,4 order by revenue desc limit 10;