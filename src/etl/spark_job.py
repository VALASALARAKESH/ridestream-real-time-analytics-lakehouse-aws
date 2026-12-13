"""EMR batch job: create stable dimensions and aggregate trip facts."""
import argparse
from pyspark.sql import SparkSession, functions as F

def keyed(df, cols, name):
    return df.select(*cols).distinct().withColumn(name,F.sha2(F.to_json(F.struct(*cols)),256))

def main():
    p=argparse.ArgumentParser();p.add_argument('--input_path',required=True);p.add_argument('--output_path',required=True);a=p.parse_args()
    spark=SparkSession.builder.appName('RideStreamBusiness').getOrCreate()
    df=spark.read.parquet(a.input_path)
    loc=['pickup_borough','pickup_location','dropoff_borough','dropoff_location']
    vendor=keyed(df,['vendor_id'],'vendor_key'); payment=keyed(df,['payment_type'],'payment_key'); location=keyed(df,loc,'location_key')
    date=df.select('trip_date').distinct()
    f=df.join(vendor,'vendor_id').join(payment,'payment_type').join(location,loc).groupBy('vendor_key','payment_key','location_key','trip_date').agg(F.count('*').alias('total_trips'),F.sum('total_amount').alias('total_revenue'),F.avg('trip_distance').alias('avg_distance'),F.avg('fare_amount').alias('avg_fare'),F.sum('fare_amount').alias('total_fare'),F.sum('tip_amount').alias('total_tips'))
    for name,table in [('dim_vendor',vendor),('dim_payment',payment),('dim_location',location),('dim_date',date),('fact_trips',f)]:
        table.write.mode('errorifexists').parquet(a.output_path.rstrip('/')+'/'+name)
    spark.stop()
if __name__=='__main__': main()
