"""Batch snapshot transformation; run with spark-submit or AWS Glue Spark."""
import argparse
from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA=T.StructType([T.StructField(n,t) for n,t in [
 ('trip_id',T.StringType()),('vendor_id',T.IntegerType()),('pickup_datetime',T.StringType()),('dropoff_datetime',T.StringType()),('passenger_count',T.IntegerType()),('trip_distance',T.DoubleType()),('pickup_borough',T.StringType()),('pickup_location',T.StringType()),('dropoff_borough',T.StringType()),('dropoff_location',T.StringType()),('fare_amount',T.DecimalType(14,2)),('tip_amount',T.DecimalType(14,2)),('tolls_amount',T.DecimalType(14,2)),('total_amount',T.DecimalType(14,2)),('payment_type',T.StringType()),('event_time',T.StringType()),('_corrupt_record',T.StringType())]])

def main():
    p=argparse.ArgumentParser();p.add_argument('--input_path',required=True);p.add_argument('--output_path',required=True);a,_=p.parse_known_args()
    spark=SparkSession.builder.appName('RideStreamRefine').config('spark.sql.session.timeZone','UTC').getOrCreate()
    df=spark.read.schema(SCHEMA).json(a.input_path).withColumn('pickup_datetime',F.to_timestamp('pickup_datetime')).withColumn('dropoff_datetime',F.to_timestamp('dropoff_datetime')).withColumn('event_time',F.to_timestamp('event_time')).cache()
    required=['trip_id','vendor_id','pickup_datetime','dropoff_datetime','event_time','pickup_borough','pickup_location','dropoff_borough','dropoff_location','payment_type','trip_distance','fare_amount','tip_amount','tolls_amount','total_amount']
    valid=F.col('_corrupt_record').isNull()
    for name in required: valid=valid & F.col(name).isNotNull()
    valid=valid & (F.col('dropoff_datetime')>=F.col('pickup_datetime')) & (F.col('trip_distance')>=0) & (F.col('total_amount')>=0) & (F.col('fare_amount')>=0) & (F.col('tip_amount')>=0) & (F.col('tolls_amount')>=0)
    df.count() # materialize before corrupt-record filtering
    base=a.output_path.rstrip('/')
    df.filter(~valid).write.mode('errorifexists').parquet(base+'/quarantine')
    good=df.filter(valid).drop('_corrupt_record').dropDuplicates()
    conflicts=good.groupBy('trip_id').count().filter('count > 1').select('trip_id')
    good.join(conflicts,'trip_id','inner').write.mode('errorifexists').parquet(base+'/conflicts')
    good.join(conflicts,'trip_id','left_anti').withColumn('trip_date',F.to_date('pickup_datetime')).write.mode('errorifexists').partitionBy('trip_date').parquet(base+'/trips')
    spark.stop()
if __name__=='__main__': main()
