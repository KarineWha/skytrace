"""Create event-time flight segments, corridor and weather summaries from the committed stream."""
import argparse
from pathlib import Path
from pyspark.sql import functions as F,Window
from stream import ROOT, WORK,session

def finalize(spark,source,dest):
    df=spark.read.parquet(source).withColumn('day',F.col('day').cast('string'))
    ts=F.col('timestamp').cast('double')
    bin_window=Window.partitionBy('icao',F.floor(ts/30)).orderBy('timestamp','latitude','longitude','altitude_ft','source')
    df=df.withColumn('keep',F.row_number().over(bin_window)).filter('keep=1').drop('keep')
    w=Window.partitionBy('icao').orderBy('timestamp')
    dt=ts-F.lag(ts).over(w)
    prev_lat=F.lag('latitude').over(w)
    prev_lon=F.lag('longitude').over(w)
    dy=F.radians(F.col('latitude')-prev_lat)
    dx=F.radians(F.col('longitude')-prev_lon)
    arc=F.sin(dy/2)**2+F.cos(F.radians('latitude'))*F.cos(F.radians(prev_lat))*F.sin(dx/2)**2
    distance=12742017.6*F.asin(F.sqrt(F.least(F.lit(1.),arc)))
    split=dt.isNull()|(dt>1800)|(distance>350*dt)|(F.abs(F.col('altitude_ft')-F.lag('altitude_ft').over(w))*.3048>1000*dt/30)
    df=df.withColumn('new_leg',F.when(split,ts.cast('long')))
    df=df.withColumn('flight_id',F.concat_ws('_','icao',F.last('new_leg',ignorenulls=True).over(w))).drop('new_leg')
    df.withColumn('hour_utc',F.hour('timestamp')).write.mode('overwrite').partitionBy('day').parquet(dest+'/waypoints')
    points=spark.read.parquet(dest+'/waypoints')
    def export(table,name):
        table.write.mode('overwrite').parquet(dest+'/'+name)
    daily=points.groupBy('day').agg(F.countDistinct('icao').alias('aircraft'),F.count('*').alias('positions'),
        F.count('pcr_0').alias('valid_waypoints'),F.sum('pcr_0').alias('favorable_waypoints'))
    export(daily.withColumn('favorable_pct',100*F.col('favorable_waypoints')/F.col('valid_waypoints')),'daily_metrics')
    points.createOrReplaceTempView('matched_waypoints')
    export(spark.sql("""SELECT day, hour_utc, floor(altitude_ft/2000)*2000 AS altitude_band_ft,
        count(*) AS positions, count(pcr_0) AS valid, sum(pcr_0) AS favorable,
        avg(temperature_k) AS mean_temperature_k, avg(rhi) AS mean_ice_relative_humidity
        FROM matched_waypoints GROUP BY day,hour_utc, floor(altitude_ft/2000)*2000"""),'conditions')
    order=Window.partitionBy('flight_id').orderBy('timestamp')
    seg=points.withColumn('delta',F.lead(ts).over(order)-ts).withColumn('seconds',F.when(F.col('delta').between(0,120),F.col('delta')).otherwise(0.))
    cell=F.concat_ws(',',F.floor('latitude'),F.floor('longitude'))
    flights=seg.groupBy('flight_id').agg(F.count('*').alias('positions'),F.min('timestamp').alias('first_utc'),
        F.max('timestamp').alias('last_utc'),F.min_by(cell,'timestamp').alias('entry_cell'),F.max_by(cell,'timestamp').alias('exit_cell'),
        F.sum(F.when(F.col('pcr_0')==1,F.col('seconds')).otherwise(0.)).alias('pcr_seconds'),
        F.sum(F.when(F.col('pcr_0').isNotNull(),F.col('seconds')).otherwise(0.)).alias('valid_seconds'))
    export(flights,'flight_screening')
    flights=spark.read.parquet(dest+'/flight_screening')
    export(flights.groupBy('entry_cell','exit_cell').agg(F.count('*').alias('segments'),F.sum('pcr_seconds').alias('pcr_seconds'),
           F.sum('valid_seconds').alias('valid_seconds')),'corridors')

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--master',default=None)
    p.add_argument('--input',default=str(WORK/'matched'))
    p.add_argument('--output',default=str(ROOT/'results'))
    a=p.parse_args();spark=session(a.master)
    try:
        finalize(spark,a.input,a.output.rstrip('/'))
        daily=spark.read.parquet(a.output.rstrip('/')+'/daily_metrics').orderBy('day').toPandas()
        daily.to_csv(ROOT/'results'/'daily.csv',index=False)
    finally:spark.stop()
