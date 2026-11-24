"""Resolve airport pairs for observed regional segments using actual BTS domestic flights."""
import argparse
import zipfile
from pathlib import Path
import airportsdata
import pandas as pd
from pyspark.sql import functions as F
from stream import ROOT,session

BTS='https://transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2024_1.zip'
REG='https://s3.opensky-network.org/data-samples/metadata/aircraftDatabase-2024-01.csv'
def build(archive,registry):
    ids=set(pd.read_parquet(ROOT/'results'/'flight_screening',columns=['flight_id']).flight_id.str.split('_').str[0])
    registrations=[]
    for c in pd.read_csv(registry,usecols=['icao24','registration'],dtype='string',chunksize=100000):
        registrations.append(c[c.icao24.isin(ids)].dropna())
    reg=pd.concat(registrations).drop_duplicates()
    reg=reg[~reg.duplicated('registration',keep=False)&~reg.duplicated('icao24',keep=False)]
    airport=airportsdata.load('IATA')
    cols=['FlightDate','CRSDepTime','Tail_Number','Reporting_Airline','Flight_Number_Reporting_Airline','Origin','Dest',
          'DepDelay','ActualElapsedTime','TaxiOut','TaxiIn','Cancelled','Diverted']
    with zipfile.ZipFile(archive) as z, z.open(next(n for n in z.namelist() if n.endswith('.csv'))) as f:
        df=pd.read_csv(f,usecols=cols).dropna()
    df=df[(df.Cancelled==0)&(df.Diverted==0)].merge(reg,left_on='Tail_Number',right_on='registration')
    df['zone']=df.Origin.map(lambda x:airport.get(x,{}).get('tz'))
    t=pd.to_datetime(df.FlightDate)+pd.to_timedelta((df.CRSDepTime//100)*60+df.CRSDepTime%100,unit='m')
    dep=pd.concat([t.loc[idx].dt.tz_localize(zone).dt.tz_convert('UTC') for zone,idx in df.groupby('zone').groups.items()])
    df['off']=dep+pd.to_timedelta(df.DepDelay+df.TaxiOut,unit='m')
    df['on']=dep+pd.to_timedelta(df.DepDelay+df.ActualElapsedTime-df.TaxiIn,unit='m')
    df=df[(df.off< pd.Timestamp('2024-01-22',tz='UTC'))&(df.on>=pd.Timestamp('2024-01-15',tz='UTC'))&(df.on>df.off)]
    df[['icao24','Origin','Dest','Reporting_Airline','Flight_Number_Reporting_Airline','off','on']].drop_duplicates().to_parquet(
        ROOT/'data'/'bts_week.parquet',index=False,coerce_timestamps='us')

def link(spark):
    r=ROOT/'results'
    f=spark.read.parquet(str(r/'flight_screening')).withColumn('icao',F.split('flight_id','_')[0])
    b=spark.read.parquet(str(ROOT/'data'/'bts_week.parquet'))
    pairs=f.join(b,(f.icao==b.icao24)&(f.first_utc>=b.off)&(f.last_utc<=b.on))
    tags=pairs.groupBy('flight_id').agg(F.count('*').alias('matches'),F.first('Origin').alias('origin'),F.first('Dest').alias('destination')).filter('matches=1')
    output=f.join(tags,'flight_id','left')
    output.write.mode('overwrite').parquet(str(r/'flight_routes'))
    routes=output.dropna(subset=['origin']).groupBy('origin','destination').agg(F.count('*').alias('segments'),
        F.sum('pcr_seconds').alias('pcr_seconds'),F.sum('valid_seconds').alias('valid_seconds'))
    routes.orderBy(F.desc('pcr_seconds')).toPandas().to_csv(r/'airport_pairs.csv',index=False)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--bts-zip',type=Path);p.add_argument('--registry',default=REG)
    p.add_argument('--prepare-only',action='store_true');p.add_argument('--master',default=None)
    a=p.parse_args()
    if a.bts_zip:build(a.bts_zip,a.registry)
    if not a.prepare_only:
        spark=session(a.master)
        try:link(spark)
        finally:spark.stop()
