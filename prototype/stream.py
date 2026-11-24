"""Spark Structured Streaming file source, real archived replay and watch mode."""
import argparse
import json
from pathlib import Path
import os
import sys
import shutil
from functools import partial
import numpy as np
import xarray as xr
from pyspark.sql import SparkSession,functions as F
from stream_worker import classify, SHIFTS

ROOT=Path(__file__).resolve().parent
WORK=ROOT/'work'
INPUT_SCHEMA='icao string,timestamp timestamp,latitude double,longitude double,altitude_ft int,source string'

def session(master):
    builder=(SparkSession.builder.appName('SkyTrace flight-weather matching')
        .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','12').config('spark.sql.parquet.outputTimestampType','TIMESTAMP_MICROS')
        .config('spark.sql.execution.arrow.maxRecordsPerBatch','32000')
        .config('spark.sql.adaptive.coalescePartitions.enabled','false'))
    if master:builder=builder.master(master)
    if master and master.startswith('local'):
        builder=builder.config('spark.driver.memory','512m').config('spark.executor.memory','512m')
    os.environ.setdefault('PYSPARK_PYTHON',sys.executable)
    spark=builder.getOrCreate()
    spark.sparkContext.addPyFile(str(ROOT/'stream_worker.py'))
    spark.sparkContext.setLogLevel('ERROR')
    return spark

def prepare_weather(source, target):
    # Timestamps come from the meteorology itself. Include the next boundary for interpolation.
    source=Path(source);target=Path(target);target.mkdir(parents=True,exist_ok=True)
    files=sorted(source.glob('met-*.nc'))
    if not files:raise ValueError('No met-*.nc snapshots')
    import pandas as pd
    times=[pd.to_datetime(f.stem[4:],format='%Y%m%d%H') for f in files]
    for day in sorted({t.normalize() for t in times}):
        ids=[i for i,t in enumerate(times) if day<=t<=day+pd.Timedelta(days=1)]
        fields=['air_temperature','specific_humidity']
        frames=[]
        for i in ids:
            with xr.open_dataset(files[i],engine='scipy') as ds:
                frames.append(ds[fields].sel(latitude=slice(36,46),longitude=slice(-100,-80)).load())
        met=xr.concat(frames,dim='time')
        temp=target/(str(day.date())+'.tmp')
        with temp.open('wb') as out:
            np.savez(out,seconds=(met.time.values-day.to_datetime64())/np.timedelta64(1,'s'),
                     **{k:met[k].values for k in ['latitude','longitude','level',*fields]})
        temp.replace(target/(str(day.date())+'.npz'))

def prepare():
    inbox=WORK/'replay';inbox.mkdir(parents=True,exist_ok=True)
    for src in sorted((ROOT/'data').glob('tracks-*.parquet')):
        dst=inbox/src.name
        if not dst.exists():
            try:os.link(src,dst)
            except OSError:shutil.copyfile(src,dst)
    prepare_weather(ROOT/'data',WORK/'weather')

def matched(df,weather,parts,reuse=True,shifts=SHIFTS, layout='round_robin'):
    region=json.loads((ROOT/'results'/'selection.json').read_text())['region']
    from tracks import BOXES
    west,east=BOXES[region]
    df=df.filter(F.col('latitude').between(36,46)&(F.col('longitude')>=west)&
                 ((F.col('longitude')<=east) if east==-80 else (F.col('longitude')<east))&
                 (F.col('altitude_ft')*0.3048>=7000)&F.col('icao').rlike('^[0-9a-fA-F]{6}$')&
                 F.col('timestamp').isNotNull())
    if layout=='aircraft':df=df.repartition(parts,'icao')
    else:df=df.repartition(parts)
    schema=INPUT_SCHEMA+',day string,'+','.join(f'`pcr_{s}` tinyint' for s in shifts)+',temperature_k double,rhi double'
    return df.mapInPandas(partial(classify,weather=str(weather),reuse=reuse,shifts=shifts),schema)

def start(spark,inbox,weather,output,checkpoint,parts,watch=False,files=1):
    src=(spark.readStream.schema(INPUT_SCHEMA).option('maxFilesPerTrigger',files).parquet(str(inbox)))
    sink=(matched(src,weather,parts).writeStream.format('parquet').partitionBy('day')
          .option('path',str(output)).option('checkpointLocation',str(checkpoint)))
    return (sink.trigger(processingTime='10 seconds') if watch else sink.trigger(availableNow=True)).start()

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('mode',choices=['prepare','pack-weather','replay','watch'])
    p.add_argument('--master',default=None)
    p.add_argument('--progress',type=Path,help='Local JSON file for monitoring completed micro-batches')
    p.add_argument('--input',default=str(WORK/'replay'))
    p.add_argument('--weather',default=str(WORK/'weather'))
    p.add_argument('--met-dir',default=str(ROOT/'data'))
    p.add_argument('--output',default=str(WORK/'matched'))
    p.add_argument('--checkpoint',default=str(WORK/'checkpoint'))
    p.add_argument('--partitions',type=int,default=4)
    a=p.parse_args()
    if a.mode=='prepare':prepare();sys.exit()
    if a.mode=='pack-weather':prepare_weather(a.met_dir,a.weather);sys.exit()
    if not a.master and not os.environ.get('SPARK_HOME'):os.environ.setdefault('PYSPARK_PYTHON',sys.executable)
    spark=session(a.master)
    try:
        query=start(spark,a.input,a.weather,a.output,a.checkpoint,a.partitions,a.mode=='watch')
        target=a.progress or (ROOT/'results'/'stream_progress.json' if a.mode=='replay' else WORK/'live_progress.json')
        target.parent.mkdir(exist_ok=True,parents=True)
        while True:
            ended=query.awaitTermination(5)
            progress=[json.loads(row.json) for row in query.recentProgress if row.numInputRows]
            if progress:
                temp=target.with_suffix('.tmp')
                temp.write_text(json.dumps(progress,indent=2))
                temp.replace(target)
            if ended:break
    finally:spark.stop()
