"""Prepare regional cruise positions from the public ADSB.lol daily trace archive."""
import argparse
from datetime import date, timedelta
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

ROOT = Path(__file__).resolve().parent
START = date(2024,1,15)
BOXES = {'Western Midwest':(-100,-90),'Eastern Midwest / Great Lakes':(-90,-80),'Combined':(-100,-80)}
BASE = 'https://huggingface.co/datasets/juliangehring/adsb-core/resolve/f8a8fa6d6a3a7f86e519efa78864abfcead64222/data/core/year=2024'

def inside(lon,box):
    west,east=BOXES[box]
    return (lon >= west) & ((lon <= east) if east == -80 else (lon < east))

def acquire(cache,day):
    path=cache/f'{day}.parquet'
    if not path.exists():
        temp=path.with_suffix('.part')
        with requests.get(f'{BASE}/date={day}/adsb_core.parquet',stream=True,timeout=150) as r:
            r.raise_for_status()
            with temp.open('wb') as f:
                for chunk in r.iter_content(1024**2):
                    f.write(chunk)
        pq.ParquetFile(temp)
        temp.replace(path)
    return path

def reduce_day(path,day,box):
    cols=['icao','timestamp','latitude','longitude','on_ground','altitude_ft','source']
    slices=[]
    for batch in pq.ParquetFile(path).iter_batches(columns=cols,batch_size=262144):
        lat=pc.cast(batch['latitude'],'double').to_numpy()
        lon=pc.cast(batch['longitude'],'double').to_numpy()
        alt=batch['altitude_ft'].to_pandas().to_numpy()
        keep=(lat>=36)&(lat<=46)&inside(lon,'Combined')&(alt*.3048>=7000)&~batch['on_ground'].to_pandas().to_numpy()
        if keep.any():
            frame=batch.filter(keep).to_pandas()
            frame.latitude=lat[keep]
            frame.longitude=lon[keep]
            slices.append(frame)
    df=pd.concat(slices,ignore_index=True)
    df=df[df.icao.str.fullmatch('[0-9a-fA-F]{6}') & (df.timestamp.dt.date==day)]
    df=df.sort_values(['icao','timestamp','latitude','longitude']).drop_duplicates(['icao','timestamp'])
    df['bin']=df.timestamp.dt.floor('30s')
    # Clip after thinning so the pilot and seven-day analysis share an identical sampling rule.
    df=df.drop_duplicates(['icao','bin']).drop(columns=['bin','on_ground'])
    return df[inside(df.longitude,box)].reset_index(drop=True)

def prep(cache,day,box):
    frame=reduce_day(acquire(cache,day),day,box)
    frame.to_parquet(ROOT/'data'/f'tracks-{day}.parquet',index=False)

if __name__=='__main__':
    import json
    p=argparse.ArgumentParser()
    p.add_argument('phase',choices=['pilot','week'])
    p.add_argument('--cache',type=Path,default=ROOT/'cache')
    args=p.parse_args(); args.cache.mkdir(exist_ok=True,parents=True)
    if args.phase=='pilot':
        prep(args.cache,START,'Combined')
    else:
        selection=json.loads((ROOT/'results'/'selection.json').read_text())['region']
        for offset in range(1,7):
            prep(args.cache,START+timedelta(days=offset),selection)
