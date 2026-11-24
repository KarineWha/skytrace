"""Publish real OpenSky REST snapshots as immutable files for the Spark watch query."""
import argparse
from datetime import datetime, timezone, timedelta
import os
from pathlib import Path
import time
import uuid
import requests
import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA=pa.schema([('icao',pa.string()),('timestamp',pa.timestamp('ms',tz='UTC')),
                  ('latitude',pa.float64()),('longitude',pa.float64()),('altitude_ft',pa.int32()),('source',pa.string())])
def publish(payload,inbox):
    epoch=int(payload['time'])
    rows=[]
    for state in payload.get('states') or []:
        address,position,lon,lat,alt,ground=state[0],state[3],state[5],state[6],state[7],state[8]
        if None in (address,position,lon,lat,alt) or ground or alt<7000 or not (0<=epoch-position<=30):continue
        if not (36<=lat<=46 and -90<=lon<=-80):continue
        rows.append(dict(icao=address,timestamp=datetime.fromtimestamp(position,timezone.utc),longitude=lon,
                         latitude=lat,altitude_ft=round(alt/0.3048),source='opensky_rest'))
    if not rows:return 0
    inbox.mkdir(parents=True,exist_ok=True)
    dest=inbox/f'opensky-{epoch}.parquet'
    temp=inbox/f'.{uuid.uuid4().hex}.tmp'
    pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMA),temp)
    try:os.link(temp,dest)
    except FileExistsError:return 0
    finally:temp.unlink(missing_ok=True)
    return len(rows)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--inbox',type=Path,required=True)
    parser.add_argument('--interval',type=int,default=120)
    parser.add_argument('--once',action='store_true')
    parser.add_argument('--forecast-dir',type=Path,help='Prepare missing daily GFS slabs before publishing snapshots')
    a=parser.parse_args()
    if a.interval<1:parser.error('interval must be positive')
    params=dict(lamin=36,lamax=46,lomin=-90,lomax=-80)
    while True:
        token=os.getenv('OPENSKY_ACCESS_TOKEN')
        try:
            response=requests.get('https://opensky-network.org/api/states/all',params=params,timeout=30,
                              headers={'Authorization':'Bearer '+token} if token else {})
        except requests.RequestException:
            if a.once:raise
            time.sleep(a.interval);continue
        if response.status_code==429 and not a.once:
            delay=response.headers.get('X-Rate-Limit-Retry-After-Seconds',response.headers.get('Retry-After','120'))
            time.sleep(max(a.interval,int(delay) if delay.isdigit() else a.interval));continue
        response.raise_for_status()
        payload=response.json()
        if a.forecast_dir:
            from forecast import build
            for stamp in {r[3] for r in payload.get('states') or [] if r[3] is not None and 0<=payload['time']-r[3]<=30}:
                day=datetime.fromtimestamp(stamp,timezone.utc).date()
                if not (a.forecast_dir/f'{day}.npz').exists():
                    cycle=datetime.combine(day,datetime.min.time())-timedelta(hours=6)
                    try:build(day,cycle,a.forecast_dir)
                    except FileExistsError:pass
        print('Published positions',publish(payload,a.inbox),flush=True)
        if a.once:break
        time.sleep(a.interval)
