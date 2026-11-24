"""Prepare an immutable daily GFS forecast slab for incoming flight positions."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date,datetime,time,timedelta
from pathlib import Path
import uuid,os
import eccodes as ec
import numpy as np
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

def snapshot(args):
    cycle,lead=args
    base=(f'https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/'
          f'gfs.t{cycle:%H}z.pgrb2.0p25.f{lead:03}')
    with requests.Session() as s:
        s.mount('https://',HTTPAdapter(max_retries=Retry(total=3,backoff_factor=1,status_forcelist=[429,500,502,503,504])))
        idx=s.get(base+'.idx',timeout=30);idx.raise_for_status()
        rows=[x.split(':') for x in idx.text.splitlines()]
        fields={}
        for row,nxt in zip(rows,rows[1:]):
            name,layer=row[3:5]
            if name not in ('TMP','SPFH') or not layer.endswith(' mb'):continue
            level=float(layer.split()[0])
            if level not in (150,175,200,225,250,300,350,400,450):continue
            a,b=int(row[1]),int(nxt[1])
            response=s.get(base,headers={'Range':f'bytes={a}-{b-1}'},timeout=90)
            response.raise_for_status()
            if response.status_code!=206 or len(response.content)!=b-a:raise IOError('Incomplete GFS field')
            msg=ec.codes_new_from_message(response.content)
            try:
                if (ec.codes_get(msg,'Ni'),ec.codes_get(msg,'Nj'))!=(1440,721):raise ValueError('Unexpected GFS grid')
                # Latitude descends from +90; longitude increases from zero eastward.
                fields[name,level]=ec.codes_get_values(msg).reshape(721,1440)[176:217,1040:1121][::-1].astype('float32')
            finally:ec.codes_release(msg)
    levels=sorted(p for k,p in fields if k=='TMP' and ('SPFH',p) in fields)
    if len(levels)<7:raise ValueError('Insufficient cruise pressure levels')
    return levels,[np.stack([fields[k,p] for p in levels]) for k in ('TMP','SPFH')]

def build(day,cycle,dest):
    midnight=datetime.combine(day,time())
    start=int((midnight-cycle).total_seconds()/3600)
    if cycle.hour%6 or not 0<=start<=96:raise ValueError('Select a 00/06/12/18 UTC cycle before day start, within four days')
    dest.mkdir(parents=True,exist_ok=True)
    out=dest/f'{day}.npz'
    if out.exists():raise FileExistsError(f'{out} already exists; use a new directory for another forecast version')
    hours=[0,6,12,18,24]
    with ThreadPoolExecutor(5) as pool:results=list(pool.map(snapshot,[(cycle,start+h) for h in hours]))
    levels=results[0][0]
    if any(l!=levels for l,_ in results):raise ValueError('Inconsistent GFS levels')
    tmp=dest/f'.{uuid.uuid4().hex}.tmp'
    try:
        with tmp.open('wb') as f:
            np.savez(f,seconds=np.array(hours)*3600,level=levels,latitude=np.arange(36,46.01,.25),
                     longitude=np.arange(-100,-79.99,.25),air_temperature=np.stack([x[0] for _,x in results]),
                     specific_humidity=np.stack([x[1] for _,x in results]),forecast_cycle=cycle.isoformat())
        os.link(tmp,out)
    finally:tmp.unlink(missing_ok=True)
    print(out)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--day',type=date.fromisoformat,required=True)
    parser.add_argument('--cycle',type=lambda x:datetime.strptime(x,'%Y%m%d%H'),required=True)
    parser.add_argument('--weather',type=Path,required=True)
    a=parser.parse_args();build(a.day,a.cycle,a.weather)
