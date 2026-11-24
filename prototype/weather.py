"""Fetch ERA5 from ARCO on Google Cloud. Persist only the padded Midwest subset."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta
from pathlib import Path
import time
import os
import json
import requests
import numpy as np
import xarray as xr
from numcodecs import Blosc

ROOT=Path(__file__).resolve().parent
BASE='https://storage.googleapis.com/gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3'
START=datetime(2024,1,15)
LEVELS=[150,175,200,225,250,300,350,400,450]
MET={'temperature':'air_temperature','specific_humidity':'specific_humidity','geopotential':'geopotential',
     'vertical_velocity':'lagrangian_tendency_of_air_pressure','u_component_of_wind':'eastward_wind',
     'v_component_of_wind':'northward_wind','specific_cloud_ice_water_content':'specific_cloud_ice_water_content'}
RAD={'top_net_solar_radiation':'toa_net_downward_shortwave_flux',
     'top_net_thermal_radiation':'toa_outgoing_longwave_flux'}

def get(path):
    for attempt in range(5):
        try:
            r=requests.get(f'{BASE}/{path}',timeout=120)
            r.raise_for_status()
            return r.content
        except requests.RequestException:
            if attempt==4:raise
            time.sleep(2**attempt)

def make(args):
    hour,name,meta,indices,cache=args
    stamp=START+timedelta(hours=hour)
    index=int((stamp-datetime(1900,1,1)).total_seconds()//3600)
    path=cache/f'{name}-{hour}.npy'
    if path.exists():return
    shape=meta[name+'/.zarray']['chunks']
    chunk='.'.join([str(index)]+['0']*(len(shape)-1))
    raw=Blosc().decode(get(f'{name}/{chunk}'))
    array=np.frombuffer(raw,dtype=meta[name+'/.zarray']['dtype']).reshape(shape)[0]
    lat,lon,lev=indices
    take=array[np.ix_(lev,lat,lon)] if name in MET else array[np.ix_(lat,lon)]
    if name in RAD:
        # ERA5 hourly accumulations end at validity time; outgoing longwave has reverse sign.
        take=take/(3600 if name=='top_net_solar_radiation' else -3600)
    tmp=path.with_suffix('.part')
    with tmp.open('wb') as f:np.save(f,take.astype('float32'))
    tmp.replace(path)

def main():
    cache=Path(os.environ.get('SKYTRACE_WEATHER_CACHE',ROOT/'cache'/'era5'))
    cache.mkdir(parents=True,exist_ok=True)
    meta=json.loads(get('.zmetadata'))['metadata']
    def coord(v):
        return np.frombuffer(Blosc().decode(get(v+'/0')),dtype=meta[v+'/.zarray']['dtype'])
    latitude,longitude,level=map(coord,['latitude','longitude','level'])
    lat=np.flatnonzero((latitude>=28)&(latitude<=56))[::-1]
    lon=np.flatnonzero((longitude>=245)&(longitude<=290))
    lev=np.array([np.where(level==n)[0][0] for n in LEVELS])
    hours=list(range(0,168,6))+[167]
    tasks=[(h,n,meta,(lat,lon,lev),cache) for h in hours for n in MET]
    tasks += [(h,n,meta,(lat,lon,lev),cache) for h in range(1,168) for n in RAD]
    with ThreadPoolExecutor(int(os.environ.get('SKYTRACE_WORKERS','5'))) as pool:
        list(pool.map(make,tasks))
    for fields,kind,times in [(MET,'met',hours),(RAD,'rad',range(1,168))]:
        for h in times:
            stamp=START+timedelta(hours=h)
            coords=dict(latitude=latitude[lat],longitude=longitude[lon]-360)
            dims=['latitude','longitude']
            if kind=='met':
                coords['level']=LEVELS
                dims=['level']+dims
            data={v:(dims,np.load(cache/f'{k}-{h}.npy')) for k,v in fields.items()}
            valid=stamp if kind=='met' else stamp-timedelta(minutes=30)
            ds=xr.Dataset(data,coords=coords).expand_dims(time=[np.datetime64(valid)])
            ds.attrs.update(provider='ECMWF',dataset='ERA5',product='reanalysis')
            ds.to_netcdf(ROOT/'data'/f'{kind}-{stamp:%Y%m%d%H}.nc',engine='scipy')
if __name__=='__main__':main()
