"""Executor-side interpolation. Only the current event day's weather slab is required."""
from functools import lru_cache
from pathlib import Path
import io
import numpy as np
import pandas as pd
from pyarrow import fs
from scipy.interpolate import RegularGridInterpolator
from pycontrails.models import sac
from pycontrails.physics import thermo, units

SHIFTS=(0,-4000,-2000,2000,4000)

def load_day(root,day):
    if root.startswith('sparkfiles://'):
        from pyspark import SparkFiles
        root=SparkFiles.get(root.removeprefix('sparkfiles://'))
    uri=root.rstrip('/')+'/'+day+'.npz'
    filesystem,path=fs.FileSystem.from_uri(uri)
    with filesystem.open_input_file(path) as stream, np.load(io.BytesIO(stream.read())) as slab:
        grid=tuple(slab[k] for k in ['seconds','level','latitude','longitude'])
        return tuple(RegularGridInterpolator(grid,slab[k],bounds_error=False,fill_value=np.nan)
                     for k in ['air_temperature','specific_humidity'])

cached_day=lru_cache(maxsize=2)(load_day)

def classify(batches, weather, reuse, shifts):
    lookup=cached_day if reuse else load_day
    for batch in batches:
        batch['day']=batch.timestamp.dt.strftime('%Y-%m-%d')
        for day,frame in batch.groupby('day',sort=False):
            frame=frame.copy()
            temperature,humidity=lookup(weather,day)
            seconds=(frame.timestamp-pd.Timestamp(day)).dt.total_seconds()
            for shift in shifts:
                altitude=frame.altitude_ft.to_numpy()+shift
                pressure=units.m_to_pl(altitude*0.3048)
                points=np.column_stack((seconds,pressure,frame.latitude,frame.longitude))
                t,q=temperature(points),humidity(points)
                p=pressure*100
                g=sac.slope_mixing_line(q,p,0.35,1.25,43.13e6)
                crit=sac.rh_critical_sac(t,sac.T_sat_liquid(g),g)
                flag=(thermo.rh(q,t,p)>crit)&(thermo.rhi(q,t,p)>=1)
                valid=np.isfinite(t)&np.isfinite(q)
                if shift:valid &= (altitude>=28000)&(altitude<=41000)
                frame[f'pcr_{shift}']=pd.array(np.where(valid,flag.astype(float),np.nan),dtype='Int8')
                if shift==0:
                    frame['temperature_k']=t
                    frame['rhi']=thermo.rhi(q,t,p)
            yield frame
