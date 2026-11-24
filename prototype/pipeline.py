"""Compare the pilot regions, then screen aircraft in the single selected region."""
import argparse
import io
import json
from math import radians, sin
import numpy as np
import pandas as pd
from pycontrails.models import sac
from pycontrails.physics import thermo
import xarray as xr
from tracks import ROOT, START, BOXES, inside

RESULTS=ROOT/'results'

def cube(kind, pilot=False):
    prefix='20240115' if pilot else ''
    files=sorted((ROOT/'data').glob(f'{kind}-{prefix}*.nc'))
    expected = (4 if pilot else 29) if kind=='met' else (23 if pilot else 167)
    if len(files)!=expected:
        raise ValueError(f'Incomplete {kind} time series')
    return xr.concat([xr.load_dataset(f,engine='scipy') for f in files],dim='time')

def persistent(t,q,p):
    g=sac.slope_mixing_line(q,p,0.35,1.25,43.13e6)
    critical=sac.rh_critical_sac(t,sac.T_sat_liquid(g),g)
    return (thermo.rh(q,t,p)>critical)&(thermo.rhi(q,t,p)>=1)

def satellite_overlap(day):
    # Published OpenContrails labeled patches were sampled April 2019–April 2020.
    # An in-period date would require a catalog intersection and cannot be inferred here.
    if '2019-04-01' <= str(day) <= '2020-04-30':
        raise ValueError('An in-period date requires a geolocated scene inventory')
    return 0

def pilot():
    positions=pd.read_parquet(ROOT/'data'/f'tracks-{START}.parquet')
    met=cube('met',True)
    rad=cube('rad',True)
    rows=[]
    for region,(west,east) in BOXES.items():
        pos=positions[inside(positions.longitude,region)]
        lon=met.longitude.values
        loc=dict(latitude=slice(36,46),longitude=lon[inside(lon,region)])
        m=met.sel(**loc)
        t=m.air_temperature.values
        q=m.specific_humidity.values
        valid=np.isfinite(t)&np.isfinite(q)
        p=m.level.values[None,:,None,None]*100.
        favorable=np.count_nonzero(persistent(t,q,p)&valid)
        area=6371.0088**2*radians(east-west)*(sin(radians(46))-sin(radians(36)))
        buf=io.BytesIO()
        pos.to_parquet(buf,index=False)
        # Byte budget covers region-clipped data tables; halo and software overhead are separate.
        size=buf.tell()+sum(a.nbytes for a in m.data_vars.values())+sum(a.nbytes for a in rad.sel(**loc).data_vars.values())
        rows.append(dict(region=region,aircraft=pos.icao.nunique(),positions=len(pos),area_km2=area,
                         density_per_1000_km2=len(pos)*1000/area,valid_cells=int(valid.sum()),
                         persistent_cells=int(favorable),persistent_pct=100*favorable/valid.sum(),
                         opencontrails_scenes=satellite_overlap(START),estimated_week_MiB=7*size/2**20))
    df=pd.DataFrame(rows)
    # Equal weight per informative factor. Identical satellite availability has no ranking power.
    factors=['aircraft','density_per_1000_km2','persistent_pct','opencontrails_scenes','estimated_week_MiB']
    parts=[]
    for k in factors:
        x=df[k]
        if x.max()==x.min():continue
        parts.append(x.min()/x if k=='estimated_week_MiB' else x/x.max())
    df['score']=sum(parts)/len(parts)
    df=df.sort_values(['score','estimated_week_MiB'],ascending=[False,True])
    df.to_csv(RESULTS/'pilot.csv',index=False)
    (RESULTS/'selection.json').write_text(json.dumps(dict(region=df.iloc[0].region,pilot_date=str(START)),indent=2))
    print(df.to_string(index=False))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('stage',choices=['pilot'])
    parser.parse_args()
    pilot()
