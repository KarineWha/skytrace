"""Model baseline warming and hypothetical level changes on continuous cruise tracks."""
import argparse
import numpy as np
import pandas as pd
import pyarrow.dataset as pads
from pycontrails import Flight, MetDataset
from pycontrails.models.cocip import Cocip
from pycontrails.models.ps_model import PSFlight
from pipeline import RESULTS, cube
from tracks import ROOT

def select_segments(limit):
    counts=pd.read_parquet(RESULTS/'flight_screening').sort_values('pcr_seconds',ascending=False)
    # Allow a full 12 hours of evolution inside this week's radiation support.
    for key in ['first_utc','last_utc']:counts[key]=pd.to_datetime(counts[key],utc=True)
    counts=counts[(counts.pcr_seconds>=60)&(counts.first_utc>=pd.Timestamp('2024-01-15 00:30',tz='UTC'))&
                  (counts.last_utc<=pd.Timestamp('2024-01-21 10:30',tz='UTC'))]
    ids=set(counts.flight_id)
    columns=['flight_id','timestamp','longitude','latitude','altitude_ft','pcr_0']
    groups=[]
    for batch in pads.dataset(RESULTS/'waypoints',format='parquet',partitioning='hive').to_batches(columns=columns):
        frame=batch.to_pandas()
        groups.append(frame[frame.flight_id.isin(ids)])
    df=pd.concat(groups)
    df['timestamp']=pd.to_datetime(df.timestamp,utc=True)
    df=df.sort_values(['flight_id','timestamp'])
    # One continuous segment per regional flight. Do not bridge receiver gaps for the fuel model.
    dt=df.groupby('flight_id').timestamp.diff().dt.total_seconds()
    df['segment']=(dt.isna()|(dt>120)).cumsum()
    g=df.groupby('segment',sort=False)
    df['secs']=(-g.timestamp.diff(-1).dt.total_seconds()).fillna(0)
    df['exposure']=df.secs*df.pcr_0.fillna(0)
    summary=g.agg(fid=('flight_id','first'),exposure=('exposure','sum'),duration=('secs','sum'),
                  low=('altitude_ft','min'),high=('altitude_ft','max'),start=('timestamp','min'))
    # Select steady cruise sections that can be shifted within FL280–FL410.
    summary=summary[(summary.duration>=600)&(summary.exposure>=60)&(summary.low>=28000)&
                    (summary.high<=41000)&(summary.high-summary.low<=1200)]
    summary=summary.sort_values(['exposure','fid'],ascending=[False,True]).drop_duplicates('fid')
    if limit:
        summary['day_rank']=summary.groupby(summary.start.dt.date).cumcount()
        summary=summary.sort_values(['day_rank','exposure','fid'],ascending=[True,False,True]).head(limit)
    return [(summary.loc[k,'fid'],df[df.segment==k].copy()) for k in summary.index]

def atmosphere(start,end):
    met=cube('met').sel(time=slice(start-pd.Timedelta(hours=6),end+pd.Timedelta(hours=18)))
    rad=cube('rad').sel(time=slice(start-pd.Timedelta(hours=1),end+pd.Timedelta(hours=13))).expand_dims(level=[-1])
    rad.time.attrs['shift_radiation_time']='-30 minutes'
    # Fluxes have already been converted from J/m² per hour to mean W/m².
    return MetDataset(met),MetDataset(rad)

def evaluate(frame,shift,met,rad,fid,typecode):
    altitude=frame.altitude_ft.to_numpy()+shift
    if altitude.min()<28000 or altitude.max()>41000:
        return None
    ps=PSFlight(met=met)
    imputed=not ps.check_aircraft_type_availability(typecode,raise_error=False)
    used='A320' if imputed else typecode
    track=Flight(longitude=frame.longitude.to_numpy(),latitude=frame.latitude.to_numpy(),altitude_ft=altitude,
                 time=frame.timestamp.dt.tz_localize(None).to_numpy(dtype='datetime64[ns]'),
                 attrs={'flight_id':fid,'aircraft_type':used})
    flight=track.resample_and_fill(freq='1min')
    performance=ps.eval(flight)
    dt=np.diff(performance['time'])/np.timedelta64(1,'s')
    fuel=np.sum(performance['fuel_flow'][:-1]*dt)
    if not np.isfinite(fuel) or fuel<=0:raise ValueError(f'Invalid fuel for {fid}')
    sim=Cocip(met=met,rad=rad,max_age=np.timedelta64(12,'h'),humidity_scaling=None)
    out=sim.eval(performance)
    ef=out['ef']
    # CoCiP uses zero EF on valid non-forming waypoints; the trailing point has no segment.
    valid=np.isfinite(ef[:-1])
    if not valid.any():raise ValueError(f'No modeled segments for {fid}')
    return dict(flight_id=fid,shift_ft=shift,source_type=typecode,modeled_type=used,type_imputed=imputed,minutes=len(dt),
                energy_forcing_J=float(np.nansum(ef[:-1])),fuel_kg=float(fuel),co2_kg=float(3.16*fuel),
                ef_valid_segments=int(valid.sum()))

def main(limit,alternatives):
    segments=select_segments(limit)
    if not segments:raise ValueError('No eligible continuous cruise tracks')
    start=min(d.timestamp.min() for _,d in segments).tz_localize(None)
    end=max(d.timestamp.max() for _,d in segments).tz_localize(None)
    met,rad=atmosphere(start,end)
    types=pd.read_csv(ROOT/'data'/'aircraft_types.csv',dtype=str).set_index('icao24').typecode.to_dict()
    rows=[]
    for fid,data in segments:
        rows.append(evaluate(data,0,met,rad,fid,types.get(fid.split('_')[0],'')))
    baselines={r['flight_id']:r for r in rows}
    ranked=sorted(segments,key=lambda x:-baselines[x[0]]['energy_forcing_J'])
    for fid,data in ranked[:alternatives]:
        for shift in (-4000,-2000,2000,4000):
            row=evaluate(data,shift,met,rad,fid,types.get(fid.split('_')[0],''))
            if row:rows.append(row)
    for r in rows:
        base=baselines[r['flight_id']]
        r['avoided_ef_J']=base['energy_forcing_J']-r['energy_forcing_J']
        r['extra_fuel_kg']=r['fuel_kg']-base['fuel_kg']
        r['extra_co2_kg']=3.16*r['extra_fuel_kg']
    output=pd.DataFrame(rows)
    if (RESULTS/'flight_routes').exists():
        routes=pd.read_parquet(RESULTS/'flight_routes',columns=['flight_id','origin','destination'])
        output=output.merge(routes,on='flight_id',how='left',validate='many_to_one')
    output.to_csv(RESULTS/'altitude_scenarios.csv',index=False)
    ranking=output[output.shift_ft==0].sort_values('energy_forcing_J',ascending=False).copy()
    warming=ranking.energy_forcing_J.clip(lower=0)
    ranking['cumulative_share_of_sample_positive_EF']=warming.cumsum()/warming.sum() if warming.sum()>0 else np.nan
    ranking.to_csv(RESULTS/'modeled_baseline_ranking.csv',index=False)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--limit',type=int,default=28,help='Number of screened tracks to model; 0 selects all eligible.')
    p.add_argument('--alternatives',type=int,default=3,help='Model alternatives on this many top baseline EF tracks.')
    a=p.parse_args();main(a.limit,a.alternatives)
