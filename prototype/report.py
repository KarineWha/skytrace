"""Generate a small self-contained HTML report from the saved results."""
from pathlib import Path
import base64,io,json
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.dataset as pads
from tracks import ROOT, BOXES
R=ROOT/'results'

def chart(fig):
    image=io.BytesIO()
    fig.savefig(image,format='png',dpi=145,bbox_inches='tight',facecolor='white')
    plt.close(fig)
    return base64.b64encode(image.getvalue()).decode()

def main():
    region=json.loads((R/'selection.json').read_text())['region']
    p=pd.read_csv(R/'pilot.csv')
    d=pd.read_csv(R/'daily.csv')
    s=pd.read_csv(R/'altitude_scenarios.csv')
    bench=pd.read_csv(R/'spark_benchmarks.csv').groupby(['master','days','partitions','layout','weather_reuse'],as_index=False)[['positions','seconds','positions_per_second']].median()
    f=pd.read_parquet(R/'flight_screening')
    w,e=BOXES[region]
    bins=(np.arange(w,e+.251,.25),np.arange(36,46.251,.25))
    count=np.zeros((len(bins[0])-1,len(bins[1])-1))
    hits=count.copy()
    for batch in pads.dataset(R/'waypoints',format='parquet',partitioning='hive').to_batches(columns=['longitude','latitude','pcr_0']):
        a=batch.to_pandas().dropna()
        for target,frame in [(count,a),(hits,a[a.pcr_0==1])]:
            target+=np.histogram2d(frame.longitude,frame.latitude,bins=bins)[0]
    fig,ax=plt.subplots(figsize=(6,3.8))
    share=np.divide(100*hits,count,out=np.full_like(count,np.nan),where=count>0)
    obj=ax.pcolormesh(*bins,share.T,cmap='viridis',shading='flat')
    ax.set(xlabel='Longitude (°)',ylabel='Latitude (°)',title='Share of matched cruise positions in favorable air')
    fig.colorbar(obj,ax=ax,label='% of matched positions')
    mapimg=chart(fig)
    fig,ax=plt.subplots(figsize=(6,3))
    ax.bar(d.day.str[-2:],d.favorable_pct,color='#176b79')
    ax.set(xlabel='January 2024 · UTC day',ylabel='Favorable positions (%)')
    ax.spines[['top','right']].set_visible(False)
    dailyimg=chart(fig)
    p=p[['region','aircraft','density_per_1000_km2','persistent_pct','opencontrails_scenes','estimated_week_MiB','score']].copy()
    p.columns=['Region','Aircraft','Positions / 1,000 km²','Favorable cells (%)','Overlapping scenes','Week (MiB)','Score']
    s=s.assign(EF_GJ=s.energy_forcing_J/1e9,avoided_GJ=s.avoided_ef_J/1e9)
    s=s[['flight_id','shift_ft','EF_GJ','avoided_GJ','extra_fuel_kg','extra_co2_kg']]
    s.columns=['Regional flight ID','Shift (ft)','EF (GJ)','EF avoided (GJ)','Extra fuel (kg)','Extra CO₂ (kg)']
    def table(x):return x.to_html(index=False,border=0,float_format=lambda n:f'{n:,.2f}')
    doc=f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SkyTrace · Great Lakes cruise study</title><style>body{{font:16px/1.5 system-ui,sans-serif;color:#162f3b;background:#f3f6f4;margin:0}}main{{max-width:1040px;margin:auto;padding:32px 20px}}h1{{font:52px Georgia,serif;margin:8px 0}}h2{{margin:36px 0 8px}}section{{background:white;padding:14px 20px;margin:14px 0;overflow-x:auto;border-radius:8px}}table{{border-collapse:collapse;font-size:14px;width:100%}}td,th{{text-align:right;padding:7px;border-bottom:1px solid #dbe3e1}}td:first-child,th:first-child{{text-align:left}}img{{width:min(100%,620px)}}p{{max-width:80ch}}small{{color:#405b65}}</style><main>
<small>JANUARY 15–21, 2024 • UTC</small><h1>SkyTrace</h1><p>{region} · {int(d.positions.sum()):,} cruise positions across seven days. {int((f.pcr_seconds>=60).sum()):,} regional flight segments accumulated at least one minute in conditions favorable to persistent contrails.</p>
<h2>Choosing the study region</h2><section>{table(p)}</section><p>January 15 pilot. Counts use a 7,000 m altitude threshold and one observed position per aircraft per 30-second bin. Atmospheric percentages use pressure-level grid cells across four ERA5 times. OpenContrails supplied no labeled scenes for this week. Storage extrapolates clipped input tables from the pilot.</p>
<h2>Where and when conditions were favorable</h2><section><img alt="Map of regional favorable waypoint percentages" src="data:image/png;base64,{mapimg}"><img alt="Daily share of cruise positions in favorable air" src="data:image/png;base64,{dailyimg}"></section>
<h2>Altitude scenarios</h2><p>CoCiP energy forcing (EF) and Poll–Schumann fuel estimates cover continuous portions of selected flights. Positive avoided EF means less modeled warming. Aircraft types come from the January 2024 OpenSky reference snapshot. The CSV flags any A320 fallback. Fuel changes exclude transitions to and from the alternate altitude. The labeled satellite archive has no observations for this week.</p><section>{table(s)}</section>
<h2>Spark benchmark</h2><p>Median elapsed time for reading, redistributing, matching real flight positions to weather and aggregating a baseline flag. Each Spark configuration uses the same physical host. Full trials appear in spark_benchmarks.csv.</p><section>{table(bench)}</section></main></html>"""
    (ROOT/'SkyTrace.html').write_text(doc,encoding='utf-8')
if __name__=='__main__':main()
