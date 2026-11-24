"""Interactive course dashboard. Run with streamlit run dashboard.py."""
from pathlib import Path
import json
import pandas as pd
import plotly.express as px
import streamlit as st
import pyarrow.dataset as ds
ROOT=Path(__file__).resolve().parent
R=ROOT/'results'
st.set_page_config(page_title='SkyTrace',layout='wide')
st.title('SkyTrace')
st.caption('Eastern Midwest / Great Lakes · January 15–21, 2024 · UTC')
section=st.sidebar.radio('Explore',['Atmospheric conditions','Airport routes','Regional corridors','Altitude experiments','Spark scaling','Stream progress'])
if section=='Atmospheric conditions':
    cond=pd.read_parquet(R/'conditions')
    cond['day']=cond.day.astype(str)
    day=st.selectbox('Day',sorted(cond.day.unique()))
    a=cond[cond.day==day].copy()
    a['Favorable (%)']=100*a.favorable/a.valid
    st.plotly_chart(px.density_heatmap(a,x='hour_utc',y='altitude_band_ft',z='Favorable (%)',histfunc='avg',
                    nbinsx=24,nbinsy=a.altitude_band_ft.nunique(),labels={'hour_utc':'UTC hour','altitude_band_ft':'Altitude band (ft)'}))
    st.caption('Bands are 2,000 ft tall. Percentages use positions with valid weather matches.')
    st.dataframe(a,hide_index=True)
elif section=='Airport routes':
    pairs=pd.read_csv(R/'airport_pairs.csv')
    origin=st.selectbox('Departure airport',sorted(pairs.origin.unique()))
    subset=pairs[pairs.origin==origin].copy()
    subset['exposure_hours']=subset.pcr_seconds/3600
    st.plotly_chart(px.bar(subset.nlargest(15,'exposure_hours'),x='destination',y='exposure_hours'))
    st.caption('Unique matches to reported domestic flights. Exposure measures time spent in favorable air.')
    st.dataframe(subset,hide_index=True)
    modeled=pd.read_csv(R/'altitude_scenarios.csv')
    baseline=modeled[(modeled.shift_ft==0)&(modeled.origin==origin)].copy()
    if len(baseline):
        baseline['baseline_EF_TJ']=baseline.energy_forcing_J/1e12
        st.subheader('Modeled cruise sections on these routes')
        st.dataframe(baseline[['flight_id','origin','destination','modeled_type','baseline_EF_TJ','fuel_kg']],hide_index=True)
elif section=='Regional corridors':
    c=pd.read_parquet(R/'corridors')
    c['favorable_hours']=c.pcr_seconds/3600
    c=c.sort_values('favorable_hours',ascending=False)
    st.caption('Entry and exit are the first and last observed 1° cells inside the region. Airport pairs are unavailable.')
    st.dataframe(c.head(30),hide_index=True)
    f=pd.read_parquet(R/'flight_screening').sort_values('pcr_seconds',ascending=False)
    row=st.selectbox('Inspect corridor',list(c.head(30).index),format_func=lambda i:f"{c.loc[i,'entry_cell']} → {c.loc[i,'exit_cell']}")
    legs=f[(f.entry_cell==c.loc[row,'entry_cell'])&(f.exit_cell==c.loc[row,'exit_cell'])]
    fid=st.selectbox('Regional flight segment',legs.flight_id.head(100))
    path=ds.dataset(R/'waypoints',format='parquet',partitioning='hive').to_table(columns=['timestamp','longitude','latitude','pcr_0'],filter=ds.field('flight_id')==fid).to_pandas().sort_values('timestamp')
    st.plotly_chart(px.scatter(path,x='longitude',y='latitude',color=path.pcr_0.map({1:'Favorable',0:'Other'}).fillna('Missing weather'),
                               hover_data=['timestamp'],labels={'color':'Conditions'}))
elif section=='Altitude experiments':
    a=pd.read_csv(R/'altitude_scenarios.csv')
    fid=st.selectbox('Modeled cruise segment',a.flight_id.unique())
    v=a[a.flight_id==fid].copy()
    v['avoided_EF_TJ']=v.avoided_ef_J/1e12
    st.plotly_chart(px.scatter(v,x='extra_fuel_kg',y='avoided_EF_TJ',text='shift_ft',hover_data=['modeled_type','extra_co2_kg']))
    st.caption('Positive avoided energy forcing means less modeled warming. Fuel compares cruise sections and excludes level transitions.')
    st.dataframe(v,hide_index=True)
elif section=='Spark scaling':
    a=pd.read_csv(R/'spark_benchmarks.csv')
    v=a[(a.partitions==4)&a.weather_reuse&(a.layout=='round_robin')].groupby(['master','positions'],as_index=False).seconds.median()
    st.plotly_chart(px.line(v,x='positions',y='seconds',color='master',markers=True,labels={'seconds':'Median matching time (s)'}))
    st.dataframe(a,hide_index=True)
else:
    src=st.radio('Stream',['Historical replay','Active watch'])
    path=R/'stream_progress.json' if src=='Historical replay' else ROOT/'work/live_progress.json'
    if path.exists():
        progress=json.loads(path.read_text())
        st.dataframe(pd.DataFrame([dict(batch=x['batchId'],input_rows=x['numInputRows'],trigger_ms=x['durationMs'].get('triggerExecution'),timestamp=x['timestamp']) for x in progress]),hide_index=True)
    else:st.info('No batches published for this stream yet.')
    st.button('Refresh')
