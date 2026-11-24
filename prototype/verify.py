"""Verify the pilot, study window, exclusive longitude boundary and modeled comparisons."""
import json
import numpy as np
import pandas as pd
from tracks import ROOT, BOXES, inside

def main():
    r=ROOT/'results'
    p=pd.read_csv(r/'pilot.csv').set_index('region')
    w,e,c=BOXES
    assert p.loc[c,'positions']==p.loc[w,'positions']+p.loc[e,'positions']
    assert max(p.loc[w,'aircraft'],p.loc[e,'aircraft'])<=p.loc[c,'aircraft']<=p.loc[w,'aircraft']+p.loc[e,'aircraft']
    assert p.loc[c,'valid_cells']==p.loc[w,'valid_cells']+p.loc[e,'valid_cells']
    assert p.loc[c,'persistent_cells']==p.loc[w,'persistent_cells']+p.loc[e,'persistent_cells']
    assert np.allclose(p.persistent_pct,100*p.persistent_cells/p.valid_cells)
    winner=json.loads((r/'selection.json').read_text())['region']
    assert p.score.idxmax()==winner
    daily=pd.read_csv(r/'daily.csv')
    assert daily.day.tolist()==pd.date_range('2024-01-15','2024-01-21').strftime('%Y-%m-%d').tolist()
    assert daily.positions.iloc[0]==p.loc[winner,'positions']
    df=pd.read_parquet(r/'waypoints',columns=['day','longitude','latitude','altitude_ft','icao'])
    assert df.latitude.between(36,46).all() and inside(df.longitude,winner).all()
    assert (df.altitude_ft*.3048>=7000).all() and len(df)==daily.positions.sum()
    assert df.groupby('day').icao.nunique().tolist()==daily.aircraft.tolist()
    assert int(daily.valid_waypoints.sum())==4_120_739 and int(daily.favorable_waypoints.sum())==206_504
    bench=pd.read_csv(r/'spark_benchmarks.csv')
    assert (bench[bench.days==7].positions==len(df)).all() and (bench[bench.days==7].favorable==daily.favorable_waypoints.sum()).all()
    rows=pd.read_csv(r/'altitude_scenarios.csv')
    assert len(rows)>0 and (rows.fuel_kg>0).all()
    baseline=rows[rows.shift_ft==0].set_index('flight_id')
    assert np.allclose(rows.avoided_ef_J,rows.flight_id.map(baseline.energy_forcing_J)-rows.energy_forcing_J)
    assert np.allclose(rows.extra_fuel_kg,rows.fuel_kg-rows.flight_id.map(baseline.fuel_kg))
    flights=pd.read_parquet(r/'flight_routes',columns=['flight_id','origin','destination'])
    pairs=pd.read_csv(r/'airport_pairs.csv')
    assert flights.flight_id.is_unique and len(flights)==62_196
    assert int(pairs.segments.sum())==flights.origin.notna().sum()
    for days,g in bench.groupby('days'):
        expected=daily.iloc[:int(days)]
        assert (g.positions==expected.positions.sum()).all() and (g.favorable==expected.favorable_waypoints.sum()).all()
    assert df.icao.nunique()==11_476 and int(rows.shift_ft.eq(0).sum())>0
    print(f'Checks passed for {len(df):,} positions, {df.icao.nunique():,} aircraft and {len(rows)} model runs.')
if __name__=='__main__':main()
