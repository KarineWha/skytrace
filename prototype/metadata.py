"""Match observed addresses to the January 2024 OpenSky aircraft reference snapshot."""
from pathlib import Path
import pandas as pd
from tracks import ROOT
URL='https://s3.opensky-network.org/data-samples/metadata/aircraftDatabase-2024-01.csv'

def main():
    ids=set(pd.read_parquet(ROOT/'results'/'waypoints',columns=['icao']).icao.unique())
    frames=[]
    for chunk in pd.read_csv(URL,usecols=['icao24','typecode'],dtype='string',chunksize=100000):
        chunk['icao24']=chunk.icao24.str.strip().str.lower()
        frames.append(chunk[chunk.icao24.isin(ids)].dropna())
    data=pd.concat(frames).drop_duplicates()
    data=data[data.typecode.str.fullmatch('[A-Z0-9]{2,4}')]
    # Ambiguous address-to-type matches are left unmapped.
    data=data[~data.duplicated('icao24',keep=False)].sort_values('icao24')
    data.to_csv(ROOT/'data'/'aircraft_types.csv',index=False)
if __name__=='__main__':main()
