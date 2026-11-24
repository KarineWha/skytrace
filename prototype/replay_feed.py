"""Publish archived positions in chronological event-time chunks for classroom demonstrations."""
import argparse
import os
from pathlib import Path
import time
import uuid
import pandas as pd
from tracks import ROOT

def replay(inbox,mins,delay,days):
    inbox.mkdir(parents=True,exist_ok=True)
    for file in sorted((ROOT/'data').glob('tracks-*.parquet'))[:days]:
        data=pd.read_parquet(file).sort_values('timestamp')
        for timestamp,chunk in data.groupby(data.timestamp.dt.floor(f'{mins}min'),sort=True):
            target=inbox/f'replay-{timestamp:%Y%m%dT%H%M}.parquet'
            if target.exists():continue
            temp=inbox/f'.{uuid.uuid4().hex}.tmp'
            try:
                chunk.to_parquet(temp,index=False,coerce_timestamps='us')
                try:os.link(temp,target)
                except FileExistsError:continue
            finally:temp.unlink(missing_ok=True)
            print(timestamp,len(chunk),flush=True)
            time.sleep(delay)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--inbox',type=Path,required=True)
    p.add_argument('--minutes',type=int,default=60,choices=[5,15,30,60])
    p.add_argument('--delay',type=float,default=2);p.add_argument('--days',type=int,choices=range(1,8),default=7)
    a=p.parse_args()
    if a.delay<0:p.error('delay must be nonnegative')
    replay(a.inbox,a.minutes,a.delay,a.days)
