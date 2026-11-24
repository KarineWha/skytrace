"""Benchmark actual Spark weather interpolation and atmospheric screening."""
import argparse
import subprocess
import sys
import time
from pathlib import Path
import pandas as pd
from pyspark.sql import functions as F
from stream import ROOT, WORK, INPUT_SCHEMA, session, matched

def trials(a):
    spark=session(a.master)
    try:
        files=sorted((WORK/'replay').glob('*.parquet')) if not a.input else None
        rows=[]
        def measure(days,parts,reuse,layout):
            paths=([str(p) for p in files[:days]] if files is not None else
                   [a.input.rstrip('/')+'/tracks-'+str(d.date())+'.parquet' for d in pd.date_range('2024-01-15',periods=days)])
            start=time.perf_counter()
            src=spark.read.schema(INPUT_SCHEMA).parquet(*paths)
            df=matched(src,a.weather,parts,reuse,(0,),layout)
            row=df.agg(F.count('*'),F.count('pcr_0'),F.sum('pcr_0')).first()
            sec=time.perf_counter()-start
            return dict(master=spark.sparkContext.master,slots=spark.sparkContext.defaultParallelism,
                        executors=int(spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size())-1,days=days,partitions=parts,layout=layout,weather_reuse=reuse,positions=row[0],
                        valid=row[1],favorable=row[2],seconds=sec,positions_per_second=row[0]/sec)
        measure(1,4,True,'round_robin')
        cases=[(n,4,True,'round_robin') for n in [1,3,7]]
        if a.strategies:cases.extend([(1,4,False,'round_robin'),(1,4,True,'aircraft'),(1,2,True,'round_robin')])
        for repeat in range(1,a.repeats+1):
            for case in (cases if repeat%2 else reversed(cases)):
                trial=measure(*case);trial['repeat']=repeat;rows.append(trial)
                pd.DataFrame(rows).to_csv(a.csv,index=False)
    finally:spark.stop()

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--master',required=True)
    p.add_argument('--input',help='Shared directory containing the seven named pilot/weekly partitions')
    p.add_argument('--weather',default=str(WORK/'weather'))
    p.add_argument('--strategies',action='store_true')
    p.add_argument('--repeats',type=int,default=2)
    p.add_argument('--csv',required=True)
    trials(p.parse_args())
