"""Run measured matching experiments serially so configurations do not compete for resources."""
import argparse,os,subprocess,sys
from pathlib import Path
import pandas as pd
ROOT=Path(__file__).resolve().parent

def combine(files):
    trials=pd.concat([pd.read_csv(f) for f in files],ignore_index=True)
    # Spark local mode runs inside the driver's JVM.
    if 'executors' in trials:trials['executors']=trials.executors.fillna(0).astype(int)
    if (trials.groupby('days')[['positions','valid','favorable']].nunique()!=1).any().any():
        raise ValueError('Benchmark configurations produced different answers')
    trials.to_csv(ROOT/'results'/'spark_benchmarks.csv',index=False)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--repeats',type=int,default=2)
    a=parser.parse_args()
    paths=[]
    for index,master in enumerate(['local[1]','local[2]','local-cluster[2,1,768]']):
        path=ROOT/'work'/f'trials-{index}.csv';paths.append(path)
        cmd=[sys.executable,'scaling.py','--master',master,'--csv',str(path),'--repeats',str(a.repeats)]
        if index==1:cmd.append('--strategies')
        subprocess.run(cmd,cwd=ROOT,check=True)
    combine(paths)
