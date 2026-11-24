"""Run the one-week study with checkpointed Spark matching and optional scaling experiments."""
import argparse,os,subprocess,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parent
def task(*args):
    subprocess.run([sys.executable,*args],cwd=ROOT,check=True)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch',action='store_true',help='Redownload archived aircraft and ERA5 input files.')
    p.add_argument('--benchmark',action='store_true',help='Rerun scaling experiments before rendering.')
    p.add_argument('--master',default='local[2]')
    p.add_argument('--model-limit',type=int,default=28)
    p.add_argument('--alternatives',type=int,default=3)
    a=p.parse_args()
    if a.master.startswith('local'):
        os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    os.environ.setdefault('PYSPARK_PYTHON',sys.executable)
    if a.fetch:
        task('tracks.py','pilot');task('weather.py')
    task('pipeline.py','pilot')
    if a.fetch:task('tracks.py','week')
    task('stream.py','prepare')
    task('stream.py','replay','--master',a.master)
    task('finalize_stream.py','--master',a.master)
    if a.fetch:task('metadata.py')
    task('routes.py','--master',a.master)
    task('model.py','--limit',str(a.model_limit),'--alternatives',str(a.alternatives))
    if a.benchmark:task('experiments.py')
    task('report.py');task('verify.py');task('manifest.py')
