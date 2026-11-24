"""Integration test for two actual deliveries and a checkpoint restart."""
import json
import tempfile
import time
from pathlib import Path
import pyarrow.parquet as pq
from stream import ROOT,WORK,session,start

def await_rows(query,wanted,timeout=90):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        if query.exception():raise RuntimeError(query.exception())
        total=sum(p.numInputRows for p in query.recentProgress)
        if total>=wanted:return
        time.sleep(.5)
    raise TimeoutError('No committed micro-batch')

def publish(table,inbox,name):
    temp=inbox.parent/(name+'.tmp')
    pq.write_table(table,temp)
    temp.replace(inbox/name)

def main():
    src=pq.ParquetFile(ROOT/'data'/'tracks-2024-01-16.parquet')
    a,b=tuple(next_batch for _,next_batch in zip(range(2),src.iter_batches(batch_size=2000)))
    spark=session('local[2]')
    try:
        with tempfile.TemporaryDirectory(dir=WORK) as tmp:
            home=Path(tmp);inbox=home/'inbox';inbox.mkdir()
            output=home/'out';checkpoint=home/'chk'
            q=start(spark,inbox,WORK/'weather',output,checkpoint,2,True)
            try:
                import pyarrow as pa
                publish(pa.Table.from_batches([a]),inbox,'first.parquet')
                await_rows(q,2000)
            finally:q.stop()
            q=start(spark,inbox,WORK/'weather',output,checkpoint,2,True)
            try:
                publish(pa.Table.from_batches([b]),inbox,'second.parquet')
                await_rows(q,2000)
            finally:q.stop()
            df=spark.read.parquet(str(output))
            rows=df.count();unique=df.select('icao','timestamp').distinct().count()
            assert rows==unique==4000
            result=dict(first_delivery=2000,second_delivery=2000,output_rows=rows,unique_positions=unique,restarted=True)
            (ROOT/'results'/'restart_test.json').write_text(json.dumps(result,indent=2))
            print(result)
    finally:spark.stop()
if __name__=='__main__':main()
