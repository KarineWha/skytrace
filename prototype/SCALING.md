# Spark scaling experiments

## What was timed

Each timed job reads archived flight Parquet, applies the regional cruise filters, redistributes observations, interpolates temperature and humidity from the 0.25° weather grid, evaluates the baseline physical criterion and aggregates position, valid-weather and favorable-position counts. The final reduction forces evaluation of the weather match; merely counting input rows could let Spark skip it. The normal streaming job also screens four altitude offsets. The benchmark times baseline-only matching so the same workload can be compared across configurations.

One warm-up job precedes each configuration, followed by two recorded passes with the case order reversed on pass two. Time starts before the Parquet read and stops after Spark returns the aggregates. Spark application startup, weather download/preparation, climate-model runs and dashboard rendering are excluded. The Spark benchmark uses bounded DataFrames and the same worker routine as the stream. Actual stream trigger latencies, including output commits, are separately recorded in results/stream_progress.json.

| Execution configuration | One day, 557,328 positions | Three days, 1,750,585 | Seven days, 4,217,704 |
|---|---:|---:|---:|
| One local task slot | 2.38 s | 6.33 s | 16.96 s |
| Two local task slots | 1.69 s | 3.30 s | 8.26 s |
| Two standalone-style Spark executors, one core each, same host | 1.64 s | 3.17 s | 8.22 s |

These are medians of two measured trials using four round-robin partitions and worker-side weather reuse. All configurations returned 206,504 favorable and 4,120,739 valid positions on the seven-day workload. The two-slot run was about 2.05× as fast as the one-slot run at this size. Two separate executors produced a similar time. All benchmarks shared one physical host; the packaged measurements do not estimate network or HDFS overhead across machines. Two trials are sufficient for a demonstration, not a precise general speedup estimate.

## Partitioning and weather reuse

On one day with two task slots, median elapsed times were 1.69 s for four round-robin partitions, 1.33 s for two, and 1.35 s for four partitions hashed by aircraft. Keeping weather slabs in an executor's Python worker cache took 1.69 s versus 1.58 s when reopening the local slab for each Arrow batch/day. Reuse did not deliver a measured speedup in this small warm-filesystem test. Python workers cache at most two daily slabs; the reload case still benefits from the OS page cache. The design avoids repeatedly loading the entire padded climate-model domain.

Run `python experiments.py` to reproduce all 24 recorded trials. Set `--repeats 5` to estimate variability. Results reflect available CPU and memory and will vary on a Mac. Each local-cluster worker is configured with 768 MiB and its executor requests 512 MiB. For the full course-cluster test, record worker count, available cores, job duration and the resulting CSV alongside the local measurements.

## Deploy the matching stage to a course cluster

The same stream and benchmark accept Hadoop-compatible source, output and checkpoint URIs. The general Python orchestration and climate dashboard remain local to the driver. The example below assumes a YARN cluster, writable HDFS home, Spark 4.0.2, and the same Python 3.11 environment on every worker. If your cluster uses a different version, validate it first. This recipe was not executed on NYU infrastructure.

```bash
python stream.py prepare
hdfs dfs -mkdir -p "/user/$USER/skytrace/incoming"
hdfs dfs -put work/replay/*.parquet "/user/$USER/skytrace/incoming/"
(cd work/weather && zip -q ../weather-slabs.zip *.npz)
spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 1 --archives "work/weather-slabs.zip#weather" stream.py replay --input "hdfs:///user/$USER/skytrace/incoming" --weather sparkfiles://weather --output "hdfs:///user/$USER/skytrace/matched" --checkpoint "hdfs:///user/$USER/skytrace/checkpoint" --partitions 8
spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 1 finalize_stream.py --input "hdfs:///user/$USER/skytrace/matched" --output "hdfs:///user/$USER/skytrace/summary"
```

Set the cluster's Python interpreter explicitly if needed. Package the Python environment with an environment-packing tool or install the same locked requirements on the workers. The client-side driver must see the extracted project, including the selection JSON. The driver distributes the matching module using Spark's addPyFile. The weather archive above works for a fixed historical run. For ongoing weather, point workers at a shared incrementally populated directory or HDFS URI with libhdfs available to PyArrow.

For a measured cluster comparison, invoke the following with two and four executors separately, keeping dataset, cores per executor, partitions and repeats fixed. Use distinct output CSV names.
```bash
spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 1 --archives "work/weather-slabs.zip#weather" scaling.py --master yarn --input "hdfs:///user/$USER/skytrace/incoming" --weather sparkfiles://weather --csv trials-2-executors.csv --strategies --repeats 3
```
Disable dynamic allocation for fixed-executor experiments if it is enabled on the cluster. Actual executor registrations are recorded in the raw trial table. Spark UI job stages and the optional Spark event log can be used to inspect shuffle and task behavior.

As an additional regression check, all seven output partitions were compared with the earlier interpolation implementation, keyed by ICAO address and recorded timestamp. All regional segment IDs and all five nullable baseline/altitude screening flags agreed for every retained position.
