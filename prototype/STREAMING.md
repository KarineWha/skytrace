# Stream processing and classroom demo

## Replay with no outside services
`python run.py` uses Spark's available-now trigger to drain the seven bundled daily Parquet files. A file is a delivery unit. With one file per trigger, Spark commits seven micro-batches, storing day-partitioned Parquet in `work/matched` and offsets/commit metadata in `work/checkpoint`. Use the query's JSON progress records to see actual row counts and trigger latency. Input counts include the pilot day's western positions before the region filter.

For a live classroom demonstration, start these two terminals from the project folder with the same activated Python environment. Use a fresh demo directory for a fresh demonstration.

**Terminal 1 — keep the stream listening**
```bash
mkdir -p work/demo/inbox
python stream.py prepare
python stream.py watch --master 'local[2]' --input "$PWD/work/demo/inbox" --weather "$PWD/work/weather" --output "$PWD/work/demo/matched" --checkpoint "$PWD/work/demo/checkpoint"
```

**Terminal 2 — deliver genuine observations in event-time order**
```bash
python replay_feed.py --inbox work/demo/inbox --days 1 --minutes 60 --delay 2
```

This publishes one hour of actual archive positions every two seconds. A new file is visible only after its write completes. The consumer checks for files every ten seconds and ingests at most one file per trigger. The producer may finish first. The Stream progress view in the dashboard reads `work/live_progress.json` and can be refreshed. To demonstrate recovery, stop the consumer, leave the inbox intact, then restart it with the same output **and** checkpoint. Leave the Spark file sink's hidden metadata directory intact. The restart test script delivers two disjoint sets of 2,000 real records on opposite sides of a restart and checks committed unique event keys.

## Ongoing observations and real forecast weather
For actual new dates, use a separate inbox, weather directory, sink and checkpoint. The included January ERA5 fields only cover the historical study. The live adapter can build real 0.25° NOAA GFS forecast slabs for each new UTC day before publishing OpenSky records. Each daily slab uses the prior day's 18 UTC run and five six-hourly forecast valid times spanning the entire event day. Forecast and historical reanalysis outputs should remain labeled as separate experiments.

```bash
mkdir -p work/live/inbox work/live/weather
python stream.py watch --master 'local[2]' --input "$PWD/work/live/inbox" --weather "$PWD/work/live/weather" --output "$PWD/work/live/matched" --checkpoint "$PWD/work/live/checkpoint"
```

In a second terminal:
```bash
python live_feed.py --inbox work/live/inbox --forecast-dir work/live/weather --interval 120
```

The producer requests regional OpenSky state vectors, checks the timestamp of the position itself, keeps recent airborne cruise observations and converts barometric altitude from meters to feet. It accepts an `OPENSKY_ACCESS_TOKEN` environment variable if your API access requires OAuth. Respect your provider's rate and credit limits. `--once` captures a single available snapshot. The adapter attempts recovery from connection errors and honors the retry hint for HTTP 429. If weather acquisition fails, fix the weather source and restart the producer. Observations during producer downtime require a source-side archive for recovery. The submitted result set contains zero live observations outside January 15–21.

GFS is used for live atmospheric screening. Retrospective EF and fuel evaluation use ERA5 met and radiation along continuous observed segments. New dates do not automatically produce a real-time fleet-wide warming estimate.

## Streaming contract
- Publish immutable Parquet batches with `icao` string, `timestamp` UTC timestamp, `latitude` and `longitude` double, `altitude_ft` int and `source` string. Use unique stable names and atomic publication; never modify previously published files.
- Because forecasts can change, pin one forecast version per weather directory and stream run. The worker cache contains at most two event days. Supply bracketing forecast times for the full event window. An absent slab causes the batch to fail before the sink commit. Restore it and restart from the same checkpoint. Out-of-range interpolation returns a null, never a favorable or unfavorable guess.
- File checkpoints provide replay protection for files seen by the consumer. Duplicate measurements deliberately put into *different* files can occur at the streaming waypoint sink. The bounded Spark finalization deduplicates by aircraft and 30-second bin before aggregating. It orders by event time across micro-batch boundaries.
- The always-on component is per-position weather matching/screening. Run `finalize_stream.py --input PATH --output PATH` on a bounded committed snapshot to refresh flight and corridor summaries. In the seven-day study this happens after the replay drains. Climate simulation, airport attribution and the retrospective dashboard tables are bounded steps.
