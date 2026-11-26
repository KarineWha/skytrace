"""Streaming weather screening (Spark Structured Streaming).

Modes:
  prepare  write each study day of the `flights` table as one delivery file in the
           streaming contract (<interim>/stream/days/), and copy them into the
           replay inbox (<interim>/stream/replay/inbox)
  replay   drain the inbox one file per micro-batch, then stop; progress goes to
           <processed>/stream_progress.json
  watch    keep polling an inbox every 10 s (classroom demo or live feed)

Replay the study:
    python jobs/stream_match.py prepare
    python jobs/stream_match.py replay --master "local[4]"

Live demo, two terminals (fresh folders give a fresh demo):
    python jobs/stream_match.py watch --master "local[2]" --input data/interim/stream/demo/inbox \
        --output data/interim/stream/demo/matched --checkpoint data/interim/stream/demo/checkpoint
    python -m skytrace.streaming.feeds replay --inbox data/interim/stream/demo/inbox --days 1

Restarting with the same --output and --checkpoint resumes exactly where it stopped.
Rebuild flight segments and summaries from a committed sink with jobs/finalize_stream.py.
"""

from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from skytrace.config import data_paths, load_config


def prepare(cfg) -> None:
    import pandas as pd
    import pyarrow as pa
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    from skytrace.streaming.feeds import CONTRACT

    paths = data_paths(cfg)
    days_dir = paths.stream / "days"
    inbox = paths.stream / "replay" / "inbox"
    days_dir.mkdir(parents=True, exist_ok=True)
    inbox.mkdir(parents=True, exist_ok=True)
    by_date = ds.partitioning(pa.schema([("date", pa.string())]), flavor="hive")
    flights = ds.dataset(paths.processed / "flights", format="parquet", partitioning=by_date)
    for day in cfg["time"]["sampled_days"]:
        t = flights.to_table(
            columns=["icao24", "ts", "lat", "lon", "baro_altitude_m", "source"],
            filter=ds.field("date") == str(day),
        ).to_pandas()
        t = t.sort_values(["ts", "icao24"])
        frame = pd.DataFrame(
            {
                "icao": t.icao24,
                "timestamp": t.ts.dt.as_unit("ms"),
                "latitude": t.lat,
                "longitude": t.lon,
                "altitude_ft": (t.baro_altitude_m / 0.3048).round().astype("int32"),
                "source": t.source,
            }
        )
        table = pa.Table.from_pandas(frame, schema=CONTRACT, preserve_index=False)
        target = days_dir / f"positions-{day}.parquet"
        pq.write_table(table, target)
        if not (inbox / target.name).exists():
            shutil.copyfile(target, inbox / target.name)
        print(target, table.num_rows, flush=True)


def run(a, cfg) -> None:
    from skytrace.common.spark import spark_session
    from skytrace.flights.transform import boxes_from_config
    from skytrace.streaming.query import follow, start

    paths = data_paths(cfg)
    base = paths.stream / ("replay" if a.mode == "replay" else "live")
    region, _, _ = boxes_from_config(cfg)
    c = cfg["contrails"]
    progress = a.progress or (
        paths.processed / "stream_progress.json" if a.mode == "replay" else base / "progress.json"
    )
    spark = spark_session("skytrace-stream", a.master, local_dir=a.local_dir)
    try:
        query = start(
            spark,
            a.input or str(base / "inbox"),
            a.weather or str(paths.weather_slabs),
            a.output or str(base / "matched"),
            a.checkpoint or str(base / "checkpoint"),
            region=region,
            min_altitude_m=cfg["flights"]["min_altitude_m"],
            shifts=[0, *[int(s) for s in c["altitude_shifts_ft"]]],
            band_ft=tuple(c["shift_band_ft"]),
            engine_efficiency=c["engine_efficiency"],
            partitions=a.partitions,
            watch=a.mode == "watch",
        )
        batches = follow(query, progress)
        print(
            f"{len(batches)} micro-batches, {sum(b['numInputRows'] for b in batches):,} rows -> {progress}"
        )
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("mode", choices=["prepare", "replay", "watch"])
    p.add_argument("--config", type=Path)
    p.add_argument("--master", default=None)
    p.add_argument("--input", help="inbox folder or URI")
    p.add_argument("--weather", help="daily slabs folder or URI")
    p.add_argument("--output", help="Parquet sink")
    p.add_argument("--checkpoint")
    p.add_argument("--progress", type=Path, help="JSON file mirroring the query progress")
    p.add_argument("--partitions", type=int, default=4)
    p.add_argument("--local-dir")
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    prepare(cfg) if a.mode == "prepare" else run(a, cfg)


if __name__ == "__main__":
    main()
