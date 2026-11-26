"""Restart test for the streaming job -> `<processed>/restart_test.json`.

Delivers 2,000 real positions, stops the query, restarts it with the same sink and
checkpoint, delivers 2,000 more, and checks that the sink holds exactly 4,000 unique
positions: nothing lost, nothing repeated.

    python jobs/check_stream_restart.py --master "local[2]"
"""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from skytrace.config import data_paths, load_config

BATCH = 2000


def main(argv: list[str] | None = None) -> None:
    from skytrace.common.spark import spark_session
    from skytrace.flights.transform import boxes_from_config
    from skytrace.streaming.feeds import publish
    from skytrace.streaming.query import start, wait_for_rows

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--master", default="local[2]")
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    paths = data_paths(cfg)
    days = sorted((paths.stream / "days").glob("*.parquet"))
    if not days:
        p.error("no delivery files; run python jobs/stream_match.py prepare first")
    source = pq.ParquetFile(days[min(1, len(days) - 1)])
    first, second = (
        b for _, b in zip(range(2), source.iter_batches(batch_size=BATCH), strict=False)
    )
    region, _, _ = boxes_from_config(cfg)
    c = cfg["contrails"]
    kwargs = {
        "region": region,
        "min_altitude_m": cfg["flights"]["min_altitude_m"],
        "shifts": [0, *[int(s) for s in c["altitude_shifts_ft"]]],
        "band_ft": tuple(c["shift_band_ft"]),
        "engine_efficiency": c["engine_efficiency"],
        "partitions": 2,
        "watch": True,
        "trigger_seconds": 2,
    }
    paths.stream.mkdir(parents=True, exist_ok=True)
    spark = spark_session("skytrace-stream-restart", a.master)
    try:
        with tempfile.TemporaryDirectory(dir=paths.stream) as tmp:
            home = Path(tmp)
            inbox, output, checkpoint = home / "inbox", str(home / "out"), str(home / "chk")
            inbox.mkdir()
            weather = str(paths.weather_slabs)
            for batch, name in [(first, "first.parquet"), (second, "second.parquet")]:
                query = start(spark, str(inbox), weather, output, checkpoint, **kwargs)
                try:
                    publish(pa.Table.from_batches([batch]), inbox, name)
                    wait_for_rows(query, batch.num_rows)
                finally:
                    query.stop()
            df = spark.read.parquet(output)
            rows = df.count()
            unique = df.select("icao", "timestamp").distinct().count()
    finally:
        spark.stop()
    expected = first.num_rows + second.num_rows
    result = {
        "first_delivery": first.num_rows,
        "second_delivery": second.num_rows,
        "output_rows": rows,
        "unique_positions": unique,
        "restarted": True,
        "passed": rows == unique == expected,
    }
    out = paths.processed / "restart_test.json"
    out.write_text(json.dumps(result, indent=2))
    print(result)
    if not result["passed"]:
        raise SystemExit("restart test failed")


if __name__ == "__main__":
    main()
