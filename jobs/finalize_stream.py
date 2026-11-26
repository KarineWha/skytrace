"""Rebuild flights and summaries from a committed streaming sink.

Deduplicates the streamed positions per aircraft and 30 s bin, segments them into
flights (all days at once), adds grid keys, writes `<output>/waypoints` and then every
summary table, exactly like the batch path.

    python jobs/finalize_stream.py --input data/interim/stream/replay/matched \
        --output data/interim/stream/replay/final
"""

from __future__ import annotations

import argparse
from pathlib import Path

from skytrace.common.spark import spark_session
from skytrace.config import data_paths, load_config
from skytrace.streaming.query import waypoints_from_stream
from skytrace.validation.summaries import write_all


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--input", help="stream sink (default <interim>/stream/replay/matched)")
    p.add_argument("--output", help="default <interim>/stream/replay/final")
    p.add_argument("--master", default=None)
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    paths = data_paths(cfg)
    fl = cfg["flights"]
    source = a.input or str(paths.stream / "replay" / "matched")
    out = (a.output or str(paths.stream / "replay" / "final")).rstrip("/")
    spark = spark_session("skytrace-finalize-stream", a.master)
    try:
        waypoints = waypoints_from_stream(
            spark.read.parquet(source),
            thin_seconds=fl["thin_seconds"],
            max_gap_s=fl["max_gap_seconds"],
            max_ground_speed_ms=fl["max_ground_speed_ms"],
            max_vertical_rate_ms=fl["max_vertical_rate_ms"],
            levels=[int(x) for x in cfg["grid"]["pressure_levels_hpa"]],
        )
        waypoints.write.mode("overwrite").partitionBy("date").parquet(f"{out}/waypoints")
        result = write_all(spark.read.parquet(f"{out}/waypoints"), out)
    finally:
        spark.stop()
    if "://" not in out:
        result["daily"].to_csv(Path(out) / "daily.csv", index=False)
    print(result["daily"].to_string(index=False))


if __name__ == "__main__":
    main()
