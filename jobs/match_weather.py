"""Screen every flight position for persistent-contrail air: `flights` -> `waypoints`.

Interpolates ERA5 temperature and humidity to each position (in the Spark workers,
from the daily slabs built by `python -m skytrace.weather.slabs`) and adds a PCR flag
at the recorded altitude and at each configured altitude shift. Writes
`<processed>/waypoints/date=YYYY-MM-DD/`.

Local:
    python jobs/match_weather.py --master "local[4]"

Cluster: ship the slabs with the job and read them through SparkFiles:
    (cd data/interim/weather_slabs && zip -q ../slabs.zip *.npz)
    spark-submit --master yarn --archives data/interim/slabs.zip#slabs \
        --py-files skytrace.zip jobs/match_weather.py --weather sparkfiles://slabs \
        --flights hdfs:///.../flights --output hdfs:///.../processed
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import functions as F

from skytrace.common.spark import spark_session
from skytrace.config import data_paths, load_config
from skytrace.modeling.matching import screen_flights
from skytrace.modeling.screening import flag_column


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--flights", help="flights table (default <processed>/flights)")
    p.add_argument("--weather", help="daily slabs folder or URI (default <interim>/weather_slabs)")
    p.add_argument("--output", help="writes <output>/waypoints (default <processed>)")
    p.add_argument("--partitions", type=int, default=8)
    p.add_argument("--master", default=None)
    p.add_argument("--local-dir")
    a = p.parse_args(argv)

    cfg = load_config(a.config)
    paths = data_paths(cfg)
    c = cfg["contrails"]
    shifts = [0, *[int(s) for s in c["altitude_shifts_ft"]]]
    output = (a.output or str(paths.processed)).rstrip("/")

    spark = spark_session("skytrace-match-weather", a.master, local_dir=a.local_dir)
    started = time.perf_counter()
    try:
        flights = spark.read.parquet(a.flights or str(paths.processed / "flights"))
        waypoints = screen_flights(
            flights,
            a.weather or str(paths.weather_slabs),
            shifts=shifts,
            band_ft=tuple(c["shift_band_ft"]),
            engine_efficiency=float(c["engine_efficiency"]),
            partitions=a.partitions,
        )
        waypoints.write.mode("overwrite").partitionBy("date").parquet(f"{output}/waypoints")
        written = spark.read.parquet(f"{output}/waypoints")
        row = written.agg(
            F.count(F.lit(1)).alias("positions"),
            F.count("pcr_0").alias("with_weather"),
            F.sum("pcr_0").alias("pcr_positions"),
            *[F.sum(flag_column(s)).alias(flag_column(s)) for s in shifts[1:]],
        ).first()
    finally:
        spark.stop()
    summary = {k: int(v or 0) for k, v in row.asDict().items()}
    summary["elapsed_seconds"] = round(time.perf_counter() - started, 2)
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
