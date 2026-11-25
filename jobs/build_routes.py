"""Attach airline, flight number and airports to every flight segment (Person 1).

Reads the `flights` table, links each aircraft to its tail number through the
OpenSky aircraft database, and matches each segment to the one BTS on-time
flight of that aircraft that was airborne for the whole segment. Writes
`<output>/flight_routes` (one row per flight_id), `<output>/airport_pairs.csv`
and a JSON report with the match counts.

Local, after build_flights.py (downloads ~120 MB for January 2024):
    python -m skytrace.flights.routes --config configs/project.yaml
    python jobs/build_routes.py --flights data/processed/flights --output data/processed

Cluster:
    spark-submit jobs/build_routes.py --master yarn \
        --flights hdfs:///user/$USER/skytrace/processed/flights \
        --output hdfs:///user/$USER/skytrace/processed \
        --bts On_Time_..._2024_1.zip --registry aircraftDatabase-2024-01.csv
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from skytrace.flights.routes import (
    airport_pairs,
    bts_frame,
    default_inputs,
    link_routes,
    match_summary,
    prepare_bts,
    read_bts,
    registrations,
    segment_times,
)
from skytrace.flights.session import spark_session


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--flights", required=True, help="flights table directory (or URI)")
    p.add_argument("--output", required=True, help="writes <output>/flight_routes")
    p.add_argument("--bts", nargs="*", type=Path, help="monthly BTS zips; default: data/raw/bts")
    p.add_argument("--registry", help="OpenSky aircraft database CSV (path or URL)")
    p.add_argument(
        "--raw", type=Path, default=Path("data/raw"), help="where the downloader saved inputs"
    )
    p.add_argument(
        "--report", type=Path, help="JSON report path (default <output>/routes_report.json)"
    )
    p.add_argument("--master", default=None, help="e.g. local[2]; omit under spark-submit")
    p.add_argument("--shuffle-partitions", type=int, default=12)
    p.add_argument("--local-dir", help="Spark scratch directory (spill files)")
    a = p.parse_args(argv)

    output = a.output.rstrip("/")
    local_out = Path(output) if "://" not in output else Path(".")
    report_path = a.report or local_out / "routes_report.json"

    spark = spark_session("skytrace-build-routes", a.master, a.shuffle_partitions, a.local_dir)
    started = time.perf_counter()
    try:
        flights = spark.read.parquet(a.flights)
        segments = segment_times(flights).cache()
        days = [r[0] for r in flights.select("date").distinct().collect()]
        icao24s = {r[0] for r in segments.select("icao24").distinct().collect()}
        start, end = min(days), max(days) + timedelta(days=1)

        archives, registry = default_inputs(days, a.raw)
        archives = a.bts or archives
        registry = a.registry or str(registry)
        regs = registrations(icao24s, registry)
        raw = pd.concat([read_bts(path) for path in archives], ignore_index=True)
        bts = prepare_bts(raw, regs, start, end)
        print(
            f"{len(regs):,} of {len(icao24s):,} aircraft have a unique tail number; "
            f"{len(bts):,} BTS flights in the window",
            flush=True,
        )

        routes = link_routes(segments, bts_frame(spark, bts))
        routes.write.mode("overwrite").parquet(f"{output}/flight_routes")
        written = spark.read.parquet(f"{output}/flight_routes")
        summary = match_summary(written)
        pairs = airport_pairs(written).toPandas()
        segments.unpersist()
        report = {
            "flights": a.flights,
            "window_utc": [str(start), str(end)],
            "bts_archives": [str(x) for x in archives],
            "registry": registry,
            "aircraft": len(icao24s),
            "aircraft_with_tail_number": len(regs),
            "bts_flights_in_window": len(bts),
            "bts_rows_read": len(raw),
            **summary,
            "match_rate": round(summary["matched"] / summary["segments"], 4)
            if summary["segments"]
            else None,
            "airlines": written.where(F.col("candidates") == 1)
            .groupBy("airline")
            .count()
            .orderBy(F.desc("count"))
            .toPandas()
            .set_index("airline")["count"]
            .to_dict(),
            "top_airport_pairs": pairs.head(20).to_dict("records"),
            "elapsed_seconds": round(time.perf_counter() - started, 2),
        }
    finally:
        spark.stop()

    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    pairs.to_csv(local_out / "airport_pairs.csv", index=False)
    print(
        json.dumps({k: report[k] for k in ("segments", "matched", "ambiguous", "not_in_bts")}),
        "->",
        report_path,
    )


if __name__ == "__main__":
    main()
