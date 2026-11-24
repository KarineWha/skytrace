"""Build the `flights` table (Person 1) from ADSB.lol daily files.

Reads `<input>/<pattern>` for every study day, cleans, thins, clips, segments
and keys the positions, writes `<output>/flights/date=YYYY-MM-DD/`, and writes
a JSON report with the row count after every step, the measured sampling
interval and the per-subregion counts used for the region decision.

Process all study days in one run: segmentation looks across midnight, so a
flight that crosses 00:00 UTC keeps one flight_id.

Local:
    python -m skytrace.flights.adsblol --config configs/project.yaml
    python jobs/build_flights.py --input data/raw/adsblol --output data/processed

Cluster (paths are Hadoop URIs; days come from the config or --days):
    spark-submit jobs/build_flights.py --master yarn \
        --input hdfs:///user/$USER/skytrace/raw/adsblol \
        --output hdfs:///user/$USER/skytrace/processed --report flights_report.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date
from pathlib import Path

import yaml
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from skytrace.flights.transform import (
    apply_steps,
    boxes_from_config,
    cleaning_steps,
    flights_from_positions,
    funnel_counts,
    prepare_positions,
    sampling_interval_stats,
    standardize_adsblol,
    subregion_summary,
)

REPO = Path(__file__).resolve().parents[1]


def session(master: str | None, shuffle_partitions: int, local_dir: str | None) -> SparkSession:
    builder = (
        SparkSession.builder.appName("skytrace-build-flights")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    )
    if master:
        builder = builder.master(master)
        if master.startswith("local"):
            os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
            builder = builder.config("spark.driver.memory", "2g")
    if local_dir:
        builder = builder.config("spark.local.dir", local_dir)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path, default=REPO / "configs" / "project.yaml")
    p.add_argument("--input", required=True, help="directory (or URI) holding the daily files")
    p.add_argument("--pattern", default="{day}.parquet", help="file name inside --input")
    p.add_argument("--days", nargs="*", type=date.fromisoformat, help="default: sampled_days")
    p.add_argument("--output", required=True, help="writes <output>/flights")
    p.add_argument("--report", type=Path, help="JSON report path (default <output>/...)")
    p.add_argument("--master", default=None, help="e.g. local[2]; omit under spark-submit")
    p.add_argument("--shuffle-partitions", type=int, default=12)
    p.add_argument("--local-dir", help="Spark scratch directory (spill files)")
    a = p.parse_args(argv)

    cfg = yaml.safe_load(a.config.read_text())
    fl = cfg["flights"]
    days = a.days or [date.fromisoformat(str(d)) for d in cfg["time"]["sampled_days"]]
    if not days:
        p.error("no days: set time.sampled_days in the config or pass --days")
    region, subregions, ingest = boxes_from_config(cfg)
    levels = [int(lv) for lv in cfg["grid"]["pressure_levels_hpa"]]
    output = a.output.rstrip("/")
    report_path = a.report or (
        Path(output) / "flights_report.json" if "://" not in output else Path("flights_report.json")
    )

    spark = session(a.master, a.shuffle_partitions, a.local_dir)
    started = time.perf_counter()
    try:
        inputs = {str(d): f"{a.input.rstrip('/')}/{a.pattern.format(day=d)}" for d in sorted(days)}
        std = None
        for day, path in inputs.items():
            part = standardize_adsblol(spark.read.parquet(path), day)
            std = part if std is None else std.unionByName(part)

        steps = cleaning_steps(ingest, fl["min_altitude_m"])
        report: dict = {
            "days": list(inputs),
            "inputs": inputs,
            "parameters": {
                "region": vars(region),
                "ingest_box": vars(ingest),
                "min_altitude_m": fl["min_altitude_m"],
                "thin_seconds": fl["thin_seconds"],
                "max_gap_seconds": fl["max_gap_seconds"],
                "max_ground_speed_ms": fl["max_ground_speed_ms"],
                "max_vertical_rate_ms": fl["max_vertical_rate_ms"],
                "pressure_levels_hpa": levels,
            },
            "row_counts": funnel_counts(std, steps),
        }
        print("row counts:", report["row_counts"], flush=True)

        positions = prepare_positions(
            std,
            ingest_box=ingest,
            min_altitude_m=fl["min_altitude_m"],
            thin_seconds=fl["thin_seconds"],
        ).persist(StorageLevel.MEMORY_AND_DISK)
        report["row_counts"]["after_thinning"] = positions.count()
        # Interval between consecutive cleaned positions, before thinning.
        report["sampling_interval_before_thinning"] = sampling_interval_stats(
            apply_steps(std, steps)
        )
        if subregions:
            report["subregions"] = subregion_summary(positions, subregions)

        flights = flights_from_positions(
            positions,
            region=region,
            max_gap_s=fl["max_gap_seconds"],
            max_ground_speed_ms=fl["max_ground_speed_ms"],
            max_vertical_rate_ms=fl["max_vertical_rate_ms"],
            levels=levels,
        )
        flights.write.mode("overwrite").partitionBy("date").parquet(f"{output}/flights")
        positions.unpersist()

        written = spark.read.parquet(f"{output}/flights")
        per_day = (
            written.groupBy("date")
            .agg(
                F.count(F.lit(1)).alias("positions"),
                F.countDistinct("icao24").alias("aircraft"),
                F.countDistinct("flight_id").alias("flight_segments"),
            )
            .orderBy("date")
            .collect()
        )
        totals = written.agg(
            F.count(F.lit(1)).alias("positions"),
            F.countDistinct("icao24").alias("aircraft"),
            F.countDistinct("flight_id").alias("flight_segments"),
        ).first()
        report["row_counts"]["in_region"] = int(totals["positions"])
        report["per_day"] = [{**r.asDict(), "date": str(r["date"])} for r in per_day]
        report["totals"] = totals.asDict()
        report["elapsed_seconds"] = round(time.perf_counter() - started, 2)
    finally:
        spark.stop()

    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps(report["totals"]), "->", report_path)


if __name__ == "__main__":
    main()
