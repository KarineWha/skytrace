"""CoCiP warming and Poll-Schumann fuel for every candidate flight, on Spark.

The distributed counterpart of jobs/run_models.py. Candidates are flights with at
least `contrails.min_favorable_seconds` in PCR air that fit inside the ERA5 window.
Each one's most exposed steady cruise section is modelled at its recorded altitude.
The top `--top-fraction` by energy forcing are then rerun at the configured altitude
shifts.

Reads <processed>/flight_screening, <processed>/waypoints, <processed>/aircraft_types.csv
and the ERA5 met- and rad- files. Writes under <processed>:
  cocip_waypoint/   one row per 1-minute waypoint, partitioned by shift_ft
  cocip_flight/     one row per flight and shift, with avoided EF and extra fuel/CO2
  cocip_flight.csv  the same, for the dashboard and report
  cocip_run.json    run settings and timings

    python jobs/run_cocip.py --master "local[4]"
    python jobs/run_cocip.py --master "local[4]" --met-buffer-deg 60 --batch-size 0   # batched
    spark-submit --archives era5.zip#era5 jobs/run_cocip.py --era5 sparkfiles://era5 ...
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

from skytrace.common.spark import spark_session
from skytrace.config import data_paths, load_config
from skytrace.modeling.cocip_spark import (
    INPUT_COLUMNS,
    cocip_flights,
    cocip_waypoints,
    era5_window,
)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--processed", help="input and output folder (default <processed>)")
    p.add_argument("--era5", help="ERA5 folder or sparkfiles://<name> (default <raw>/era5)")
    p.add_argument("--master", default=None)
    p.add_argument("--buckets", type=int, default=16, help="groups per day")
    p.add_argument("--batch-size", type=int, default=1, help="flights per CoCiP call; 0 = group")
    p.add_argument(
        "--met-buffer-deg",
        type=float,
        help="CoCiP weather crop around the flights (default: pycontrails' 10°); "
        "needed for --batch-size other than 1",
    )
    p.add_argument("--limit-flights", type=int, default=0, help="most exposed N only; 0 = all")
    p.add_argument("--top-fraction", type=float, default=0.1, help="share rerun with shifts")
    p.add_argument("--skip-scenarios", action="store_true")
    p.add_argument("--local-dir")
    a = p.parse_args(argv)

    cfg = load_config(a.config)
    paths = data_paths(cfg)
    c, m = cfg["contrails"], cfg["modeling"]
    processed = a.processed or str(paths.processed)
    era5 = a.era5 or str(paths.era5)
    band = tuple(float(x) for x in c["shift_band_ft"])
    shifts = [int(s) for s in c["altitude_shifts_ft"]]
    max_age = float(m["max_age_hours"])
    min_exposure = float(c["min_favorable_seconds"])

    spark = spark_session(
        "skytrace-cocip",
        a.master,
        local_dir=a.local_dir,
        # One CoCiP group is a long task; keep Arrow batches whole per group.
        conf={"spark.sql.execution.arrow.maxRecordsPerBatch": "0"},
    )
    started = time.perf_counter()

    # Same window as cocip.eligible_window: room for each contrail's full lifetime.
    lo, hi = era5_window(era5)
    hi = hi - pd.Timedelta(hours=max_age)
    candidates = (
        spark.read.parquet(f"{processed}/flight_screening")
        .where(F.col("pcr_seconds") >= min_exposure)
        # Strings, not datetimes: PySpark reads naive datetimes in the driver's local zone.
        .where(F.col("first_utc") >= F.to_timestamp(F.lit(f"{lo:%Y-%m-%d %H:%M:%S}")))
        .where(F.col("last_utc") <= F.to_timestamp(F.lit(f"{hi:%Y-%m-%d %H:%M:%S}")))
        .select("flight_id", "pcr_seconds", F.date_format("first_utc", "yyyy-MM-dd").alias("day"))
    )
    if a.limit_flights:
        candidates = candidates.orderBy(F.desc("pcr_seconds"), "flight_id").limit(a.limit_flights)
    candidates = candidates.drop("pcr_seconds").cache()
    n_candidates = candidates.count()

    types_path = Path(processed) / "aircraft_types.csv"
    if types_path.exists():
        types = spark.read.option("header", True).csv(str(types_path)).select("icao24", "typecode")
    else:
        types = spark.createDataFrame([], "icao24 string, typecode string")
    positions = (
        spark.read.parquet(f"{processed}/waypoints")
        .select(*INPUT_COLUMNS)
        .join(candidates, "flight_id")
        .withColumn("icao24", F.split("flight_id", "_").getItem(0))
        .join(F.broadcast(types), "icao24", "left")
        .drop("icao24")
    )

    def model(frame, run_shifts):
        return cocip_waypoints(
            frame,
            era5,
            buckets=a.buckets,
            shifts=run_shifts,
            band_ft=band,
            min_exposure_s=min_exposure,
            max_age_hours=max_age,
            batch_size=a.batch_size,
            met_buffer_deg=a.met_buffer_deg,
        )

    out_wp = f"{processed}/cocip_waypoint"
    t0 = time.perf_counter()
    model(positions, [0]).write.mode("overwrite").partitionBy("shift_ft").parquet(out_wp)
    baseline_s = time.perf_counter() - t0

    baseline = cocip_flights(spark.read.parquet(out_wp).where("shift_ft = 0")).cache()
    n_modelled = baseline.where(F.col("error").isNull()).count()
    n_errors = baseline.where(F.col("error").isNotNull()).count()

    scenario_s, n_top = 0.0, 0
    if not a.skip_scenarios and a.top_fraction > 0:
        ranked = baseline.where(F.col("error").isNull() & (F.col("energy_forcing_J") > 0))
        n_top = round(n_modelled * a.top_fraction)
        top = (
            ranked.orderBy(F.desc("energy_forcing_J"), "flight_id").limit(n_top).select("flight_id")
        )
        t0 = time.perf_counter()
        model(positions.join(top, "flight_id"), shifts).write.mode("overwrite").partitionBy(
            "shift_ft"
        ).parquet(out_wp)  # dynamic partition overwrite keeps shift_ft=0
        scenario_s = time.perf_counter() - t0

    flights = cocip_flights(spark.read.parquet(out_wp))
    base = flights.where("shift_ft = 0").select(
        "flight_id",
        F.col("energy_forcing_J").alias("base_ef"),
        F.col("fuel_kg").alias("base_fuel"),
    )
    flights = (
        flights.join(base, "flight_id", "left")
        .withColumn("avoided_ef_J", F.col("base_ef") - F.col("energy_forcing_J"))
        .withColumn("extra_fuel_kg", F.col("fuel_kg") - F.col("base_fuel"))
        .withColumn("extra_co2_kg", F.col("extra_fuel_kg") * 3.16)
        .drop("base_ef", "base_fuel")
    )
    rank = Window.partitionBy("shift_ft").orderBy(F.desc("energy_forcing_J"))
    flights = flights.withColumn("ef_rank", F.row_number().over(rank))
    flights.write.mode("overwrite").parquet(f"{processed}/cocip_flight")
    table = spark.read.parquet(f"{processed}/cocip_flight").toPandas()
    table.sort_values(["shift_ft", "ef_rank"]).to_csv(f"{processed}/cocip_flight.csv", index=False)

    ok = table[(table.shift_ft == 0) & table.error.isna()]
    run = {
        "candidates": n_candidates,
        "modelled": n_modelled,
        "errors": n_errors,
        "scenario_flights": n_top,
        "buckets": a.buckets,
        "batch_size": a.batch_size,
        "met_buffer_deg": a.met_buffer_deg,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "baseline_wall_s": round(baseline_s, 1),
        "scenario_wall_s": round(scenario_s, 1),
        "total_wall_s": round(time.perf_counter() - started, 1),
        "cocip_seconds_per_flight_mean": float(ok.cocip_seconds.mean()) if len(ok) else None,
        "wall_seconds_per_flight": baseline_s / n_modelled if n_modelled else None,
    }
    Path(processed, "cocip_run.json").write_text(json.dumps(run, indent=2))
    print(json.dumps(run, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
