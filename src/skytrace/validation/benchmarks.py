"""Spark scaling benchmark: time the weather screening under different configurations.

Each trial reads the first N study days of the `flights` table, redistributes the
rows, interpolates the weather and screens at the recorded altitude, then aggregates
positions, positions with weather and PCR positions. The final aggregate forces the
screening to run. Spark start-up, slab preparation and modelling are not timed.

`jobs/benchmark.py` runs one Spark application per master (so configurations do not
compete) and combines the trials into `spark_benchmarks.csv`.
"""

from __future__ import annotations

import time

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from skytrace.modeling.matching import flights_for_screening, screen_positions
from skytrace.modeling.screening import FLIGHTS_COLUMNS


def measure(
    spark: SparkSession,
    flights_paths: list[str],
    weather: str,
    *,
    partitions: int,
    reuse: bool,
    layout: str,
    engine_efficiency: float = 0.35,
) -> dict:
    started = time.perf_counter()
    df = flights_for_screening(spark.read.parquet(*flights_paths))
    screened = screen_positions(
        df,
        weather,
        shifts=(0,),
        engine_efficiency=engine_efficiency,
        columns=FLIGHTS_COLUMNS,
        partitions=partitions,
        layout=layout,
        reuse=reuse,
    )
    row = screened.agg(F.count(F.lit(1)), F.count("pcr_0"), F.sum("pcr_0")).first()
    seconds = time.perf_counter() - started
    sc = spark.sparkContext
    return {
        "master": sc.master,
        "slots": sc.defaultParallelism,
        "executors": max(int(sc._jsc.sc().getExecutorMemoryStatus().size()) - 1, 0),
        "days": len(flights_paths),
        "partitions": partitions,
        "layout": layout,
        "weather_reuse": reuse,
        "positions": int(row[0]),
        "valid": int(row[1]),
        "favorable": int(row[2] or 0),
        "seconds": seconds,
        "positions_per_second": row[0] / seconds,
    }


def run_trials(
    spark: SparkSession,
    day_paths: list[str],
    weather: str,
    *,
    repeats: int = 2,
    strategies: bool = False,
    engine_efficiency: float = 0.35,
) -> pd.DataFrame:
    """One warm-up, then `repeats` passes over the cases, alternating their order."""
    sizes = sorted({1, min(3, len(day_paths)), len(day_paths)})
    cases = [(n, 4, True, "round_robin") for n in sizes]
    if strategies:
        cases += [
            (1, 4, False, "round_robin"),
            (1, 4, True, "aircraft"),
            (1, 2, True, "round_robin"),
        ]

    def trial(days, parts, reuse, layout):
        return measure(
            spark,
            day_paths[:days],
            weather,
            partitions=parts,
            reuse=reuse,
            layout=layout,
            engine_efficiency=engine_efficiency,
        )

    trial(1, 4, True, "round_robin")  # warm-up
    rows = []
    for repeat in range(1, repeats + 1):
        for case in cases if repeat % 2 else list(reversed(cases)):
            rows.append({**trial(*case), "repeat": repeat})
    return pd.DataFrame(rows)


def combine(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """All trials; every configuration must have produced the same counts per size."""
    trials = pd.concat(frames, ignore_index=True)
    trials["executors"] = trials.executors.fillna(0).astype(int)
    if (trials.groupby("days")[["positions", "valid", "favorable"]].nunique() != 1).any().any():
        raise ValueError("benchmark configurations produced different answers")
    return trials
