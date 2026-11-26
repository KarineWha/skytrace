"""Spark scaling benchmark of the weather screening -> `<processed>/spark_benchmarks.csv`.

Runs one Spark application per configuration, one after another so they do not
compete for the machine: one local task slot, two local slots (plus partitioning
and weather-reuse variants), and two single-core executors in a local cluster.

    python jobs/benchmark.py                  # all configurations, 2 repeats
    python jobs/benchmark.py --repeats 5

One configuration on a cluster (writes its own CSV):
    spark-submit --master yarn ... jobs/benchmark.py trials --csv trials-yarn.csv \
        --flights hdfs:///.../flights --weather sparkfiles://slabs
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

import pandas as pd

from skytrace.config import data_paths, load_config

MASTERS = ["local[1]", "local[2]", "local-cluster[2,1,768]"]


def trials(a, cfg) -> None:
    from skytrace.common.spark import spark_session
    from skytrace.validation.benchmarks import run_trials

    paths = data_paths(cfg)
    flights = (a.flights or str(paths.processed / "flights")).rstrip("/")
    if "://" in flights:
        days = [f"{flights}/date={d}" for d in cfg["time"]["sampled_days"]]
    else:
        days = [str(p) for p in sorted(Path(flights).glob("date=*"))]
    conf = {
        "spark.executor.memory": "512m",
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
    }
    spark = spark_session("skytrace-benchmark", a.master, driver_memory="1g", conf=conf)
    try:
        table = run_trials(
            spark,
            days,
            a.weather or str(paths.weather_slabs),
            repeats=a.repeats,
            strategies=a.strategies,
            engine_efficiency=cfg["contrails"]["engine_efficiency"],
        )
    finally:
        spark.stop()
    table.to_csv(a.csv, index=False)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("mode", nargs="?", default="all", choices=["all", "trials"])
    p.add_argument("--config", type=Path)
    p.add_argument("--master", help="trials: Spark master")
    p.add_argument("--flights", help="flights table (default <processed>/flights)")
    p.add_argument("--weather", help="daily slabs (default <interim>/weather_slabs)")
    p.add_argument("--csv", type=Path, help="trials: where to write")
    p.add_argument(
        "--strategies", action="store_true", help="trials: also partitioning/reuse variants"
    )
    p.add_argument("--repeats", type=int, default=2)
    p.add_argument("--masters", nargs="*", default=MASTERS)
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    if a.mode == "trials":
        if not a.csv:
            p.error("trials needs --csv")
        trials(a, cfg)
        return

    from skytrace.validation.benchmarks import combine

    paths = data_paths(cfg)
    work = paths.interim / "benchmark"
    work.mkdir(parents=True, exist_ok=True)
    csvs = []
    for i, master in enumerate(a.masters):
        csv = work / f"trials-{i}.csv"
        cmd = [
            sys.executable,
            __file__,
            "trials",
            "--master",
            master,
            "--csv",
            str(csv),
            "--repeats",
            str(a.repeats),
        ]
        if a.config:
            cmd += ["--config", str(a.config)]
        if master == "local[2]":
            cmd.append("--strategies")
        print("benchmark:", master, flush=True)
        subprocess.run(cmd, check=True)
        csvs.append(csv)
    out = paths.processed / "spark_benchmarks.csv"
    combine([pd.read_csv(c) for c in csvs]).to_csv(out, index=False)
    print(out)


if __name__ == "__main__":
    main()
