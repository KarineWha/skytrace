"""Run the whole SkyTrace study end to end, then open the dashboard with:

    streamlit run dashboard/app.py

Steps (each is also a command of its own):
   1. download ADSB.lol days, the BTS month and the aircraft database   (--download)
   2. download ERA5 from ARCO-ERA5 (several GB)                         (--download-weather)
   3. flights table                     jobs/build_flights.py
   4. aircraft types                    python -m skytrace.flights.aircraft
   5. airline, flight number, airports  jobs/build_routes.py
   6. region pilot                      jobs/region_pilot.py
   7. daily weather slabs               python -m skytrace.weather.slabs
   8. weather screening -> waypoints    jobs/match_weather.py
   9. summary tables                    jobs/build_summaries.py
  10. streaming replay + restart test   jobs/stream_match.py, jobs/check_stream_restart.py
  11. CoCiP altitude scenarios          jobs/run_models.py
  12. Spark benchmark                   jobs/benchmark.py                (--benchmark)
  13. report, checks, input manifest

    python jobs/run_pipeline.py --download --master "local[4]"
    python jobs/run_pipeline.py --from match_weather       # resume from a step
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path

from skytrace.config import DEFAULT_CONFIG, REPO, data_paths, load_config, study_days

STEPS = [
    "download",
    "download_weather",
    "flights",
    "aircraft",
    "routes",
    "pilot",
    "slabs",
    "match_weather",
    "summaries",
    "stream",
    "models",
    "benchmark",
    "report",
]


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--master", default="local[4]")
    p.add_argument("--download", action="store_true", help="fetch flight, BTS and registry inputs")
    p.add_argument("--download-weather", action="store_true", help="fetch ERA5 (large)")
    p.add_argument("--benchmark", action="store_true", help="rerun the Spark scaling benchmark")
    p.add_argument("--skip-stream", action="store_true")
    p.add_argument("--skip-models", action="store_true")
    p.add_argument("--from", dest="start", choices=STEPS, default=STEPS[0])
    a = p.parse_args(argv)

    cfg = load_config(a.config)
    paths = data_paths(cfg)
    processed = paths.processed
    days = study_days(cfg)
    config = ["--config", str(a.config or DEFAULT_CONFIG)]
    master = ["--master", a.master]
    py = sys.executable

    def job(name: str, *args: str, with_config: bool = True) -> list[str]:
        return [py, str(REPO / "jobs" / name), *(config if with_config else []), *args]

    def module(name: str, *args: str) -> list[str]:
        return [py, "-m", name, *config, *args]

    registry = paths.raw / "opensky" / f"aircraftDatabase-{days[0]:%Y-%m}.csv"
    plan = {
        "download": [module("skytrace.flights.adsblol"), module("skytrace.flights.routes")]
        if a.download
        else [],
        "download_weather": [module("skytrace.weather.era5")] if a.download_weather else [],
        "flights": [
            job(
                "build_flights.py",
                *master,
                "--input",
                str(paths.raw / "adsblol"),
                "--output",
                str(processed),
            )
        ],
        "aircraft": [
            [
                py,
                "-m",
                "skytrace.flights.aircraft",
                "--flights",
                str(processed / "flights"),
                "--registry",
                str(registry),
                "--out",
                str(processed / "aircraft_types.csv"),
            ]
        ],
        "routes": [
            job(
                "build_routes.py",
                *master,
                "--flights",
                str(processed / "flights"),
                "--output",
                str(processed),
                "--raw",
                str(paths.raw),
                with_config=False,
            )
        ],
        "pilot": [job("region_pilot.py", *master)],
        "slabs": [module("skytrace.weather.slabs")],
        "match_weather": [job("match_weather.py", *master)],
        "summaries": [job("build_summaries.py", *master)],
        "stream": []
        if a.skip_stream
        else [
            job("stream_match.py", "prepare"),
            job("stream_match.py", "replay", *master),
            job("check_stream_restart.py", "--master", "local[2]"),
        ],
        "models": [] if a.skip_models else [job("run_models.py")],
        "benchmark": [job("benchmark.py")] if a.benchmark else [],
        "report": [
            module("skytrace.validation.report"),
            module("skytrace.validation.checks"),
            module("skytrace.validation.manifest"),
        ],
    }
    for step in STEPS[STEPS.index(a.start) :]:
        for cmd in plan[step]:
            started = time.perf_counter()
            print(f"\n== {step}: {' '.join(cmd[1:])}", flush=True)
            subprocess.run(cmd, check=True, cwd=REPO)
            print(f"== {step} done in {time.perf_counter() - started:.0f} s", flush=True)
    print(f"\nResults in {processed}. Dashboard: streamlit run dashboard/app.py")


if __name__ == "__main__":
    main()
