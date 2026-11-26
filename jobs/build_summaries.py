"""Summary tables from the screened `waypoints` (for the dashboard, report and models).

Writes under <processed>: `daily_metrics/` and `daily.csv`, `conditions/`,
`flight_screening/`, `corridors/`, and `route_exposure.csv` when `flight_routes`
exists.

    python jobs/build_summaries.py --master "local[4]"
"""

from __future__ import annotations

import argparse
from pathlib import Path

from skytrace.common.spark import spark_session
from skytrace.config import data_paths, load_config
from skytrace.validation.summaries import write_all


def save_csvs(result: dict, local: Path | None) -> None:
    if local is None:
        return
    result["daily"].to_csv(local / "daily.csv", index=False)
    if "route_exposure" in result:
        result["route_exposure"].to_csv(local / "route_exposure.csv", index=False)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument(
        "--processed", help="reads waypoints/ and flight_routes/ here, writes beside them"
    )
    p.add_argument("--master", default=None)
    p.add_argument("--local-dir")
    a = p.parse_args(argv)

    cfg = load_config(a.config)
    out = (a.processed or str(data_paths(cfg).processed)).rstrip("/")
    spark = spark_session("skytrace-summaries", a.master, local_dir=a.local_dir)
    try:
        result = write_all(spark.read.parquet(f"{out}/waypoints"), out)
    finally:
        spark.stop()
    save_csvs(result, Path(out) if "://" not in out else None)
    print(result["daily"].to_string(index=False))


if __name__ == "__main__":
    main()
