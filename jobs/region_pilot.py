"""One-day region pilot: rank the candidate boxes (`<processed>/pilot.csv`, `selection.json`).

Uses the first study day: its raw ADSB.lol file (cleaned and thinned like the flights
stage, over the union of the candidate boxes) and that day's ERA5 files.

    python jobs/region_pilot.py --master "local[4]"
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from skytrace.common.spark import spark_session
from skytrace.config import data_paths, load_config, study_days
from skytrace.flights.transform import (
    FT_TO_M,
    boxes_from_config,
    prepare_positions,
    standardize_adsblol,
)
from skytrace.validation.pilot import compare_regions
from skytrace.weather.era5 import Era5Request, expected_files, load_cube


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--input", help="folder with the daily ADSB.lol files (default <raw>/adsblol)")
    p.add_argument("--pattern", default="{day}.parquet")
    p.add_argument("--era5", type=Path, help="default <raw>/era5")
    p.add_argument("--output", type=Path, help="default <processed>")
    p.add_argument("--master", default=None)
    a = p.parse_args(argv)

    cfg = load_config(a.config)
    paths = data_paths(cfg)
    days = study_days(cfg)
    day = days[0]
    region, subregions, ingest = boxes_from_config(cfg)
    if not subregions:
        p.error("configs: region.subregions lists no candidate boxes")
    fl = cfg["flights"]
    source = f"{(a.input or str(paths.raw / 'adsblol')).rstrip('/')}/{a.pattern.format(day=day)}"

    spark = spark_session("skytrace-region-pilot", a.master)
    try:
        std = standardize_adsblol(spark.read.parquet(source), str(day))
        positions = (
            prepare_positions(
                std,
                ingest_box=ingest,
                min_altitude_m=fl["min_altitude_m"],
                thin_seconds=fl["thin_seconds"],
            )
            .select(
                "icao24",
                "ts",
                "lat",
                "lon",
                "source",
                F.round(F.col("baro_altitude_m") / F.lit(FT_TO_M)).cast("int").alias("altitude_ft"),
            )
            .toPandas()
        )
    finally:
        spark.stop()

    request = Era5Request.from_config(cfg, days)
    era5 = a.era5 or paths.era5
    met = load_cube(era5, expected_files(request, "met", day))
    rad = load_cube(era5, expected_files(request, "rad", day))
    table = compare_regions(
        positions, met, rad, subregions, day, cfg["contrails"]["engine_efficiency"], len(days)
    )
    out = a.output or paths.processed
    out.mkdir(parents=True, exist_ok=True)
    table.to_csv(out / "pilot.csv", index=False)
    best = table.iloc[0].region
    (out / "selection.json").write_text(
        json.dumps({"region": best, "pilot_date": str(day)}, indent=2)
    )
    print(table.to_string(index=False))
    chosen = [
        k
        for k, b in subregions.items()
        if (b.lon_min, b.lon_max) == (region.lon_min, region.lon_max)
    ]
    if best not in chosen:
        print(
            f"note: the pilot ranks {best!r} first, but configs/project.yaml studies {chosen or region}"
        )


if __name__ == "__main__":
    main()
