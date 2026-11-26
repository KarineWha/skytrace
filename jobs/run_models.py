"""CoCiP warming and Poll-Schumann fuel for selected cruise sections and altitude shifts.

Reads `flight_screening`, `waypoints`, `aircraft_types.csv` and (if present)
`flight_routes` under <processed>, and the ERA5 met and radiation files. Writes
`altitude_scenarios.csv` and `modeled_baseline_ranking.csv`.

    python jobs/run_models.py                      # sample size from configs/project.yaml
    python jobs/run_models.py --limit 0 --alternatives 10   # every eligible section
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

from skytrace.config import data_paths, load_config, study_days
from skytrace.modeling.cocip import (
    baseline_ranking,
    eligible_window,
    run_scenarios,
    select_sections,
)
from skytrace.weather.era5 import Era5Request, expected_files, load_cube


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--processed", type=Path)
    p.add_argument("--era5", type=Path)
    p.add_argument("--limit", type=int, help="sections to model; 0 = all eligible")
    p.add_argument("--alternatives", type=int, help="sections that get altitude shifts")
    a = p.parse_args(argv)

    cfg = load_config(a.config)
    paths = data_paths(cfg)
    m, c = cfg["modeling"], cfg["contrails"]
    processed = a.processed or paths.processed
    limit = m["segments"] if a.limit is None else a.limit
    alternatives = m["alternatives"] if a.alternatives is None else a.alternatives
    band = tuple(c["shift_band_ft"])

    request = Era5Request.from_config(cfg, study_days(cfg))
    era5 = a.era5 or paths.era5
    met = load_cube(era5, expected_files(request, "met"))
    rad = load_cube(era5, expected_files(request, "rad"))
    window = eligible_window(rad.time.values, m["max_age_hours"])

    screening = pd.read_parquet(processed / "flight_screening")
    ids = screening.loc[screening.pcr_seconds >= c["min_favorable_seconds"], "flight_id"].tolist()
    waypoints = (
        ds.dataset(processed / "waypoints", format="parquet", partitioning="hive")
        .to_table(
            columns=["flight_id", "ts", "lon", "lat", "altitude_ft", "pcr_0"],
            filter=ds.field("flight_id").isin(ids),
        )
        .to_pandas()
    )
    sections = select_sections(
        screening,
        waypoints,
        window=window,
        limit=limit,
        band_ft=band,
        min_exposure_s=c["min_favorable_seconds"],
    )
    print(
        f"modelling {len(sections)} sections, alternatives for the top {alternatives}", flush=True
    )
    types_path = processed / "aircraft_types.csv"
    types = (
        pd.read_csv(types_path, dtype=str).set_index("icao24").typecode.to_dict()
        if types_path.exists()
        else {}
    )
    output = run_scenarios(
        sections,
        met,
        rad,
        types,
        alternatives=alternatives,
        shifts=[int(s) for s in c["altitude_shifts_ft"]],
        band_ft=band,
        max_age_hours=m["max_age_hours"],
    )
    if (processed / "flight_routes").exists():
        routes = pd.read_parquet(
            processed / "flight_routes", columns=["flight_id", "origin", "destination"]
        )
        output = output.merge(routes, on="flight_id", how="left", validate="many_to_one")
    output.to_csv(processed / "altitude_scenarios.csv", index=False)
    baseline_ranking(output).to_csv(processed / "modeled_baseline_ranking.csv", index=False)
    print(output[["flight_id", "shift_ft", "energy_forcing_J", "fuel_kg"]].to_string(index=False))


if __name__ == "__main__":
    main()
