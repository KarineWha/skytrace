"""Consistency checks across the finished outputs; exits non-zero on the first failure.

python -m skytrace.validation.checks --config configs/project.yaml
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from skytrace.config import data_paths, load_config, study_days


def check_outputs(processed: Path, cfg) -> list[str]:
    """Run every check whose inputs exist; returns what was checked."""
    done = []
    r = cfg["region"]
    days = [str(d) for d in study_days(cfg)]

    pilot_path = processed / "pilot.csv"
    if pilot_path.exists():
        p = pd.read_csv(pilot_path).set_index("region")
        parts = [k for k in p.index if k != "combined"]
        if "combined" in p.index and parts:
            for col in ["positions", "valid_cells", "persistent_cells"]:
                assert p.loc["combined", col] == p.loc[parts, col].sum(), (
                    f"pilot {col} do not add up"
                )
            assert (
                p.loc[parts, "aircraft"].max()
                <= p.loc["combined", "aircraft"]
                <= p.loc[parts, "aircraft"].sum()
            )
        assert np.allclose(p.persistent_pct, 100 * p.persistent_cells / p.valid_cells)
        selection = json.loads((processed / "selection.json").read_text())
        assert p.score.idxmax() == selection["region"]
        done.append("pilot")

    daily = pd.read_csv(processed / "daily.csv")
    assert daily.day.tolist() == days, "daily.csv does not cover the study days"
    wp = pd.read_parquet(
        processed / "waypoints", columns=["lat", "lon", "altitude_ft", "icao24", "ts"]
    )
    assert wp.lat.between(r["lat_min"], r["lat_max"]).all()
    assert wp.lon.between(r["lon_min"], r["lon_max"]).all()
    assert (wp.altitude_ft * 0.3048 >= cfg["flights"]["min_altitude_m"] - 0.5).all()
    assert len(wp) == daily.positions.sum()
    per_day = wp.groupby(pd.to_datetime(wp.ts, utc=True).dt.strftime("%Y-%m-%d")).icao24.nunique()
    assert per_day.tolist() == daily.aircraft.tolist()
    done.append("waypoints")

    bench_path = processed / "spark_benchmarks.csv"
    if bench_path.exists():
        bench = pd.read_csv(bench_path)
        for n, g in bench.groupby("days"):
            expected = daily.iloc[: int(n)]
            assert (g.positions == expected.positions.sum()).all(), f"benchmark positions, {n} days"
            assert (g.favorable == expected.favorable_waypoints.sum()).all(), (
                f"benchmark favorable, {n} days"
            )
        done.append("benchmarks")

    scen_path = processed / "altitude_scenarios.csv"
    if scen_path.exists():
        rows = pd.read_csv(scen_path)
        assert len(rows) > 0 and (rows.fuel_kg > 0).all()
        base = rows[rows.shift_ft == 0].set_index("flight_id")
        assert np.allclose(
            rows.avoided_ef_J, rows.flight_id.map(base.energy_forcing_J) - rows.energy_forcing_J
        )
        assert np.allclose(rows.extra_fuel_kg, rows.fuel_kg - rows.flight_id.map(base.fuel_kg))
        done.append("altitude scenarios")

    routes_path = processed / "flight_routes"
    if routes_path.exists():
        routes = pd.read_parquet(routes_path, columns=["flight_id", "candidates"])
        screening = pd.read_parquet(processed / "flight_screening", columns=["flight_id"])
        assert routes.flight_id.is_unique and set(routes.flight_id) == set(screening.flight_id)
        exposure = processed / "route_exposure.csv"
        if exposure.exists():
            pairs = pd.read_csv(exposure)
            assert int(pairs.segments.sum()) == int((routes.candidates == 1).sum())
        done.append("routes")
    return done


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path)
    p.add_argument("--processed", type=Path)
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    done = check_outputs(a.processed or data_paths(cfg).processed, cfg)
    print("checks passed:", ", ".join(done))


if __name__ == "__main__":
    main()
