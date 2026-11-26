"""Self-contained HTML report of the study results (`<processed>/SkyTrace.html`).

python -m skytrace.validation.report --config configs/project.yaml
"""

from __future__ import annotations

import argparse
import base64
import io
from pathlib import Path

import numpy as np
import pandas as pd

from skytrace.config import data_paths, load_config, study_days


def _png(fig) -> str:
    import matplotlib.pyplot as plt

    image = io.BytesIO()
    fig.savefig(image, format="png", dpi=145, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return base64.b64encode(image.getvalue()).decode()


def favorable_share_grid(waypoints_dir: Path, lon_range, lat_range, res: float = 0.25):
    """Percent of screened positions in PCR air per grid cell, over the whole study."""
    import pyarrow.dataset as ds

    bins = (
        np.arange(lon_range[0], lon_range[1] + res + 1e-9, res),
        np.arange(lat_range[0], lat_range[1] + res + 1e-9, res),
    )
    count = np.zeros((len(bins[0]) - 1, len(bins[1]) - 1))
    hits = count.copy()
    dataset = ds.dataset(waypoints_dir, format="parquet", partitioning="hive")
    for batch in dataset.to_batches(columns=["lon", "lat", "pcr_0"]):
        a = batch.to_pandas().dropna()
        for target, frame in [(count, a), (hits, a[a.pcr_0 == 1])]:
            target += np.histogram2d(frame.lon, frame.lat, bins=bins)[0]
    share = np.divide(100 * hits, count, out=np.full_like(count, np.nan), where=count > 0)
    return bins, share


def build_report(processed: Path, cfg) -> str:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    r = cfg["region"]
    days = study_days(cfg)
    pilot = pd.read_csv(processed / "pilot.csv")
    daily = pd.read_csv(processed / "daily.csv")
    scenarios = pd.read_csv(processed / "altitude_scenarios.csv")
    screening = pd.read_parquet(processed / "flight_screening")
    min_s = cfg["contrails"]["min_favorable_seconds"]

    bins, share = favorable_share_grid(
        processed / "waypoints", (r["lon_min"], r["lon_max"]), (r["lat_min"], r["lat_max"])
    )
    fig, ax = plt.subplots(figsize=(6, 3.8))
    mesh = ax.pcolormesh(*bins, share.T, cmap="viridis", shading="flat")
    ax.set(
        xlabel="Longitude (°)",
        ylabel="Latitude (°)",
        title="Share of matched cruise positions in favorable air",
    )
    fig.colorbar(mesh, ax=ax, label="% of matched positions")
    map_png = _png(fig)
    fig, ax = plt.subplots(figsize=(6, 3))
    ax.bar(daily.day.str[-2:], daily.favorable_pct, color="#176b79")
    ax.set(xlabel=f"{days[0]:%B %Y} · UTC day", ylabel="Favorable positions (%)")
    ax.spines[["top", "right"]].set_visible(False)
    daily_png = _png(fig)

    p = pilot[
        [
            "region",
            "aircraft",
            "density_per_1000_km2",
            "persistent_pct",
            "opencontrails_scenes",
            "estimated_week_MiB",
            "score",
        ]
    ].copy()
    p.columns = [
        "Region",
        "Aircraft",
        "Positions / 1,000 km²",
        "Favorable cells (%)",
        "Overlapping scenes",
        "Week (MiB)",
        "Score",
    ]
    s = scenarios.assign(
        EF_GJ=scenarios.energy_forcing_J / 1e9, avoided_GJ=scenarios.avoided_ef_J / 1e9
    )
    s = s[["flight_id", "shift_ft", "EF_GJ", "avoided_GJ", "extra_fuel_kg", "extra_co2_kg"]]
    s.columns = [
        "Regional flight ID",
        "Shift (ft)",
        "EF (GJ)",
        "EF avoided (GJ)",
        "Extra fuel (kg)",
        "Extra CO₂ (kg)",
    ]

    def table(x):
        return x.to_html(index=False, border=0, float_format=lambda n: f"{n:,.2f}")

    bench_html = ""
    if (processed / "spark_benchmarks.csv").exists():
        bench = (
            pd.read_csv(processed / "spark_benchmarks.csv")
            .groupby(["master", "days", "partitions", "layout", "weather_reuse"], as_index=False)[
                ["positions", "seconds", "positions_per_second"]
            ]
            .median()
        )
        bench_html = (
            "<h2>Spark benchmark</h2><p>Median elapsed time for reading, redistributing, matching "
            "flight positions to weather and aggregating a baseline flag. Every configuration ran "
            f"on the same host. Full trials are in spark_benchmarks.csv.</p><section>{table(bench)}</section>"
        )
    region_name = r.get("name", "study region").replace("_", " ").title()
    exposed = int((screening.pcr_seconds >= min_s).sum())
    return f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SkyTrace · {region_name} cruise study</title><style>body{{font:16px/1.5 system-ui,sans-serif;color:#162f3b;background:#f3f6f4;margin:0}}main{{max-width:1040px;margin:auto;padding:32px 20px}}h1{{font:52px Georgia,serif;margin:8px 0}}h2{{margin:36px 0 8px}}section{{background:white;padding:14px 20px;margin:14px 0;overflow-x:auto;border-radius:8px}}table{{border-collapse:collapse;font-size:14px;width:100%}}td,th{{text-align:right;padding:7px;border-bottom:1px solid #dbe3e1}}td:first-child,th:first-child{{text-align:left}}img{{width:min(100%,620px)}}p{{max-width:80ch}}small{{color:#405b65}}</style><main>
<small>{days[0]:%B %d}–{days[-1]:%d, %Y} • UTC</small><h1>SkyTrace</h1><p>{region_name} · {int(daily.positions.sum()):,} cruise positions across {len(days)} days. {exposed:,} regional flight segments accumulated at least {min_s:g} seconds in conditions favorable to persistent contrails.</p>
<h2>Choosing the study region</h2><section>{table(p)}</section><p>Pilot on {days[0]}. Counts use cruise positions thinned to one per aircraft per 30 seconds. Atmospheric percentages count ERA5 grid cells on all pressure levels at the day's analysis times. Storage extrapolates the region-clipped pilot inputs to the whole study.</p>
<h2>Where and when conditions were favorable</h2><section><img alt="Map of regional favorable waypoint percentages" src="data:image/png;base64,{map_png}"><img alt="Daily share of cruise positions in favorable air" src="data:image/png;base64,{daily_png}"></section>
<h2>Altitude scenarios</h2><p>CoCiP energy forcing (EF) and Poll–Schumann fuel estimates cover continuous portions of selected flights. Positive avoided EF means less modelled warming. Fuel changes exclude transitions to and from the alternate altitude.</p><section>{table(s)}</section>
{bench_html}</main></html>"""


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--processed", type=Path)
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    processed = a.processed or data_paths(cfg).processed
    out = processed / "SkyTrace.html"
    out.write_text(build_report(processed, cfg), encoding="utf-8")
    print(out)


if __name__ == "__main__":
    main()
