"""Climate impact of selected flights and of flying them higher or lower (Person 3).

For a sample of steady cruise sections that spent time in persistent-contrail air,
runs the Poll-Schumann performance model (fuel) and CoCiP (contrail energy forcing)
on the recorded track, then on the same track shifted by ±2,000 and ±4,000 ft for the
sections with the most warming. Results compare warming avoided with extra fuel and
CO₂.

Sections are continuous (no gap over two minutes), at least 10 minutes long, at
least one minute in PCR air, between FL280 and FL410 and within 1,200 ft of level.
The default sample spreads across days: the most exposed section of each day first,
then the second most exposed, and so on. Each section must fit inside the ERA5
radiation period with `max_age_hours` to spare so its contrails can be followed.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import timedelta

import numpy as np
import pandas as pd

KG_CO2_PER_KG_FUEL = 3.16
DEFAULT_SHIFTS = (-4000, -2000, 2000, 4000)
FALLBACK_TYPE = "A320"


def eligible_window(rad_times: Sequence, max_age_hours: float) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Earliest start and latest end a section may have, in UTC."""
    times = pd.to_datetime(pd.Index(rad_times), utc=True)
    return times.min(), times.max() - pd.Timedelta(hours=max_age_hours)


def select_sections(
    screening: pd.DataFrame,
    waypoints: pd.DataFrame,
    *,
    window: tuple[pd.Timestamp, pd.Timestamp],
    limit: int,
    band_ft: tuple[float, float] = (28000, 41000),
    min_exposure_s: float = 60.0,
) -> list[tuple[str, pd.DataFrame]]:
    """(flight_id, positions) of the sections to model.

    `screening` is the flight_screening table; `waypoints` holds at least the positions
    of the screened flights with flight_id, ts, lon, lat, altitude_ft, pcr_0.
    """
    counts = screening.copy()
    for key in ["first_utc", "last_utc"]:
        counts[key] = pd.to_datetime(counts[key], utc=True)
    counts = counts[
        (counts.pcr_seconds >= min_exposure_s)
        & (counts.first_utc >= window[0])
        & (counts.last_utc <= window[1])
    ]
    df = waypoints[waypoints.flight_id.isin(set(counts.flight_id))].copy()
    if df.empty:
        return []
    df["ts"] = pd.to_datetime(df.ts, utc=True)
    df = df.sort_values(["flight_id", "ts"])
    # Split at receiver gaps; the fuel model must not bridge them.
    dt = df.groupby("flight_id").ts.diff().dt.total_seconds()
    df["section"] = (dt.isna() | (dt > 120)).cumsum()
    g = df.groupby("section", sort=False)
    df["secs"] = (-g.ts.diff(-1).dt.total_seconds()).fillna(0)
    df["exposure"] = df.secs * df.pcr_0.fillna(0)
    summary = g.agg(
        fid=("flight_id", "first"),
        exposure=("exposure", "sum"),
        duration=("secs", "sum"),
        low=("altitude_ft", "min"),
        high=("altitude_ft", "max"),
        start=("ts", "min"),
    )
    summary = summary[
        (summary.duration >= 600)
        & (summary.exposure >= min_exposure_s)
        & (summary.low >= band_ft[0])
        & (summary.high <= band_ft[1])
        & (summary.high - summary.low <= 1200)
    ]
    summary = summary.sort_values(["exposure", "fid"], ascending=[False, True]).drop_duplicates(
        "fid"
    )
    if limit:
        summary["day_rank"] = summary.groupby(summary.start.dt.date).cumcount()
        summary = summary.sort_values(
            ["day_rank", "exposure", "fid"], ascending=[True, False, True]
        ).head(limit)
    return [(summary.loc[k, "fid"], df[df.section == k].copy()) for k in summary.index]


def atmosphere(met, rad, start: pd.Timestamp, end: pd.Timestamp, max_age_hours: float):
    """pycontrails MetDatasets covering the sections plus the contrails' lifetime."""
    from pycontrails import MetDataset

    start, end = pd.Timestamp(start).tz_localize(None), pd.Timestamp(end).tz_localize(None)
    m = met.sel(time=slice(start - timedelta(hours=6), end + timedelta(hours=max_age_hours + 6)))
    r = rad.sel(time=slice(start - timedelta(hours=1), end + timedelta(hours=max_age_hours + 1)))
    r = r.expand_dims(level=[-1])
    # Fluxes are hourly means stored at mid-hour; tell CoCiP so.
    r.time.attrs["shift_radiation_time"] = "-30 minutes"
    return MetDataset(m), MetDataset(r)


def evaluate(
    frame: pd.DataFrame,
    shift_ft: int,
    met,
    rad,
    flight_id: str,
    typecode: str,
    *,
    band_ft: tuple[float, float] = (28000, 41000),
    max_age_hours: float = 12,
) -> dict | None:
    """Fuel and energy forcing for one section at one altitude shift (None if out of band)."""
    from pycontrails import Flight
    from pycontrails.models.cocip import Cocip
    from pycontrails.models.ps_model import PSFlight

    altitude = frame.altitude_ft.to_numpy() + shift_ft
    if altitude.min() < band_ft[0] or altitude.max() > band_ft[1]:
        return None
    ps = PSFlight(met=met)
    imputed = not ps.check_aircraft_type_availability(typecode, raise_error=False)
    used = FALLBACK_TYPE if imputed else typecode
    track = Flight(
        longitude=frame.lon.to_numpy(),
        latitude=frame.lat.to_numpy(),
        altitude_ft=altitude,
        time=frame.ts.dt.tz_localize(None).to_numpy(dtype="datetime64[ns]"),
        attrs={"flight_id": flight_id, "aircraft_type": used},
    )
    flight = track.resample_and_fill(freq="1min")
    performance = ps.eval(flight)
    dt = np.diff(performance["time"]) / np.timedelta64(1, "s")
    fuel = float(np.sum(performance["fuel_flow"][:-1] * dt))
    if not np.isfinite(fuel) or fuel <= 0:
        raise ValueError(f"invalid fuel for {flight_id}")
    sim = Cocip(
        met=met,
        rad=rad,
        max_age=np.timedelta64(int(max_age_hours * 60), "m"),
        humidity_scaling=None,
    )
    ef = sim.eval(performance)["ef"]
    # CoCiP gives zero EF where no contrail forms; the last waypoint has no segment.
    valid = np.isfinite(ef[:-1])
    if not valid.any():
        raise ValueError(f"no modelled segments for {flight_id}")
    return {
        "flight_id": flight_id,
        "shift_ft": shift_ft,
        "source_type": typecode,
        "modeled_type": used,
        "type_imputed": imputed,
        "minutes": len(dt),
        "energy_forcing_J": float(np.nansum(ef[:-1])),
        "fuel_kg": fuel,
        "co2_kg": KG_CO2_PER_KG_FUEL * fuel,
        "ef_valid_segments": int(valid.sum()),
    }


def run_scenarios(
    sections: list[tuple[str, pd.DataFrame]],
    met_cube,
    rad_cube,
    types: Mapping[str, str],
    *,
    alternatives: int,
    shifts: Sequence[int] = DEFAULT_SHIFTS,
    band_ft: tuple[float, float] = (28000, 41000),
    max_age_hours: float = 12,
) -> pd.DataFrame:
    """Baselines for every section, then altitude shifts for the `alternatives` sections
    with the most warming. Adds avoided EF and extra fuel/CO₂ against each baseline."""
    if not sections:
        raise ValueError("no eligible continuous cruise sections")
    start = min(d.ts.min() for _, d in sections)
    end = max(d.ts.max() for _, d in sections)
    met, rad = atmosphere(met_cube, rad_cube, start, end, max_age_hours)

    def run(fid, data, shift):
        return evaluate(
            data,
            shift,
            met,
            rad,
            fid,
            types.get(fid.split("_")[0], ""),
            band_ft=band_ft,
            max_age_hours=max_age_hours,
        )

    rows = [run(fid, data, 0) for fid, data in sections]
    baselines = {r["flight_id"]: r for r in rows}
    ranked = sorted(sections, key=lambda x: -baselines[x[0]]["energy_forcing_J"])
    for fid, data in ranked[:alternatives]:
        for shift in shifts:
            row = run(fid, data, shift)
            if row:
                rows.append(row)
    for r in rows:
        base = baselines[r["flight_id"]]
        r["avoided_ef_J"] = base["energy_forcing_J"] - r["energy_forcing_J"]
        r["extra_fuel_kg"] = r["fuel_kg"] - base["fuel_kg"]
        r["extra_co2_kg"] = KG_CO2_PER_KG_FUEL * r["extra_fuel_kg"]
    return pd.DataFrame(rows)


def baseline_ranking(scenarios: pd.DataFrame) -> pd.DataFrame:
    ranking = (
        scenarios[scenarios.shift_ft == 0].sort_values("energy_forcing_J", ascending=False).copy()
    )
    warming = ranking.energy_forcing_J.clip(lower=0)
    ranking["cumulative_share_of_sample_positive_EF"] = (
        warming.cumsum() / warming.sum() if warming.sum() > 0 else np.nan
    )
    return ranking
