"""One-day region pilot: compare the candidate boxes before committing to one.

For each candidate subregion (and the combined box) on the pilot day it measures
traffic (aircraft, positions, positions per 1,000 km²), how often the air is
persistent-contrail-prone (share of ERA5 grid cells over all pressure levels and the
day's four analysis times), labelled satellite scenes available for validation, and
the storage a full week would need. The score averages each factor scaled to the best
region (storage inverted); factors equal for every region are left out.

The study region itself is set in configs/project.yaml (decision 1); the pilot is the
evidence for it.
"""

from __future__ import annotations

import io
from collections.abc import Mapping
from datetime import date

import numpy as np
import pandas as pd

from skytrace.flights.transform import Box
from skytrace.modeling.screening import persistent

OPENCONTRAILS_PERIOD = ("2019-04-01", "2020-04-30")
FACTORS = [
    "aircraft",
    "density_per_1000_km2",
    "persistent_pct",
    "opencontrails_scenes",
    "estimated_week_MiB",
]


def lon_mask(lon: np.ndarray, box: Box) -> np.ndarray:
    east = lon <= box.lon_max if box.include_lon_max else lon < box.lon_max
    return (lon >= box.lon_min) & east


def satellite_overlap(day: date) -> int:
    """Labelled OpenContrails scenes for the day. Outside the published labelling period
    there are none; inside it a real scene inventory would be needed."""
    if OPENCONTRAILS_PERIOD[0] <= str(day) <= OPENCONTRAILS_PERIOD[1]:
        raise ValueError("a day inside the OpenContrails period needs a geolocated scene inventory")
    return 0


def contract_frame(positions: pd.DataFrame) -> pd.DataFrame:
    """Positions in the six-column delivery format, for the storage estimate."""
    return pd.DataFrame(
        {
            "icao": positions.icao24.astype("string"),
            "timestamp": pd.to_datetime(positions.ts, utc=True).dt.as_unit("ms"),
            "latitude": positions.lat.astype("float64"),
            "longitude": positions.lon.astype("float64"),
            "altitude_ft": positions.altitude_ft.astype("int32"),
            "source": positions.source.astype("string"),
        }
    ).sort_values(["icao", "timestamp"], ignore_index=True)


def compare_regions(
    positions: pd.DataFrame,
    met,
    rad,
    boxes: Mapping[str, Box],
    day: date,
    engine_efficiency: float = 0.35,
    days_in_study: int = 7,
) -> pd.DataFrame:
    """One row per box with the factors and the score, best first.

    `positions` are the pilot day's cleaned, thinned positions with columns icao24, ts,
    lat, lon, altitude_ft, source. `met`/`rad` are that day's ERA5 cubes.
    """
    rows = []
    lon = met.longitude.values
    for name, box in boxes.items():
        inside = (positions.lat.between(box.lat_min, box.lat_max)) & lon_mask(
            positions.lon.to_numpy(), box
        )
        pos = positions[inside]
        loc = {"latitude": slice(box.lat_min, box.lat_max), "longitude": lon[lon_mask(lon, box)]}
        m = met.sel(**loc)
        t = m.air_temperature.values
        q = m.specific_humidity.values
        valid = np.isfinite(t) & np.isfinite(q)
        p = m.level.values[None, :, None, None] * 100.0
        favorable = int(np.count_nonzero(persistent(t, q, p, engine_efficiency) & valid))
        area = box.area_km2()
        buf = io.BytesIO()
        contract_frame(pos).to_parquet(buf, index=False)
        # Regional flight bytes plus weather arrays; excludes the padded halo and outputs.
        size = (
            buf.tell()
            + sum(a.nbytes for a in m.data_vars.values())
            + sum(a.nbytes for a in rad.sel(**loc).data_vars.values())
        )
        rows.append(
            {
                "region": name,
                "aircraft": pos.icao24.nunique(),
                "positions": len(pos),
                "area_km2": area,
                "density_per_1000_km2": len(pos) * 1000 / area,
                "valid_cells": int(valid.sum()),
                "persistent_cells": favorable,
                "persistent_pct": 100 * favorable / valid.sum(),
                "opencontrails_scenes": satellite_overlap(day),
                "estimated_week_MiB": days_in_study * size / 2**20,
            }
        )
    df = pd.DataFrame(rows)
    parts = []
    for k in FACTORS:
        x = df[k]
        if x.max() == x.min():
            continue  # no ranking power
        parts.append(x.min() / x if k == "estimated_week_MiB" else x / x.max())
    df["score"] = sum(parts) / len(parts)
    return df.sort_values(
        ["score", "estimated_week_MiB"], ascending=[False, True], ignore_index=True
    )
