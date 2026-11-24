"""Shared grid keys: the join contract between flight and weather tables.

Both the flight pipeline (Person 1) and the weather pipeline (Person 2) must
produce identical keys for the same point in space and time, otherwise the
join in the modeling stage (Person 3) silently drops rows.

This module is the pure-Python *reference* implementation. Spark jobs should
use native column expressions for speed, and must be tested against these
functions (see tests/test_grid.py).

Conventions (proposed, to be confirmed in action-plan step 3):
- All timestamps are UTC.
- Horizontal grid: ERA5 0.25-degree grid, nearest grid point.
- Time bucket: floor to the hour (ERA5 is hourly).
- Vertical: barometric altitude -> pressure (ISA) -> nearest ERA5 level.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Sequence

GRID_RES_DEG = 0.25
N_LON = int(360 / GRID_RES_DEG)

# Cruise-altitude ERA5 pressure levels (hPa). Keep in sync with configs/project.yaml.
DEFAULT_LEVELS_HPA: tuple[int, ...] = (150, 175, 200, 225, 250, 300, 350, 400)


def _round_half_up(x: float) -> int:
    return math.floor(x + 0.5)


def lat_index(lat: float) -> int:
    """Index of the nearest 0.25-degree latitude; 0 is 90S."""
    if not -90.0 <= lat <= 90.0:
        raise ValueError(f"latitude out of range: {lat}")
    return _round_half_up((lat + 90.0) / GRID_RES_DEG)


def lon_index(lon: float) -> int:
    """Index of the nearest 0.25-degree longitude; 0 is 180W.

    Accepts either [-180, 180) or [0, 360) longitudes (ERA5 files use the latter).
    """
    lon = ((lon + 180.0) % 360.0) - 180.0
    return _round_half_up((lon + 180.0) / GRID_RES_DEG) % N_LON


def altitude_to_pressure_hpa(altitude_m: float) -> float:
    """ISA pressure for a barometric altitude in metres."""
    if altitude_m <= 11_000.0:
        return 1013.25 * (1.0 - 2.25577e-5 * altitude_m) ** 5.25588
    return 226.32 * math.exp(-(altitude_m - 11_000.0) / 6341.62)


def nearest_level_hpa(
    pressure_hpa: float, levels: Sequence[int] = DEFAULT_LEVELS_HPA
) -> int:
    """Nearest configured pressure level (nearest in log-pressure)."""
    return min(levels, key=lambda lv: abs(math.log(lv) - math.log(pressure_hpa)))


def time_bucket(ts: datetime) -> str:
    """UTC hour bucket as YYYYMMDDHH. Naive datetimes are assumed to be UTC."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).strftime("%Y%m%d%H")


def grid_key(
    ts: datetime,
    lat: float,
    lon: float,
    altitude_m: float,
    levels: Sequence[int] = DEFAULT_LEVELS_HPA,
) -> str:
    """Join key: <YYYYMMDDHH>_<level_hPa>_<lat_idx>_<lon_idx>."""
    level = nearest_level_hpa(altitude_to_pressure_hpa(altitude_m), levels)
    return f"{time_bucket(ts)}_{level}_{lat_index(lat)}_{lon_index(lon)}"
