"""Persistent-contrail screening for single positions (runs inside Spark workers).

A position is in a persistent-contrail region (PCR) when the Schmidt-Appleman
criterion says a contrail forms (relative humidity over liquid above the critical
value for the engine) and the air is saturated with respect to ice (RHi >= 100%).
Temperature and humidity are interpolated from the daily slab
(`skytrace.weather.slabs`). Besides the recorded altitude, every position is also
screened at hypothetical altitude shifts (default ±2,000 and ±4,000 ft) so later
stages can see whether flying higher or lower would avoid the region; a shifted
altitude outside FL280-FL410 gets no flag.

Each flag is 1 (PCR), 0 (not) or null (no weather, or shifted out of band).
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass

import numpy as np
import pandas as pd

FT_TO_M = 0.3048
EI_H2O = 1.25  # water vapour emission index of kerosene, kg/kg
Q_FUEL = 43.13e6  # specific combustion heat of kerosene, J/kg


def flag_column(shift_ft: int) -> str:
    """`pcr_0`, `pcr_m4000`, `pcr_p2000`, ...: the PCR flag at the recorded altitude + shift."""
    if shift_ft == 0:
        return "pcr_0"
    return f"pcr_{'m' if shift_ft < 0 else 'p'}{abs(int(shift_ft))}"


def persistent(t: np.ndarray, q: np.ndarray, p_pa: np.ndarray, engine_efficiency: float = 0.35):
    """Schmidt-Appleman formation and ice supersaturation, elementwise."""
    from pycontrails.models import sac
    from pycontrails.physics import thermo

    g = sac.slope_mixing_line(q, p_pa, engine_efficiency, EI_H2O, Q_FUEL)
    critical = sac.rh_critical_sac(t, sac.T_sat_liquid(g), g)
    return (thermo.rh(q, t, p_pa) > critical) & (thermo.rhi(q, t, p_pa) >= 1)


@dataclass(frozen=True)
class PositionColumns:
    """Input column names: the streaming contract by default, or the `flights` table."""

    time: str = "timestamp"
    lat: str = "latitude"
    lon: str = "longitude"
    altitude_ft: str = "altitude_ft"


CONTRACT_COLUMNS = PositionColumns()
FLIGHTS_COLUMNS = PositionColumns("ts", "lat", "lon", "altitude_ft")


def classify(
    batches: Iterator[pd.DataFrame],
    *,
    weather: str,
    shifts: Sequence[int] = (0, -4000, -2000, 2000, 4000),
    band_ft: tuple[float, float] = (28000, 41000),
    engine_efficiency: float = 0.35,
    columns: PositionColumns = CONTRACT_COLUMNS,
    reuse: bool = True,
) -> Iterator[pd.DataFrame]:
    """`mapInPandas` function: add `day`, one flag column per shift, `temperature_k` and `rhi`.

    Timestamps arrive as naive UTC (the session time zone must be UTC).
    """
    from pycontrails.physics import thermo, units

    from skytrace.weather.slabs import cached_day, load_day

    lookup = cached_day if reuse else load_day
    c = columns
    for batch in batches:
        batch["day"] = batch[c.time].dt.strftime("%Y-%m-%d")
        for day, frame in batch.groupby("day", sort=False):
            frame = frame.copy()
            temperature, humidity = lookup(weather, day)
            seconds = (frame[c.time] - pd.Timestamp(day)).dt.total_seconds()
            for shift in shifts:
                altitude = frame[c.altitude_ft].to_numpy() + shift
                pressure = units.m_to_pl(altitude * FT_TO_M)
                points = np.column_stack((seconds, pressure, frame[c.lat], frame[c.lon]))
                t, q = temperature(points), humidity(points)
                p = pressure * 100
                flag = persistent(t, q, p, engine_efficiency)
                valid = np.isfinite(t) & np.isfinite(q)
                if shift:
                    valid &= (altitude >= band_ft[0]) & (altitude <= band_ft[1])
                frame[flag_column(shift)] = pd.array(
                    np.where(valid, flag.astype(float), np.nan), dtype="Int8"
                )
                if shift == 0:
                    frame["temperature_k"] = t
                    frame["rhi"] = thermo.rhi(q, t, p)
            yield frame
