"""Region pilot scoring (needs pycontrails and xarray)."""

from datetime import date

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pycontrails")
xr = pytest.importorskip("xarray")

from skytrace.flights.transform import Box
from skytrace.validation.pilot import compare_regions, lon_mask, satellite_overlap

WEST = Box(36.0, 46.0, -100.0, -90.0, include_lon_max=False)
EAST = Box(36.0, 46.0, -90.0, -80.0)
BOXES = {"west": WEST, "east": EAST, "combined": Box.union(WEST, EAST)}


def test_lon_mask_shares_the_edge_once():
    lon = np.array([-100.0, -90.0, -80.0])
    assert lon_mask(lon, WEST).tolist() == [True, False, False]
    assert lon_mask(lon, EAST).tolist() == [False, True, True]


def test_satellite_overlap_outside_and_inside_the_label_period():
    assert satellite_overlap(date(2024, 1, 15)) == 0
    with pytest.raises(ValueError):
        satellite_overlap(date(2019, 6, 1))


def _cubes():
    lat = np.arange(36.0, 46.01, 1.0)
    lon = np.arange(-100.0, -79.99, 1.0)
    level = np.array([200.0, 250.0])
    times = pd.date_range("2024-01-15", periods=4, freq="6h")
    shape = (len(times), len(level), len(lat), len(lon))
    t = np.full(shape, 215.0)
    q = np.full(shape, 1e-6)
    q[..., lon >= -90] = 1.2e-4  # only the east half is ice-saturated
    met = xr.Dataset(
        {
            "air_temperature": (("time", "level", "latitude", "longitude"), t),
            "specific_humidity": (("time", "level", "latitude", "longitude"), q),
        },
        coords={"time": times, "level": level, "latitude": lat, "longitude": lon},
    )
    rad = xr.Dataset(
        {
            "toa_net_downward_shortwave_flux": (
                ("time", "latitude", "longitude"),
                np.zeros((23, len(lat), len(lon))),
            )
        },
        coords={
            "time": pd.date_range("2024-01-15 00:30", periods=23, freq="h"),
            "latitude": lat,
            "longitude": lon,
        },
    )
    return met, rad


def test_compare_regions_counts_and_ranks():
    met, rad = _cubes()
    ts = pd.Timestamp("2024-01-15 12:00", tz="UTC")
    positions = pd.DataFrame(
        {
            "icao24": ["aaaaaa", "aaaaaa", "bbbbbb", "cccccc"],
            "ts": [ts, ts + pd.Timedelta(seconds=30), ts, ts],
            "lat": [40.0, 40.1, 41.0, 42.0],
            "lon": [-85.0, -85.1, -95.0, -90.0],
            "altitude_ft": [35000] * 4,
            "source": ["adsb_icao"] * 4,
        }
    )
    table = compare_regions(positions, met, rad, BOXES, date(2024, 1, 15)).set_index("region")
    assert table.loc["east", "positions"] == 3 and table.loc["west", "positions"] == 1
    assert table.loc["combined", "positions"] == 4 and table.loc["combined", "aircraft"] == 3
    for col in ["valid_cells", "persistent_cells"]:
        assert table.loc["combined", col] == table.loc["west", col] + table.loc["east", col]
    assert table.loc["west", "persistent_cells"] == 0
    assert table.loc["east", "persistent_pct"] == pytest.approx(100.0)
    assert table.index[0] == "east"  # most traffic and most persistent air
    assert (table.opencontrails_scenes == 0).all()
