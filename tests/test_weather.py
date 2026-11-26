"""ERA5 request bookkeeping, daily slabs and the GFS grid window."""

from datetime import date, datetime

import numpy as np
import pytest

from skytrace.flights.transform import Box
from skytrace.weather.era5 import Era5Request, expected_files

DAYS = [date(2024, 1, d) for d in range(15, 22)]
CFG = {
    "weather": {
        "store": "https://example.invalid/store",
        "met_levels_hpa": [150, 200, 250],
        "met_every_hours": 6,
        "domain": {"lat_min": 28.0, "lat_max": 56.0, "lon_min": -115.0, "lon_max": -70.0},
    }
}


def test_request_hours_cover_the_week():
    r = Era5Request.from_config(CFG, DAYS)
    assert r.start == datetime(2024, 1, 15)
    assert r.met_hours()[:3] == [0, 6, 12] and r.met_hours()[-2:] == [162, 167]
    assert len(r.met_hours()) == 29 and len(r.rad_hours()) == 167
    assert expected_files(r, "met", date(2024, 1, 15)) == [
        "met-2024011500.nc",
        "met-2024011506.nc",
        "met-2024011512.nc",
        "met-2024011518.nc",
    ]
    assert expected_files(r, "rad", date(2024, 1, 15))[0] == "rad-2024011501.nc"
    assert len(expected_files(r, "rad", date(2024, 1, 15))) == 23


def test_gfs_window_matches_the_flight_area():
    from skytrace.weather.gfs import _window

    rows, cols = _window(Box(36.0, 46.0, -100.0, -80.0))
    assert (rows.start, rows.stop, cols.start, cols.stop) == (176, 217, 1040, 1121)


def _met_file(path, stamp, t_value):
    import xarray as xr

    lat = np.arange(34.0, 48.01, 0.25)
    lon = np.arange(-102.0, -77.99, 0.25)
    level = [150, 200, 250]
    shape = (1, len(level), len(lat), len(lon))
    ds = xr.Dataset(
        {
            "air_temperature": (
                ("time", "level", "latitude", "longitude"),
                np.full(shape, t_value),
            ),
            "specific_humidity": (("time", "level", "latitude", "longitude"), np.full(shape, 1e-4)),
        },
        coords={"time": [np.datetime64(stamp)], "level": level, "latitude": lat, "longitude": lon},
    )
    ds.to_netcdf(path, engine="scipy")


def test_daily_slabs_reach_the_next_midnight_and_interpolate(tmp_path):
    pytest.importorskip("xarray")
    pytest.importorskip("scipy")
    from skytrace.weather.slabs import build_daily_slabs, load_day

    era5 = tmp_path / "era5"
    era5.mkdir()
    for hour, t in [(0, 210.0), (12, 220.0)]:
        _met_file(era5 / f"met-20240115{hour:02d}.nc", f"2024-01-15T{hour:02d}", t)
    _met_file(era5 / "met-2024011600.nc", "2024-01-16T00", 230.0)
    written = build_daily_slabs(era5, tmp_path / "slabs", (36, 46), (-100, -80))
    assert [p.name for p in written] == ["2024-01-15.npz", "2024-01-16.npz"]
    with np.load(written[0]) as slab:
        assert slab["seconds"].tolist() == [0, 43200, 86400]
        assert slab["latitude"][0] == 36 and slab["latitude"][-1] == 46
        assert slab["longitude"][0] == -100 and slab["longitude"][-1] == -80
    temperature, _ = load_day(str(tmp_path / "slabs"), "2024-01-15")
    # 06 UTC is halfway between 210 K and 220 K; outside the box gives NaN.
    got = temperature(np.array([[21600.0, 200.0, 40.0, -90.0], [0.0, 200.0, 50.0, -90.0]]))
    assert got[0] == pytest.approx(215.0)
    assert np.isnan(got[1])
