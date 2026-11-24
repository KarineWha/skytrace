from datetime import datetime, timedelta, timezone

import pytest

from skytrace.common.grid import (
    altitude_to_pressure_hpa,
    grid_key,
    lat_index,
    lon_index,
    nearest_level_hpa,
    time_bucket,
)


def test_lat_lon_snap_to_nearest_quarter_degree():
    # Chicago O'Hare (41.98N, 87.90W) snaps to 42.00N, 88.00W
    assert lat_index(41.98) == (42.0 + 90) / 0.25
    assert lon_index(-87.90) == (-88.0 + 180) / 0.25


def test_lon_conventions_agree():
    # ERA5 files use 0..360; OpenSky uses -180..180
    assert lon_index(-88.0) == lon_index(272.0)
    assert lon_index(180.0) == lon_index(-180.0) == 0


def test_lat_out_of_range():
    with pytest.raises(ValueError):
        lat_index(91)


def test_isa_pressure():
    assert altitude_to_pressure_hpa(0) == pytest.approx(1013.25)
    assert altitude_to_pressure_hpa(11_000) == pytest.approx(226.3, abs=0.5)
    assert altitude_to_pressure_hpa(12_000) < altitude_to_pressure_hpa(11_000)


def test_nearest_level():
    assert nearest_level_hpa(226.3) == 225
    assert nearest_level_hpa(1000) == 400  # clamps to the configured range


def test_time_bucket_is_utc_hour_floor():
    est = timezone(timedelta(hours=-5))
    assert time_bucket(datetime(2019, 6, 3, 19, 59, 50, tzinfo=est)) == "2019060400"
    assert time_bucket(datetime(2019, 6, 3, 12, 30)) == "2019060312"


def test_grid_key_format():
    key = grid_key(datetime(2019, 6, 3, 12, 30, tzinfo=timezone.utc), 41.98, -87.90, 11_000)
    assert key == "2019060312_225_528_368"
