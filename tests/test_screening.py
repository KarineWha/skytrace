"""Persistent-contrail screening of single positions (needs pycontrails)."""

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pycontrails")
pytest.importorskip("scipy")

from skytrace.modeling.screening import classify, flag_column, persistent


def test_flag_column_names():
    assert [flag_column(s) for s in (0, -4000, -2000, 2000, 4000)] == [
        "pcr_0",
        "pcr_m4000",
        "pcr_m2000",
        "pcr_p2000",
        "pcr_p4000",
    ]


def test_persistent_needs_cold_and_ice_saturated_air():
    p = np.array([25000.0, 25000.0, 25000.0])
    t = np.array([215.0, 215.0, 250.0])
    # Ice-saturated cold air, very dry cold air, warm air below ice saturation.
    q = np.array([1.2e-4, 1e-6, 1e-4])
    assert persistent(t, q, p).tolist() == [True, False, False]


def _slab(folder, day, t, q):
    seconds = np.array([0.0, 86400.0])
    level = np.array([150.0, 250.0, 350.0])
    lat = np.array([36.0, 46.0])
    lon = np.array([-100.0, -80.0])
    shape = (2, 3, 2, 2)
    np.savez(
        folder / f"{day}.npz",
        seconds=seconds,
        level=level,
        latitude=lat,
        longitude=lon,
        air_temperature=np.full(shape, t),
        specific_humidity=np.full(shape, q),
    )


def test_classify_flags_shifts_and_missing_weather(tmp_path):
    _slab(tmp_path, "2024-01-15", 215.0, 1.2e-4)
    batch = pd.DataFrame(
        {
            "timestamp": pd.to_datetime(
                ["2024-01-15 06:00", "2024-01-15 07:00", "2024-01-15 08:00"]
            ),
            "latitude": [40.0, 40.0, 50.0],  # last row outside the slab
            "longitude": [-90.0, -90.0, -90.0],
            "altitude_ft": [36000, 39000, 36000],
        }
    )
    out = next(classify(iter([batch]), weather=str(tmp_path), shifts=(0, -4000, 4000), reuse=False))
    assert out.day.tolist() == ["2024-01-15"] * 3
    assert out.pcr_0.tolist()[:2] == [1, 1]
    assert pd.isna(out.pcr_0.iloc[2])  # no weather -> null, never a guess
    assert out.pcr_p4000.iloc[0] == 1  # 40,000 ft is inside FL280-FL410
    assert pd.isna(out.pcr_p4000.iloc[1])  # 43,000 ft is outside the band
    assert out.pcr_m4000.iloc[1] == 1
    assert out.temperature_k.iloc[0] == pytest.approx(215.0)
    assert out.rhi.iloc[0] > 1
