"""Per-flight totals from per-waypoint CoCiP rows (Spark, no pycontrails needed)."""

import math
from datetime import datetime, timedelta

import pandas as pd
import pytest

pytest.importorskip("pyspark")


def _waypoints(spark, rows):
    from skytrace.modeling.cocip_spark import WAYPOINT_SCHEMA, conform

    return spark.createDataFrame(conform(pd.DataFrame(rows)), schema=WAYPOINT_SCHEMA)


def _track(fid, shift, ef, fuel=10.0, error=None):
    t0 = datetime(2024, 1, 15, 12)
    return [
        {
            "flight_id": fid,
            "shift_ft": shift,
            "time": t0 + timedelta(minutes=i),
            "fuel_kg": 0.0 if i == len(ef) - 1 else fuel,
            "ef_j": e,
            "contrail_age_h": 1.0 if e else 0.0,
            "source_type": "B738",
            "modeled_type": "B738",
            "type_imputed": False,
            "cocip_seconds": 2.5,
            "error": error,
        }
        for i, e in enumerate(ef)
    ]


def test_totals_match_cocip_summarize(spark):
    from skytrace.modeling.cocip_spark import cocip_flights

    # NaN = waypoint outside the weather domain; the last waypoint always has NaN EF.
    rows = _track("a_1", 0, [1e9, float("nan"), 2e9, float("nan")]) + _track(
        "a_1", 2000, [0.0, 0.0, 0.0, float("nan")], fuel=11.0
    )
    out = cocip_flights(_waypoints(spark, rows)).toPandas().set_index("shift_ft")
    base = out.loc[0]
    assert base.energy_forcing_J == pytest.approx(3e9)  # nansum, as in cocip.summarize
    assert base.ef_valid_segments == 2
    assert base.minutes == 3
    assert base.fuel_kg == pytest.approx(30.0)
    assert base.co2_kg == pytest.approx(30.0 * 3.16)
    assert out.loc[2000].energy_forcing_J == 0.0
    assert out.loc[2000].fuel_kg == pytest.approx(33.0)


def test_failed_flight_keeps_its_error(spark):
    from skytrace.modeling.cocip_spark import cocip_flights

    rows = [{"flight_id": "b_2", "shift_ft": 0, "cocip_seconds": 0.1, "error": "cocip: boom"}]
    out = cocip_flights(_waypoints(spark, rows)).toPandas().iloc[0]
    assert out.error == "cocip: boom"
    assert out.minutes is None or math.isnan(out.minutes)
    assert out.energy_forcing_J is None or math.isnan(out.energy_forcing_J)
