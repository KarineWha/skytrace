"""Summary tables over screened waypoints (Spark)."""

from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from skytrace.validation.summaries import (
    conditions,
    corridors,
    daily_metrics,
    flight_screening,
    route_exposure,
)

UTC = timezone.utc
T0 = datetime(2024, 1, 15, 10, 0, tzinfo=UTC)
SCHEMA = "flight_id string, icao24 string, ts timestamp, lat double, lon double, altitude_ft int, pcr_0 tinyint, temperature_k double, rhi double"


def _waypoints(spark):
    t = lambda s: T0 + timedelta(seconds=s)
    rows = [
        # flight A: 30 s favorable, 30 s not, then a 10-minute gap (no credit), then null weather
        ("A", "aaaaaa", t(0), 40.2, -85.5, 35000, 1, 220.0, 1.1),
        ("A", "aaaaaa", t(30), 40.4, -85.2, 35100, 0, 221.0, 0.9),
        ("A", "aaaaaa", t(60), 40.6, -84.9, 35200, None, None, None),
        ("A", "aaaaaa", t(660), 41.5, -83.5, 35200, 1, 219.0, 1.2),
        # flight B, next day, one position
        ("B", "bbbbbb", t(86400), 37.1, -81.0, 31000, 1, 225.0, 1.05),
    ]
    return spark.createDataFrame(rows, SCHEMA)


def test_daily_and_conditions(spark):
    wp = _waypoints(spark)
    daily = [r.asDict() for r in daily_metrics(wp).collect()]
    assert [
        (d["day"], d["aircraft"], d["positions"], d["valid_waypoints"], d["favorable_waypoints"])
        for d in daily
    ] == [
        ("2024-01-15", 1, 4, 3, 2),
        ("2024-01-16", 1, 1, 1, 1),
    ]
    assert daily[0]["favorable_pct"] == pytest.approx(200 / 3)
    bands = {(r.day, r.hour_utc, r.altitude_band_ft): r.positions for r in conditions(wp).collect()}
    assert bands == {("2024-01-15", 10, 34000): 4, ("2024-01-16", 10, 30000): 1}


def test_flight_screening_credits_only_short_gaps(spark):
    s = {r.flight_id: r for r in flight_screening(_waypoints(spark)).collect()}
    a = s["A"]
    assert (a.positions, a.entry_cell, a.exit_cell) == (4, "40,-86", "41,-84")
    assert a.pcr_seconds == 30.0  # only the first 30 s interval was favorable and short
    assert a.valid_seconds == 60.0  # the null-weather position earns nothing
    assert s["B"].pcr_seconds == 0.0
    c = {
        (r.entry_cell, r.exit_cell): r.segments
        for r in corridors(flight_screening(_waypoints(spark))).collect()
    }
    assert c == {("40,-86", "41,-84"): 1, ("37,-81", "37,-81"): 1}


def test_route_exposure_uses_unique_matches_only(spark):
    screening = flight_screening(_waypoints(spark))
    routes = spark.createDataFrame(
        [("A", "ORD", "LGA", 1), ("B", None, None, 2)],
        "flight_id string, origin string, destination string, candidates int",
    )
    rows = [tuple(r) for r in route_exposure(routes, screening).collect()]
    assert rows == [("ORD", "LGA", 1, 30.0, 60.0)]
