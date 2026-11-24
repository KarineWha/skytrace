"""Spark tests for the flight transforms. Needs pyspark and Java; skipped otherwise."""

import itertools
import math
import random
from datetime import date, datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F

from skytrace.common import grid
from skytrace.flights import adsblol
from skytrace.flights.transform import (
    FLIGHTS_COLUMNS,
    Box,
    add_grid_keys,
    apply_steps,
    build_flights,
    cleaning_steps,
    funnel_counts,
    segment,
    standardize_adsblol,
    subregion_summary,
    thin,
)

UTC = timezone.utc
T0 = datetime(2024, 1, 15, 12, 0, tzinfo=UTC)  # a multiple of 30 s since the epoch
POINTS_SCHEMA = "icao24 string, ts timestamp, lat double, lon double, baro_altitude_m double"
RAW_SCHEMA = (
    "icao string, timestamp timestamp, latitude double, longitude double, altitude_ft int, "
    "on_ground boolean, ground_speed_kt double, track_deg double, vertical_rate_fpm int, "
    "source string"
)
REGION = Box(36.0, 46.0, -90.0, -80.0)
INGEST = Box(36.0, 46.0, -100.0, -80.0)


def _isa_altitude(p_hpa: float) -> float:
    """Inverse of grid.altitude_to_pressure_hpa, to place points on level boundaries."""
    if p_hpa >= 226.32:
        return (1.0 - (p_hpa / 1013.25) ** (1 / 5.25588)) / 2.25577e-5
    return 11_000.0 - 6341.62 * math.log(p_hpa / 226.32)


def _grid_points():
    rng = random.Random(7)
    pts = []
    for _ in range(3000):
        pts.append(
            (
                T0 + timedelta(seconds=rng.uniform(-12 * 3600, 6 * 86400)),
                rng.uniform(36, 46),
                rng.uniform(-100, -80),
                rng.uniform(6500, 13500),
            )
        )
    # Edges: half-grid latitudes/longitudes, box corners, hour boundaries, 11 km,
    # and altitudes a hair either side of every log-pressure midpoint between levels.
    lv = grid.DEFAULT_LEVELS_HPA
    alts = [11_000.0, 7000.0, 13_500.0]
    for a, b in itertools.pairwise(lv):
        mid = _isa_altitude(math.sqrt(a * b))
        alts += [mid - 1e-3, mid, mid + 1e-3]
    lats = [36.0, 41.125, 41.124999, 41.375, 46.0]
    lons = [-100.0, -90.125, -87.875, -87.874999, -80.0, -80.125]
    times = [T0, T0 - timedelta(microseconds=1), T0 + timedelta(minutes=59, seconds=59.999)]
    for i, alt in enumerate(alts):
        for j, lat in enumerate(lats):
            pts.append((times[(i + j) % 3], lat, lons[(i * 5 + j) % len(lons)], alt))
    return pts


def test_grid_key_matches_python_reference(spark):
    pts = _grid_points()
    df = spark.createDataFrame([("abc123", *p) for p in pts], POINTS_SCHEMA)
    got = add_grid_keys(df).select("grid_key", "level_hpa", "pressure_hpa").collect()
    for (ts, lat, lon, alt), row in zip(pts, got):
        assert row["grid_key"] == grid.grid_key(ts, lat, lon, alt), (ts, lat, lon, alt)
        assert row["pressure_hpa"] == pytest.approx(grid.altitude_to_pressure_hpa(alt), rel=1e-12)


def test_grid_keys_refuse_non_utc_session(spark):
    df = spark.createDataFrame([("abc123", T0, 41.0, -85.0, 10_000.0)], POINTS_SCHEMA)
    spark.conf.set("spark.sql.session.timeZone", "America/Chicago")
    try:
        with pytest.raises(ValueError, match="UTC"):
            add_grid_keys(df)
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


def test_date_partition_is_utc_day(spark):
    late = datetime(2024, 1, 15, 23, 59, 59, tzinfo=UTC)
    df = spark.createDataFrame([("abc123", late, 41.0, -85.0, 10_000.0)], POINTS_SCHEMA)
    row = add_grid_keys(df).select("date", "grid_key").first()
    assert row["date"] == date(2024, 1, 15)
    assert row["grid_key"].startswith("2024011523_")


def test_standardize_converts_units_and_names(spark):
    raw = spark.createDataFrame(
        [("ABC123", T0, 41.0, -85.0, 35_000, False, 450.0, 271.5, 1000, "adsb_icao")], RAW_SCHEMA
    )
    row = standardize_adsblol(raw, "2024-01-15").first()
    assert row["icao24"] == "abc123"
    assert row["callsign"] is None
    assert row["baro_altitude_m"] == pytest.approx(10_668.0)
    assert row["velocity_ms"] == pytest.approx(231.5, abs=0.01)
    assert row["heading_deg"] == pytest.approx(271.5)
    assert row["vertical_rate_ms"] == pytest.approx(5.08)
    assert str(row["source_date"]) == "2024-01-15"


def test_standardize_accepts_reduced_files(spark):
    reduced = spark.createDataFrame(
        [("abc123", T0, 41.0, -85.0, 35_000, "adsb_icao")],
        "icao string, timestamp timestamp, latitude double, longitude double, "
        "altitude_ft int, source string",
    )
    row = standardize_adsblol(reduced, "2024-01-15").first()
    assert row["on_ground"] is None and row["velocity_ms"] is None
    assert (
        apply_steps(
            standardize_adsblol(reduced, "2024-01-15"), cleaning_steps(INGEST, 7000)
        ).count()
        == 1
    )


def test_cleaning_funnel_drops_one_row_per_step(spark):
    ok = ("abc123", T0, 41.0, -85.0, 35_000, False, 450.0, 90.0, 0, "adsb_icao")
    rows = [
        ok,
        ("~1a2b3", T0, 41.0, -85.0, 35_000, False, 450.0, 90.0, 0, "tisb"),  # not an ICAO address
        ("abc124", T0, None, -85.0, 35_000, False, 450.0, 90.0, 0, "adsb_icao"),  # no position
        ("abc125", T0, 41.0, -85.0, 35_000, True, 450.0, 90.0, 0, "adsb_icao"),  # on ground
        ("abc126", T0, 41.0, -120.0, 35_000, False, 450.0, 90.0, 0, "adsb_icao"),  # outside box
        ("abc127", T0, 41.0, -85.0, 15_000, False, 300.0, 90.0, 0, "adsb_icao"),  # below cruise
        ("abc128", T0 + timedelta(days=1), 41.0, -85.0, 35_000, False, 450.0, 90.0, 0, "adsb_icao"),
    ]
    std = standardize_adsblol(spark.createDataFrame(rows, RAW_SCHEMA), "2024-01-15")
    steps = cleaning_steps(INGEST, 7000)
    counts = funnel_counts(std, steps)
    assert list(counts.values()) == [7, 6, 5, 4, 3, 2, 1]
    assert [r["icao24"] for r in apply_steps(std, steps).collect()] == ["abc123"]


def test_thin_keeps_earliest_position_per_30s_bin(spark):
    offsets = [0, 10, 29.9, 30, 45, 61]
    df = spark.createDataFrame(
        [("abc123", T0 + timedelta(seconds=s), 41.0, -85.0, 10_000.0) for s in offsets],
        POINTS_SCHEMA,
    ).withColumn("source", F.lit("adsb_icao"))
    # Compare epoch offsets: collected timestamps come back in the machine's local time.
    offset = (F.col("ts").cast("double") - F.lit(T0.timestamp())).alias("s")
    got = sorted(r["s"] for r in thin(df, 30).select(offset).collect())
    assert got == [0, 30, 61]


def _track(icao, start, n, lat=41.0, lon=-89.0, dlon=0.08, alt=10_000.0, step=30):
    return [(icao, start + timedelta(seconds=step * i), lat, lon + dlon * i, alt) for i in range(n)]


def test_segment_splits_on_gap_speed_and_climb(spark):
    a = _track("aaaaaa", T0, 5)  # ~224 m/s, one segment
    gap_start = T0 + timedelta(seconds=4 * 30 + 1801)
    b = _track("aaaaaa", gap_start, 3, lon=-88.0)  # > 30 min later: new segment
    jump = gap_start + timedelta(seconds=90)
    c = _track("aaaaaa", jump, 2, lon=-86.0)  # 1.9 deg (~160 km) in 30 s: new segment
    climb = jump + timedelta(seconds=60)
    d = _track("aaaaaa", climb, 2, lon=-85.92, alt=11_500.0)  # +1,500 m in 30 s: new segment
    other = _track("bbbbbb", T0, 4, lat=42.0)
    df = spark.createDataFrame(a + b + c + d + other, POINTS_SCHEMA)
    rows = segment(df).select("icao24", "flight_id", F.col("ts").cast("long").alias("t")).collect()
    ids = {r["icao24"]: set() for r in rows}
    for r in rows:
        ids[r["icao24"]].add(r["flight_id"])
    starts = [int(x[1].timestamp()) for x in (a[0], b[0], c[0], d[0])]
    assert ids["aaaaaa"] == {f"aaaaaa_{s}" for s in starts}
    assert ids["bbbbbb"] == {f"bbbbbb_{int(T0.timestamp())}"}


def test_segment_keeps_one_id_across_midnight(spark):
    start = datetime(2024, 1, 15, 23, 58, tzinfo=UTC)
    df = spark.createDataFrame(_track("cccccc", start, 8), POINTS_SCHEMA)
    assert segment(df).select("flight_id").distinct().count() == 1


def test_subregion_counts_add_up_and_edge_goes_east(spark):
    west = Box(36.0, 46.0, -100.0, -90.0, include_lon_max=False)
    east = Box(36.0, 46.0, -90.0, -80.0)
    boxes = {"west": west, "east": east, "combined": Box.union(west, east)}
    rows = [
        ("aaaaaa", T0, 41.0, -95.0, 10_000.0),
        ("aaaaaa", T0 + timedelta(seconds=30), 41.0, -90.0, 10_000.0),  # on the shared edge
        ("bbbbbb", T0, 41.0, -85.0, 10_000.0),
    ]
    out = {
        r["subregion"]: r
        for r in subregion_summary(spark.createDataFrame(rows, POINTS_SCHEMA), boxes)
    }
    assert (out["west"]["positions"], out["east"]["positions"], out["combined"]["positions"]) == (
        1,
        2,
        3,
    )
    assert (out["west"]["aircraft"], out["east"]["aircraft"], out["combined"]["aircraft"]) == (
        1,
        2,
        2,
    )
    assert out["combined"]["area_km2"] == pytest.approx(out["west"]["area_km2"] * 2)


def test_build_flights_end_to_end(spark):
    raw_rows = []
    for i in range(12):  # 10 s reports for two minutes, crossing from west into the region
        raw_rows.append(
            (
                "A1B2C3",
                T0 + timedelta(seconds=10 * i),
                41.0,
                -90.1 + 0.03 * i,
                35_000 + 10 * i,
                False,
                440.0,
                90.0,
                300,
                "adsb_icao",
            )
        )
    raw_rows.append(
        ("A1B2C3", T0, 41.0, -90.1, 35_000, False, 440.0, 90.0, 300, "mlat")
    )  # dup time
    std = standardize_adsblol(spark.createDataFrame(raw_rows, RAW_SCHEMA), "2024-01-15")
    out = build_flights(std, region=REGION, ingest_box=INGEST, min_altitude_m=7000)
    assert tuple(out.columns) == FLIGHTS_COLUMNS
    rows = out.orderBy("ts").collect()
    # 12 reports -> four 30 s bins kept at +0/+30/+60/+90 s; the first two (lon -90.10 and
    # -90.01) lie west of the 90W region edge, so the segment starts at +60 s.
    assert len(rows) == 2
    assert {r["flight_id"] for r in rows} == {f"a1b2c3_{int(T0.timestamp()) + 60}"}
    for r in rows:
        assert r["grid_key"] == grid.grid_key(
            datetime(2024, 1, 15, 12, tzinfo=UTC), r["lat"], r["lon"], r["baro_altitude_m"]
        )
        assert r["date"] == date(2024, 1, 15) and r["level_hpa"] in grid.DEFAULT_LEVELS_HPA


def test_source_url_is_pinned():
    url = adsblol.source_url(date(2024, 1, 15))
    assert adsblol.DEFAULT_REVISION in url
    assert url.endswith("/data/core/year=2024/date=2024-01-15/adsb_core.parquet")
