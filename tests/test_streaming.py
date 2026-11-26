"""Streaming producers and rebuilding flights from a stream sink."""

from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pytest

from skytrace.flights.transform import Box
from skytrace.streaming.feeds import CONTRACT, opensky_rows, publish

REGION = Box(36.0, 46.0, -90.0, -80.0)


def test_opensky_rows_keep_recent_airborne_cruise_positions_in_the_box():
    now = 1_705_320_000
    state = lambda icao, pos_t, lon, lat, alt, ground=False: [
        icao,
        "",
        "US",
        pos_t,
        now,
        lon,
        lat,
        alt,
        ground,
    ]
    payload = {
        "time": now,
        "states": [
            state("a1b2c3", now - 5, -85.0, 40.0, 10000.0),  # kept
            state("a1b2c4", now - 60, -85.0, 40.0, 10000.0),  # stale
            state("a1b2c5", now - 5, -85.0, 40.0, 5000.0),  # too low
            state("a1b2c6", now - 5, -95.0, 40.0, 10000.0),  # outside
            state("a1b2c7", now - 5, -85.0, 40.0, 10000.0, ground=True),
            state("a1b2c8", None, -85.0, 40.0, 10000.0),  # no position time
        ],
    }
    rows = opensky_rows(payload, REGION, 7000)
    assert [r["icao"] for r in rows] == ["a1b2c3"]
    assert rows[0]["altitude_ft"] == round(10000 / 0.3048)
    assert rows[0]["timestamp"] == datetime.fromtimestamp(now - 5, timezone.utc)


def test_publish_is_atomic_and_never_overwrites(tmp_path):
    t = datetime(2024, 1, 15, tzinfo=timezone.utc)
    table = pa.Table.from_pylist(
        [
            {
                "icao": "a1b2c3",
                "timestamp": t,
                "latitude": 40.0,
                "longitude": -85.0,
                "altitude_ft": 35000,
                "source": "x",
            }
        ],
        schema=CONTRACT,
    )
    assert publish(table, tmp_path, "one.parquet") is True
    assert publish(table, tmp_path, "one.parquet") is False
    assert sorted(p.name for p in tmp_path.iterdir()) == ["one.parquet"]


def test_waypoints_from_stream_dedupes_and_segments(spark):
    from skytrace.streaming.query import waypoints_from_stream

    t0 = datetime(2024, 1, 15, 12, 0, tzinfo=timezone.utc)
    t = lambda s: t0 + timedelta(seconds=s)
    rows = [
        ("A1B2C3", t(0), 40.0, -85.0, 35000, "adsb", 1, 220.0, 1.1),
        ("A1B2C3", t(0), 40.0, -85.0, 35000, "adsb", 1, 220.0, 1.1),  # delivered twice
        ("A1B2C3", t(10), 40.01, -85.0, 35000, "adsb", 1, 220.0, 1.1),  # same 30 s bin
        ("A1B2C3", t(30), 40.02, -85.0, 35000, "adsb", 0, 221.0, 0.9),
        ("A1B2C3", t(3600), 41.0, -84.0, 35000, "adsb", 0, 221.0, 0.9),  # after a gap: new flight
    ]
    df = spark.createDataFrame(
        rows,
        "icao string, timestamp timestamp, latitude double, longitude double, altitude_ft int, "
        "source string, pcr_0 tinyint, temperature_k double, rhi double",
    )
    out = waypoints_from_stream(df).orderBy("ts").collect()
    assert len(out) == 3
    start = int(t0.timestamp())
    assert [r.flight_id for r in out] == [f"a1b2c3_{start}"] * 2 + [f"a1b2c3_{start + 3600}"]
    assert out[0].grid_key.startswith("2024011512_") and out[0].hour_utc == 12
    assert out[0].baro_altitude_m == pytest.approx(35000 * 0.3048)
