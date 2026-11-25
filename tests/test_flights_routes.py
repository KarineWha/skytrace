"""Tests for BTS route matching (skytrace.flights.routes). Spark parts need Java."""

import zipfile
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("airportsdata")

import pandas as pd
from pyspark.sql import functions as F

from skytrace.flights.routes import (
    BTS_COLUMNS,
    BTS_FLIGHT_COLUMNS,
    ROUTE_COLUMNS,
    airport_pairs,
    bts_frame,
    bts_months,
    default_inputs,
    link_routes,
    match_summary,
    prepare_bts,
    read_bts,
    registrations,
    segment_times,
)

UTC = timezone.utc
REGS = pd.DataFrame(
    {"icao24": ["a1b2c3", "abc005"], "registration": ["N123AA", "N555EE"]}, dtype="string"
)


def utc(*args) -> pd.Timestamp:
    return pd.Timestamp(datetime(*args, tzinfo=UTC))


def bts_row(**kw) -> dict:
    row = {
        "FlightDate": "2024-01-15",
        "CRSDepTime": 930,
        "Tail_Number": "N123AA",
        "Reporting_Airline": "AA",
        "Flight_Number_Reporting_Airline": 100,
        "Origin": "ORD",
        "Dest": "LGA",
        "DepDelay": 10.0,
        "ActualElapsedTime": 120.0,
        "TaxiOut": 15.0,
        "TaxiIn": 5.0,
        "Cancelled": 0.0,
        "Diverted": 0.0,
    }
    return {**row, **kw}


def test_bts_months_start_a_day_early():
    assert bts_months(date(2024, 1, 15), date(2024, 1, 22)) == [(2024, 1)]
    assert bts_months(date(2024, 2, 1), date(2024, 2, 3)) == [(2024, 1), (2024, 2)]
    archives, registry = default_inputs([date(2024, 1, 15), date(2024, 1, 21)], Path("raw"))
    assert [a.name for a in archives] == [
        "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2024_1.zip"
    ]
    assert registry == Path("raw/opensky/aircraftDatabase-2024-01.csv")


def test_registrations_keep_only_one_to_one_pairs(tmp_path):
    csv = tmp_path / "registry.csv"
    csv.write_text(
        "icao24,registration,typecode\n"
        "A1B2C3 ,n123aa ,B738\n"  # normalised to a1b2c3 / N123AA
        "a1b2c3,N123AA,B738\n"  # same pair again
        "abc001,N777XX,A320\n"  # tail number shared by two addresses
        "abc002,N777XX,A320\n"
        "abc003,N888YY,A320\n"  # address with two tail numbers
        "abc003,N888YZ,A320\n"
        "abc004,,A320\n"  # no tail number
        "ffffff,N999ZZ,A320\n"  # not observed
        "abc005,N555EE,E75L\n"
    )
    observed = {"a1b2c3", "abc001", "abc002", "abc003", "abc004", "abc005"}
    got = registrations(observed, str(csv))
    assert sorted(map(tuple, got.astype(str).to_numpy().tolist())) == [
        ("a1b2c3", "N123AA"),
        ("abc005", "N555EE"),
    ]


def test_read_bts_takes_needed_columns_from_zip(tmp_path):
    archive = tmp_path / "bts.zip"
    frame = pd.DataFrame([{**bts_row(), "Year": 2024}])
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("readme.html", "<html></html>")
        z.writestr("On_Time_2024_1.csv", frame.to_csv(index=False))
    assert list(read_bts(archive).columns) == BTS_COLUMNS


def test_prepare_bts_times_and_filters():
    raw = pd.DataFrame(
        [
            bts_row(Tail_Number=" n123aa"),  # kept; tail number normalised
            bts_row(Cancelled=1.0),
            bts_row(Diverted=1.0),
            bts_row(Tail_Number="N999ZZ"),  # aircraft not observed
            bts_row(Origin="1AB"),  # no time zone known
            bts_row(FlightDate="2024-02-20"),  # outside the window
            bts_row(DepDelay=None),  # incomplete record
            # 22:00 Pacific on Jan 14 is 06:00 UTC Jan 15: inside the window
            bts_row(
                FlightDate="2024-01-14",
                CRSDepTime=2200,
                Tail_Number="N555EE",
                Reporting_Airline="UA",
                Flight_Number_Reporting_Airline=7,
                Origin="LAX",
                Dest="ORD",
                DepDelay=0.0,
                TaxiOut=10.0,
                ActualElapsedTime=240.0,
                TaxiIn=8.0,
            ),
        ]
    )
    got = prepare_bts(raw, REGS, date(2024, 1, 15), date(2024, 1, 22))
    assert list(got.columns) == list(BTS_FLIGHT_COLUMNS)
    rows = got.set_index("airline")
    assert len(got) == 2
    # ORD 09:30 CST = 15:30 UTC; +10 min delay +15 taxi-out; +120 gate-to-gate -5 taxi-in
    assert rows.loc["AA", "wheels_off"] == utc(2024, 1, 15, 15, 55)
    assert rows.loc["AA", "wheels_on"] == utc(2024, 1, 15, 17, 35)
    assert rows.loc["AA", "icao24"] == "a1b2c3"
    assert rows.loc["UA", "wheels_off"] == utc(2024, 1, 15, 6, 10)
    assert rows.loc["UA", "wheels_on"] == utc(2024, 1, 15, 9, 52)
    assert rows.loc["UA", "flight_number"] == 7


def test_prepare_bts_skips_the_missing_daylight_saving_hour():
    raw = pd.DataFrame(
        [
            bts_row(FlightDate="2024-03-10", CRSDepTime=230),  # 02:30 does not exist in Chicago
            bts_row(FlightDate="2024-03-10", CRSDepTime=330, Flight_Number_Reporting_Airline=2),
        ]
    )
    got = prepare_bts(raw, REGS, date(2024, 3, 9), date(2024, 3, 12))
    assert got.flight_number.tolist() == [2]
    assert got.wheels_off.iloc[0] == utc(2024, 3, 10, 8, 55)  # 03:30 CDT = 08:30 UTC


def test_link_routes_needs_exactly_one_covering_flight(spark):
    bts = pd.DataFrame(
        [
            ("a1b2c3", "ORD", "LGA", "AA", 100, utc(2024, 1, 15, 15, 55), utc(2024, 1, 15, 17, 35)),
            ("abc005", "DEN", "BOS", "UA", 1, utc(2024, 1, 15, 10, 0), utc(2024, 1, 15, 12, 0)),
            ("abc005", "DEN", "BOS", "UA", 2, utc(2024, 1, 15, 10, 30), utc(2024, 1, 15, 12, 30)),
        ],
        columns=list(BTS_FLIGHT_COLUMNS),
    )
    t = lambda h, m: datetime(2024, 1, 15, h, m, tzinfo=UTC)
    positions = spark.createDataFrame(
        [
            ("covered", "a1b2c3", t(16, 0)),
            ("covered", "a1b2c3", t(17, 0)),
            ("starts_early", "a1b2c3", t(15, 50)),
            ("starts_early", "a1b2c3", t(16, 30)),
            ("two_flights", "abc005", t(10, 45)),
            ("two_flights", "abc005", t(11, 30)),
            ("other_plane", "ffffff", t(16, 0)),
        ],
        "flight_id string, icao24 string, ts timestamp",
    )
    segments = segment_times(positions)
    routes = link_routes(segments, bts_frame(spark, bts))
    assert routes.columns == list(ROUTE_COLUMNS)
    rows = {
        r["flight_id"]: r
        for r in routes.withColumn("off_s", F.col("wheels_off").cast("long"))
        .withColumn("first_s", F.col("first_ts").cast("long"))
        .collect()
    }
    covered = rows["covered"]
    assert (covered.candidates, covered.origin, covered.destination) == (1, "ORD", "LGA")
    assert (covered.airline, covered.flight_number) == ("AA", 100)
    assert covered.off_s == int(t(15, 55).timestamp())
    assert covered.first_s == int(t(16, 0).timestamp())
    assert rows["starts_early"].candidates == 0
    assert rows["two_flights"].candidates == 2
    assert rows["two_flights"].origin is None
    assert rows["other_plane"].candidates == 0
    assert match_summary(routes) == {"segments": 4, "matched": 1, "ambiguous": 1, "not_in_bts": 2}
    assert [tuple(r) for r in airport_pairs(routes).collect()] == [("ORD", "LGA", 1, 1)]
