"""Which cruise sections go to CoCiP (pure pandas, no pycontrails needed)."""

import pandas as pd
import pytest

from skytrace.modeling.cocip import eligible_window, select_sections

T0 = pd.Timestamp("2024-01-15 12:00", tz="UTC")


def _track(fid, start, minutes, altitude=35000, pcr=1, step_s=30, gap_after=None):
    rows, t = [], start
    for i in range(int(minutes * 60 / step_s) + 1):
        rows.append(
            {
                "flight_id": fid,
                "ts": t,
                "lon": -85 + i * 0.01,
                "lat": 40.0,
                "altitude_ft": altitude,
                "pcr_0": pcr,
            }
        )
        t += pd.Timedelta(seconds=step_s)
        if gap_after is not None and i == gap_after:
            t += pd.Timedelta(minutes=10)
    return rows


def _screening(waypoints):
    g = pd.DataFrame(waypoints).groupby("flight_id").ts
    out = pd.concat([g.min().rename("first_utc"), g.max().rename("last_utc")], axis=1)
    return out.reset_index().assign(pcr_seconds=600.0)


def test_eligible_window_leaves_room_for_contrail_lifetime():
    rad = pd.date_range("2024-01-15 00:30", "2024-01-21 22:30", freq="h")
    start, end = eligible_window(rad.values, 12)
    assert start == pd.Timestamp("2024-01-15 00:30", tz="UTC")
    assert end == pd.Timestamp("2024-01-21 10:30", tz="UTC")


def test_select_sections_rules():
    rows = (
        _track("steady_long", T0, 30)
        + _track("too_short", T0, 5)
        + _track("too_low", T0, 30, altitude=26000)
        + _track("never_pcr", T0, 30, pcr=0)
        + _track("next_day", T0 + pd.Timedelta(days=1), 20)
        + _track("gappy", T0, 30, gap_after=10)  # splits into 5 min + 25 min sections
    )
    wp = pd.DataFrame(rows)
    window = (T0 - pd.Timedelta(days=1), T0 + pd.Timedelta(days=3))
    got = select_sections(_screening(rows), wp, window=window, limit=0)
    ids = [fid for fid, _ in got]
    assert set(ids) == {"steady_long", "next_day", "gappy"}
    gappy = dict(got)["gappy"]
    assert len(gappy) == 50  # only the long piece after the gap
    # limit spreads across days: the best section of each day comes first
    first_two = [fid for fid, _ in select_sections(_screening(rows), wp, window=window, limit=2)]
    assert set(first_two) == {"steady_long", "next_day"}


def test_select_sections_respects_window():
    rows = _track("late", T0, 30)
    window = (T0 - pd.Timedelta(days=1), T0 + pd.Timedelta(minutes=10))
    assert select_sections(_screening(rows), pd.DataFrame(rows), window=window, limit=0) == []


@pytest.mark.parametrize("limit", [0, 1])
def test_select_sections_empty_input(limit):
    empty = pd.DataFrame(columns=["flight_id", "first_utc", "last_utc", "pcr_seconds"])
    wp = pd.DataFrame(columns=["flight_id", "ts", "lon", "lat", "altitude_ft", "pcr_0"])
    assert select_sections(empty, wp, window=(T0, T0), limit=limit) == []
