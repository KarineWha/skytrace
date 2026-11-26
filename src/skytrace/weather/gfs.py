"""Daily weather slab from the NOAA GFS forecast, for screening live positions.

ERA5 arrives days late, so live screening uses the 0.25° GFS forecast instead: the
cycle 6 hours before the event day, at 0, 6, 12, 18 and 24 hours into the day. Only
the temperature and specific-humidity messages on the cruise pressure levels are
downloaded (byte ranges from the GRIB index on NOAA's public S3 bucket). The slab has
the same layout as an ERA5 slab (`skytrace.weather.slabs`). Keep forecast and
reanalysis results in separate folders: they are different experiments.

    python -m skytrace.weather.gfs --day 2026-11-26 --cycle 2026112518 --weather data/interim/stream/live/weather
"""

from __future__ import annotations

import argparse
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time
from itertools import pairwise
from pathlib import Path

import numpy as np

from skytrace.flights.transform import Box

LEVELS = (150, 175, 200, 225, 250, 300, 350, 400, 450)
GRID_RES = 0.25


def _url(cycle: datetime, lead: int) -> str:
    return (
        f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/"
        f"gfs.t{cycle:%H}z.pgrb2.0p25.f{lead:03}"
    )


def _window(box: Box) -> tuple[slice, slice]:
    """Rows and columns of the global 721x1440 GFS grid (90N..90S, 0..359.75E) for the box."""
    rows = slice(round((90 - box.lat_max) / GRID_RES), round((90 - box.lat_min) / GRID_RES) + 1)
    cols = slice(round((box.lon_min % 360) / GRID_RES), round((box.lon_max % 360) / GRID_RES) + 1)
    return rows, cols


def snapshot(cycle: datetime, lead: int, box: Box, levels=LEVELS):
    import eccodes as ec
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    base = _url(cycle, lead)
    rows, cols = _window(box)
    with requests.Session() as s:
        retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])
        s.mount("https://", HTTPAdapter(max_retries=retry))
        idx = s.get(base + ".idx", timeout=30)
        idx.raise_for_status()
        lines = [x.split(":") for x in idx.text.splitlines()]
        fields = {}
        for row, nxt in pairwise(lines):
            name, layer = row[3:5]
            if name not in ("TMP", "SPFH") or not layer.endswith(" mb"):
                continue
            level = float(layer.split()[0])
            if level not in levels:
                continue
            a, b = int(row[1]), int(nxt[1])
            response = s.get(base, headers={"Range": f"bytes={a}-{b - 1}"}, timeout=90)
            response.raise_for_status()
            if response.status_code != 206 or len(response.content) != b - a:
                raise OSError("incomplete GFS field")
            msg = ec.codes_new_from_message(response.content)
            try:
                if (ec.codes_get(msg, "Ni"), ec.codes_get(msg, "Nj")) != (1440, 721):
                    raise ValueError("unexpected GFS grid")
                # North to south in the file; flip to south to north like the ERA5 slabs.
                values = ec.codes_get_values(msg).reshape(721, 1440)[rows, cols][::-1]
                fields[name, level] = values.astype("float32")
            finally:
                ec.codes_release(msg)
    found = sorted(p for k, p in fields if k == "TMP" and ("SPFH", p) in fields)
    if len(found) < 7:
        raise ValueError("too few cruise pressure levels in the GFS forecast")
    return found, [np.stack([fields[k, p] for p in found]) for k in ("TMP", "SPFH")]


def build_day(day: date, cycle: datetime, dest: Path, box: Box) -> Path:
    """Write `<dest>/<day>.npz`; refuses to overwrite (pin one forecast per folder)."""
    start = int((datetime.combine(day, time()) - cycle).total_seconds() / 3600)
    if cycle.hour % 6 or not 0 <= start <= 96:
        raise ValueError("use a 00/06/12/18 UTC cycle before the day starts, within four days")
    dest.mkdir(parents=True, exist_ok=True)
    out = dest / f"{day}.npz"
    if out.exists():
        raise FileExistsError(f"{out} exists; use a new folder for another forecast version")
    hours = [0, 6, 12, 18, 24]
    with ThreadPoolExecutor(5) as pool:
        results = list(pool.map(lambda h: snapshot(cycle, start + h, box), hours))
    levels = results[0][0]
    if any(lv != levels for lv, _ in results):
        raise ValueError("GFS levels differ between forecast hours")
    rows, cols = _window(box)
    lat = 90 - GRID_RES * np.arange(rows.start, rows.stop)[::-1]
    lon = GRID_RES * np.arange(cols.start, cols.stop)
    lon = np.where(lon > 180, lon - 360, lon)
    tmp = dest / f".{uuid.uuid4().hex}.tmp"
    try:
        with tmp.open("wb") as f:
            np.savez(
                f,
                seconds=np.array(hours) * 3600,
                level=np.array(levels),
                latitude=lat,
                longitude=lon,
                air_temperature=np.stack([x[0] for _, x in results]),
                specific_humidity=np.stack([x[1] for _, x in results]),
                forecast_cycle=cycle.isoformat(),
            )
        os.link(tmp, out)
    finally:
        tmp.unlink(missing_ok=True)
    return out


def main(argv: list[str] | None = None) -> None:
    from skytrace.config import load_config
    from skytrace.flights.transform import boxes_from_config

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--day", type=date.fromisoformat, required=True)
    p.add_argument("--cycle", type=lambda x: datetime.strptime(x, "%Y%m%d%H"), required=True)
    p.add_argument("--weather", type=Path, required=True)
    a = p.parse_args(argv)
    _, _, ingest = boxes_from_config(load_config(a.config))
    print(build_day(a.day, a.cycle, a.weather, ingest))


if __name__ == "__main__":
    main()
