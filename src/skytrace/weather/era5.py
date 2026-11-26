"""ERA5 for the study window, read from Google's public ARCO-ERA5 Zarr store.

Each field is fetched one chunk at a time over HTTPS (no account) and cropped to the
padded study domain. Writes, per valid time, small NetCDF files that the rest of
the pipeline reads:

- `met-YYYYMMDDHH.nc`: temperature, humidity, geopotential, wind, vertical velocity and
  cloud ice on the configured pressure levels, every `met_every_hours` plus the
  study's last hour.
- `rad-YYYYMMDDHH.nc`: hourly top-of-atmosphere net shortwave and outgoing longwave
  radiation for CoCiP, as mean W/m² over the hour ending at the file time (stored
  with a valid time 30 minutes earlier).

A pressure-level chunk is one global hour of all 37 levels, so a full week is a large
download (several GB) even though the cropped files total about 175 MB.

Usage:
    python -m skytrace.weather.era5 --config configs/project.yaml   # to data/raw/era5
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

MET_FIELDS = {
    "temperature": "air_temperature",
    "specific_humidity": "specific_humidity",
    "geopotential": "geopotential",
    "vertical_velocity": "lagrangian_tendency_of_air_pressure",
    "u_component_of_wind": "eastward_wind",
    "v_component_of_wind": "northward_wind",
    "specific_cloud_ice_water_content": "specific_cloud_ice_water_content",
}
RAD_FIELDS = {
    "top_net_solar_radiation": "toa_net_downward_shortwave_flux",
    "top_net_thermal_radiation": "toa_outgoing_longwave_flux",
}
ERA5_EPOCH = datetime(1900, 1, 1)


@dataclass(frozen=True)
class Era5Request:
    """Which hours, levels and area to fetch."""

    start: datetime  # 00 UTC of the first study day
    hours: int  # length of the study window
    levels: tuple[int, ...]
    every: int
    domain: Mapping[str, float] = field(hash=False)
    store: str = ""

    @classmethod
    def from_config(cls, cfg: Mapping, days: Sequence) -> Era5Request:
        w = cfg["weather"]
        first = min(days)
        return cls(
            start=datetime(first.year, first.month, first.day),
            hours=24 * len(days),
            levels=tuple(int(x) for x in w["met_levels_hpa"]),
            every=int(w["met_every_hours"]),
            domain=dict(w["domain"]),
            store=w["store"],
        )

    def met_hours(self) -> list[int]:
        hours = list(range(0, self.hours, self.every))
        return hours if hours[-1] == self.hours - 1 else [*hours, self.hours - 1]

    def rad_hours(self) -> list[int]:
        return list(range(1, self.hours))

    def stamp(self, hour: int) -> datetime:
        return self.start + timedelta(hours=hour)


def file_name(kind: str, stamp: datetime) -> str:
    return f"{kind}-{stamp:%Y%m%d%H}.nc"


def expected_files(request: Era5Request, kind: str, day=None) -> list[str]:
    """File names the request produces, optionally only those stamped on one UTC day."""
    hours = request.met_hours() if kind == "met" else request.rad_hours()
    stamps = [request.stamp(h) for h in hours]
    return [file_name(kind, s) for s in stamps if day is None or s.date() == day]


def _get(url: str, attempts: int = 5) -> bytes:
    import requests

    for attempt in range(attempts):
        try:
            r = requests.get(url, timeout=120)
            r.raise_for_status()
            return r.content
        except requests.RequestException:
            if attempt == attempts - 1:
                raise
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


def _chunk(args) -> None:
    from numcodecs import Blosc

    request, hour, name, meta, indices, cache = args
    path = cache / f"{name}-{hour}.npy"
    if path.exists():
        return
    stamp = request.stamp(hour)
    index = int((stamp - ERA5_EPOCH).total_seconds() // 3600)
    shape = meta[name + "/.zarray"]["chunks"]
    key = ".".join([str(index)] + ["0"] * (len(shape) - 1))
    raw = Blosc().decode(_get(f"{request.store}/{name}/{key}"))
    array = np.frombuffer(raw, dtype=meta[name + "/.zarray"]["dtype"]).reshape(shape)[0]
    lat, lon, lev = indices
    take = array[np.ix_(lev, lat, lon)] if name in MET_FIELDS else array[np.ix_(lat, lon)]
    if name in RAD_FIELDS:
        # Hourly accumulations (J/m²) ending at the valid time -> mean W/m²;
        # ERA5 stores outgoing longwave as a negative net flux.
        take = take / (3600 if name == "top_net_solar_radiation" else -3600)
    tmp = path.with_suffix(".part")
    with tmp.open("wb") as f:
        np.save(f, take.astype("float32"))
    tmp.replace(path)


def fetch(request: Era5Request, dest: Path, cache: Path, workers: int = 5) -> list[Path]:
    """Download the request into `dest`, using `cache` for per-chunk crops (resumable)."""
    import xarray as xr
    from numcodecs import Blosc

    dest.mkdir(parents=True, exist_ok=True)
    cache.mkdir(parents=True, exist_ok=True)
    meta = json.loads(_get(f"{request.store}/.zmetadata"))["metadata"]

    def coord(name: str) -> np.ndarray:
        raw = Blosc().decode(_get(f"{request.store}/{name}/0"))
        return np.frombuffer(raw, dtype=meta[name + "/.zarray"]["dtype"])

    latitude, longitude, level = map(coord, ["latitude", "longitude", "level"])
    d = request.domain
    # The store runs north to south and 0-360 east; keep the crop south to north.
    lat = np.flatnonzero((latitude >= d["lat_min"]) & (latitude <= d["lat_max"]))[::-1]
    lon = np.flatnonzero((longitude >= d["lon_min"] % 360) & (longitude <= d["lon_max"] % 360))
    lev = np.array([np.flatnonzero(level == n)[0] for n in request.levels])
    indices = (lat, lon, lev)
    tasks = [(request, h, n, meta, indices, cache) for h in request.met_hours() for n in MET_FIELDS]
    tasks += [
        (request, h, n, meta, indices, cache) for h in request.rad_hours() for n in RAD_FIELDS
    ]
    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(_chunk, tasks))

    written = []
    lons = np.where(longitude[lon] > 180, longitude[lon] - 360, longitude[lon])
    for fields, kind, hours in [
        (MET_FIELDS, "met", request.met_hours()),
        (RAD_FIELDS, "rad", request.rad_hours()),
    ]:
        for h in hours:
            stamp = request.stamp(h)
            coords = {"latitude": latitude[lat], "longitude": lons}
            dims = ["latitude", "longitude"]
            if kind == "met":
                coords["level"] = list(request.levels)
                dims = ["level", *dims]
            data = {v: (dims, np.load(cache / f"{k}-{h}.npy")) for k, v in fields.items()}
            valid = stamp if kind == "met" else stamp - timedelta(minutes=30)
            ds = xr.Dataset(data, coords=coords).expand_dims(time=[np.datetime64(valid)])
            ds.attrs.update(provider="ECMWF", dataset="ERA5", product="reanalysis")
            path = dest / file_name(kind, stamp)
            ds.to_netcdf(path, engine="scipy")
            written.append(path)
    return written


def load_cube(directory: Path, names: Sequence[str]):
    """Concatenate the given met- or rad- files along time; all must exist."""
    import xarray as xr

    missing = [n for n in names if not (directory / n).exists()]
    if missing:
        raise FileNotFoundError(
            f"{len(missing)} ERA5 files missing from {directory}, e.g. {missing[0]}; "
            "run python -m skytrace.weather.era5"
        )
    return xr.concat([xr.load_dataset(directory / n, engine="scipy") for n in names], dim="time")


def main(argv: list[str] | None = None) -> None:
    from skytrace.config import data_paths, load_config, study_days

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--dest", type=Path, help="default: <raw>/era5")
    p.add_argument("--cache", type=Path, help="per-chunk crops; default: <interim>/era5_chunks")
    p.add_argument("--workers", type=int, default=5)
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    paths = data_paths(cfg)
    request = Era5Request.from_config(cfg, study_days(cfg))
    dest = a.dest or paths.era5
    have = {p.name for p in dest.glob("*.nc")} if dest.exists() else set()
    wanted = set(expected_files(request, "met")) | set(expected_files(request, "rad"))
    if wanted <= have:
        print(f"all {len(wanted)} ERA5 files already in {dest}")
        return
    files = fetch(request, dest, a.cache or paths.interim / "era5_chunks", a.workers)
    print(f"{len(files)} ERA5 files -> {dest}")


if __name__ == "__main__":
    main()
