"""Daily weather slabs: the small arrays each Spark worker interpolates from.

A slab holds temperature and specific humidity for one UTC day over the flight area,
on every ERA5 time from that day's 00 UTC through the next day's 00 UTC (so the
last hours can still be interpolated), every pressure level and the 0.25° grid. Workers
load a slab once per day and interpolate linearly in time, pressure, latitude and
longitude. Positions outside the slab get no value rather than a guess.

Usage:
    python -m skytrace.weather.slabs --config configs/project.yaml
"""

from __future__ import annotations

import argparse
import io
from collections.abc import Sequence
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path

import numpy as np

FIELDS = ("air_temperature", "specific_humidity")


def build_daily_slabs(
    era5_dir: Path,
    out_dir: Path,
    lat_range: tuple[float, float],
    lon_range: tuple[float, float],
    fields: Sequence[str] = FIELDS,
) -> list[Path]:
    """Write `<out_dir>/<YYYY-MM-DD>.npz` for every day that has met-*.nc files."""
    import xarray as xr

    files = sorted(era5_dir.glob("met-*.nc"))
    if not files:
        raise FileNotFoundError(f"no met-*.nc files in {era5_dir}")
    out_dir.mkdir(parents=True, exist_ok=True)
    times = [datetime.strptime(f.stem[4:], "%Y%m%d%H") for f in files]
    written = []
    for day in sorted({t.replace(hour=0) for t in times}):
        frames = []
        for f, t in zip(files, times, strict=True):
            if day <= t <= day + timedelta(days=1):
                with xr.open_dataset(f, engine="scipy") as ds:
                    box = ds[list(fields)].sel(
                        latitude=slice(*lat_range), longitude=slice(*lon_range)
                    )
                    frames.append(box.load())
        met = xr.concat(frames, dim="time")
        seconds = (met.time.values - np.datetime64(day)) / np.timedelta64(1, "s")
        target = out_dir / f"{day:%Y-%m-%d}.npz"
        tmp = target.with_suffix(".tmp")
        with tmp.open("wb") as out:
            np.savez(
                out,
                seconds=seconds,
                **{k: met[k].values for k in ["latitude", "longitude", "level", *fields]},
            )
        tmp.replace(target)
        written.append(target)
    return written


def load_day(root: str, day: str):
    """(temperature, humidity) interpolators for one day's slab.

    `root` is a local folder or any URI pyarrow can open (hdfs://...). On a cluster,
    `sparkfiles://<name>` reads a slab archive shipped with `spark-submit --archives`.
    Each interpolator takes rows of (seconds since 00 UTC, pressure hPa, lat, lon).
    """
    from pyarrow import fs
    from scipy.interpolate import RegularGridInterpolator

    if root.startswith("sparkfiles://"):
        from pyspark import SparkFiles

        root = SparkFiles.get(root.removeprefix("sparkfiles://"))
    uri = root.rstrip("/") + "/" + day + ".npz"
    if "://" not in uri:
        uri = Path(uri).resolve().as_uri()
    filesystem, path = fs.FileSystem.from_uri(uri)
    with filesystem.open_input_file(path) as stream, np.load(io.BytesIO(stream.read())) as slab:
        grid = tuple(slab[k] for k in ["seconds", "level", "latitude", "longitude"])
        return tuple(
            RegularGridInterpolator(grid, slab[k], bounds_error=False, fill_value=np.nan)
            for k in FIELDS
        )


# A worker keeps at most two days: a batch can straddle midnight.
cached_day = lru_cache(maxsize=2)(load_day)


def main(argv: list[str] | None = None) -> None:
    from skytrace.config import data_paths, load_config
    from skytrace.flights.transform import boxes_from_config

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--config", type=Path)
    p.add_argument("--era5", type=Path, help="default: <raw>/era5")
    p.add_argument("--out", type=Path, help="default: <interim>/weather_slabs")
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    paths = data_paths(cfg)
    _, _, ingest = boxes_from_config(cfg)
    written = build_daily_slabs(
        a.era5 or paths.era5,
        a.out or paths.weather_slabs,
        (ingest.lat_min, ingest.lat_max),
        (ingest.lon_min, ingest.lon_max),
    )
    print(f"{len(written)} daily slabs -> {a.out or paths.weather_slabs}")


if __name__ == "__main__":
    main()
