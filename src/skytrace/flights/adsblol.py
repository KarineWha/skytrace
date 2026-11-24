"""Download ADSB.lol daily ADS-B files.

Source: the `juliangehring/adsb-core` mirror of the ADSB.lol global history on
Hugging Face, one Parquet file per UTC day (about 360-430 MB, ~35 million
global rows). The revision is pinned so every teammate downloads the same bytes.

Usage:
    python -m skytrace.flights.adsblol --days 2024-01-15 2024-01-16 --dest data/raw/adsblol
    python -m skytrace.flights.adsblol --config configs/project.yaml   # all sampled_days
"""

from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path

URL_TEMPLATE = (
    "https://huggingface.co/datasets/juliangehring/adsb-core/resolve/{revision}"
    "/data/core/year={year}/date={day}/adsb_core.parquet"
)
DEFAULT_REVISION = "f8a8fa6d6a3a7f86e519efa78864abfcead64222"


def source_url(day: date, revision: str = DEFAULT_REVISION) -> str:
    return URL_TEMPLATE.format(revision=revision, year=day.year, day=day.isoformat())


def download_day(
    day: date, dest_dir: Path, revision: str = DEFAULT_REVISION, timeout: float = 150.0
) -> Path:
    """Fetch one day to `<dest_dir>/<YYYY-MM-DD>.parquet`. Skips files already present.

    Writes to a `.part` file first and only renames it once the Parquet footer
    reads cleanly, so an interrupted download never looks complete.
    """
    import pyarrow.parquet as pq
    import requests

    dest_dir.mkdir(parents=True, exist_ok=True)
    path = dest_dir / f"{day.isoformat()}.parquet"
    if path.exists():
        return path
    part = path.with_suffix(".part")
    with requests.get(source_url(day, revision), stream=True, timeout=timeout) as r:
        r.raise_for_status()
        with part.open("wb") as f:
            for chunk in r.iter_content(1024**2):
                f.write(chunk)
    pq.ParquetFile(part)  # raises if the file is truncated
    part.replace(path)
    return path


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--days", nargs="*", type=date.fromisoformat, default=[])
    p.add_argument("--config", type=Path, help="Use time.sampled_days from this YAML file")
    p.add_argument("--dest", type=Path, default=Path("data/raw/adsblol"))
    p.add_argument("--revision", default=None)
    a = p.parse_args(argv)
    days = list(a.days)
    revision = a.revision
    if a.config:
        import yaml

        cfg = yaml.safe_load(a.config.read_text())
        days += [date.fromisoformat(str(d)) for d in cfg["time"]["sampled_days"]]
        revision = revision or cfg["flights"].get("source_revision")
    if not days:
        p.error("give --days or --config")
    for day in sorted(set(days)):
        print(download_day(day, a.dest, revision or DEFAULT_REVISION), flush=True)


if __name__ == "__main__":
    main()
