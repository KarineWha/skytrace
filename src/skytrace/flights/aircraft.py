"""Aircraft type and registration lookup from the OpenSky aircraft database.

The OpenSky weekly state vectors are no longer downloadable, but the monthly
aircraft-database snapshots still are. Person 3 needs the ICAO type code for
CoCiP / Poll-Schumann; route attribution needs the registration.

Only addresses seen in the `flights` table are kept. An address that maps to
more than one type or registration is left out rather than guessed.

Usage:
    python -m skytrace.flights.aircraft --flights data/processed/flights \
        --out data/processed/aircraft_types.csv
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

REGISTRY_URL = "https://s3.opensky-network.org/data-samples/metadata/aircraftDatabase-{month}.csv"


def read_registry(icao24s: set[str], registry: str, columns: list[str]) -> pd.DataFrame:
    """Rows of the OpenSky aircraft database (path or URL) for the given addresses."""
    frames = []
    for chunk in pd.read_csv(registry, usecols=columns, dtype="string", chunksize=100_000):
        chunk["icao24"] = chunk.icao24.str.strip().str.lower()
        frames.append(chunk[chunk.icao24.isin(icao24s)])
    return pd.concat(frames, ignore_index=True)


def build_aircraft_types(icao24s: set[str], registry: str) -> pd.DataFrame:
    data = read_registry(icao24s, registry, ["icao24", "registration", "typecode"])
    data = data.dropna(subset=["typecode"]).drop_duplicates()
    data["typecode"] = data.typecode.str.strip().str.upper()
    data = data[data.typecode.str.fullmatch(r"[A-Z0-9]{2,4}")]
    data = data[~data.duplicated("icao24", keep=False)]
    return data.sort_values("icao24").reset_index(drop=True)


def main(argv: list[str] | None = None) -> None:
    import pyarrow.dataset as ds

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--flights", type=Path, required=True, help="flights Parquet directory")
    p.add_argument("--month", default="2024-01", help="registry snapshot month, YYYY-MM")
    p.add_argument("--registry", help="local CSV path or URL; overrides --month")
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args(argv)
    ids = ds.dataset(a.flights, format="parquet", partitioning="hive").to_table(columns=["icao24"])
    icao24s = set(ids.column("icao24").unique().to_pylist())
    table = build_aircraft_types(icao24s, a.registry or REGISTRY_URL.format(month=a.month))
    a.out.parent.mkdir(parents=True, exist_ok=True)
    table.to_csv(a.out, index=False)
    print(f"{len(table):,} of {len(icao24s):,} aircraft typed -> {a.out}")


if __name__ == "__main__":
    main()
