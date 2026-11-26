"""Producers for the streaming inbox: an archive replay and a live OpenSky feed.

Both publish atomically (write a hidden temporary file, then hard-link it to its
final unique name), so the stream never sees a half-written file and never sees the
same name twice.

Replay one archived day into a demo inbox, an hour of positions every two seconds:
    python -m skytrace.streaming.feeds replay --inbox data/interim/stream/demo/inbox --days 1

Live (needs OpenSky API access; set OPENSKY_ACCESS_TOKEN if your account uses OAuth):
    python -m skytrace.streaming.feeds live --inbox data/interim/stream/live/inbox \
        --forecast-dir data/interim/stream/live/weather
"""

from __future__ import annotations

import argparse
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from skytrace.flights.transform import Box

CONTRACT = pa.schema(
    [
        ("icao", pa.string()),
        ("timestamp", pa.timestamp("ms", tz="UTC")),
        ("latitude", pa.float64()),
        ("longitude", pa.float64()),
        ("altitude_ft", pa.int32()),
        ("source", pa.string()),
    ]
)
OPENSKY_STATES = "https://opensky-network.org/api/states/all"


def publish(table: pa.Table, inbox: Path, name: str) -> bool:
    """Atomically add `name` to the inbox; False if that name was already published."""
    inbox.mkdir(parents=True, exist_ok=True)
    tmp = inbox / f".{uuid.uuid4().hex}.tmp"
    try:
        pq.write_table(table, tmp)
        try:
            os.link(tmp, inbox / name)
        except FileExistsError:
            return False
        return True
    finally:
        tmp.unlink(missing_ok=True)


def replay(sources: list[Path], inbox: Path, minutes: int = 60, delay: float = 2.0) -> int:
    """Publish archived contract files in event-time chunks of `minutes`."""
    published = 0
    for file in sources:
        data = pd.read_parquet(file).sort_values("timestamp")
        for stamp, chunk in data.groupby(data.timestamp.dt.floor(f"{minutes}min"), sort=True):
            table = pa.Table.from_pandas(chunk, schema=CONTRACT, preserve_index=False)
            if publish(table, inbox, f"replay-{stamp:%Y%m%dT%H%M}.parquet"):
                published += 1
                print(stamp, len(chunk), flush=True)
                time.sleep(delay)
    return published


def opensky_rows(payload: dict, box: Box, min_altitude_m: float, max_age_s: int = 30) -> list[dict]:
    """Recent airborne cruise positions inside the box from one /states/all response."""
    epoch = int(payload["time"])
    rows = []
    for state in payload.get("states") or []:
        address, position, lon, lat, alt, ground = (
            state[0],
            state[3],
            state[5],
            state[6],
            state[7],
            state[8],
        )
        if None in (address, position, lon, lat, alt) or ground or alt < min_altitude_m:
            continue
        if not 0 <= epoch - position <= max_age_s:
            continue  # stale position
        east = lon <= box.lon_max if box.include_lon_max else lon < box.lon_max
        if not (box.lat_min <= lat <= box.lat_max and lon >= box.lon_min and east):
            continue
        rows.append(
            {
                "icao": address,
                "timestamp": datetime.fromtimestamp(position, timezone.utc),
                "longitude": lon,
                "latitude": lat,
                "altitude_ft": round(alt / 0.3048),
                "source": "opensky_rest",
            }
        )
    return rows


def live(
    inbox: Path,
    box: Box,
    min_altitude_m: float,
    interval: int = 120,
    once: bool = False,
    forecast_dir: Path | None = None,
) -> None:
    """Poll OpenSky every `interval` seconds and publish each snapshot."""
    import requests

    params = {
        "lamin": box.lat_min,
        "lamax": box.lat_max,
        "lomin": box.lon_min,
        "lomax": box.lon_max,
    }
    while True:
        token = os.getenv("OPENSKY_ACCESS_TOKEN")
        headers = {"Authorization": "Bearer " + token} if token else {}
        try:
            response = requests.get(OPENSKY_STATES, params=params, timeout=30, headers=headers)
        except requests.RequestException:
            if once:
                raise
            time.sleep(interval)
            continue
        if response.status_code == 429 and not once:
            retry = response.headers.get(
                "X-Rate-Limit-Retry-After-Seconds", response.headers.get("Retry-After", "")
            )
            time.sleep(max(interval, int(retry) if retry.isdigit() else interval))
            continue
        response.raise_for_status()
        payload = response.json()
        rows = opensky_rows(payload, box, min_altitude_m)
        if forecast_dir:
            from skytrace.weather.gfs import build_day

            for day in {r["timestamp"].date() for r in rows}:
                if not (forecast_dir / f"{day}.npz").exists():
                    cycle = datetime.combine(day, datetime.min.time()) - timedelta(hours=6)
                    try:
                        build_day(day, cycle, forecast_dir, box)
                    except FileExistsError:
                        pass
        n = 0
        if rows and publish(
            pa.Table.from_pylist(rows, schema=CONTRACT), inbox, f"opensky-{payload['time']}.parquet"
        ):
            n = len(rows)
        print("published positions", n, flush=True)
        if once:
            return
        time.sleep(interval)


def main(argv: list[str] | None = None) -> None:
    from skytrace.config import data_paths, load_config
    from skytrace.flights.transform import boxes_from_config

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("mode", choices=["replay", "live"])
    p.add_argument("--config", type=Path)
    p.add_argument("--inbox", type=Path, required=True)
    p.add_argument("--days", type=int, default=7, help="replay: how many archived days")
    p.add_argument("--minutes", type=int, default=60, choices=[5, 15, 30, 60])
    p.add_argument("--delay", type=float, default=2.0)
    p.add_argument("--interval", type=int, default=120, help="live: seconds between polls")
    p.add_argument("--once", action="store_true")
    p.add_argument("--forecast-dir", type=Path, help="live: build missing GFS slabs here first")
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    region, _, _ = boxes_from_config(cfg)
    if a.mode == "replay":
        sources = sorted((data_paths(cfg).stream / "days").glob("*.parquet"))[: a.days]
        if not sources:
            p.error("no archived days; run python jobs/stream_match.py prepare first")
        replay(sources, a.inbox, a.minutes, a.delay)
    else:
        live(a.inbox, region, cfg["flights"]["min_altitude_m"], a.interval, a.once, a.forecast_dir)


if __name__ == "__main__":
    main()
