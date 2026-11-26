"""Shared settings: load `configs/project.yaml` and resolve the data folders."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG = REPO / "configs" / "project.yaml"


def load_config(path: str | Path | None = None) -> dict:
    return yaml.safe_load(Path(path or DEFAULT_CONFIG).read_text())


def study_days(cfg: Mapping) -> list[date]:
    return sorted(date.fromisoformat(str(d)) for d in cfg["time"]["sampled_days"])


@dataclass(frozen=True)
class DataPaths:
    """Where each stage reads and writes. Relative config paths resolve against the repo."""

    raw: Path
    interim: Path
    processed: Path

    @property
    def era5(self) -> Path:
        return self.raw / "era5"

    @property
    def weather_slabs(self) -> Path:
        return self.interim / "weather_slabs"

    @property
    def stream(self) -> Path:
        return self.interim / "stream"


def data_paths(cfg: Mapping, root: Path = REPO) -> DataPaths:
    p = cfg.get("paths", {})

    def resolve(key: str, default: str) -> Path:
        path = Path(p.get(key, default))
        return path if path.is_absolute() else root / path

    return DataPaths(
        resolve("raw", "data/raw"),
        resolve("interim", "data/interim"),
        resolve("processed", "data/processed"),
    )
