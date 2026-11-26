"""Size and SHA-256 of every raw input file, so a rerun can prove it used the same bytes.

python -m skytrace.validation.manifest --config configs/project.yaml
"""

from __future__ import annotations

import argparse
import csv
import hashlib
from pathlib import Path

from skytrace.config import data_paths, load_config


def write_manifest(directory: Path, destination: Path) -> int:
    files = sorted(p for p in directory.rglob("*") if p.is_file() and not p.name.endswith(".part"))
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="") as out:
        rows = csv.writer(out)
        rows.writerow(["path", "bytes", "sha256"])
        for p in files:
            with p.open("rb") as f:
                digest = hashlib.file_digest(f, "sha256").hexdigest()
            rows.writerow([p.relative_to(directory).as_posix(), p.stat().st_size, digest])
    return len(files)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path)
    a = p.parse_args(argv)
    paths = data_paths(load_config(a.config))
    out = paths.processed / "input_manifest.csv"
    print(f"{write_manifest(paths.raw, out)} files -> {out}")


if __name__ == "__main__":
    main()
