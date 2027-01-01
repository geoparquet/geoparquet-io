"""Build the working directory a documentation example runs in.

Seeds only the placeholder names the guides read; a seeded output would mask a command's failure.
"""

from __future__ import annotations

import shutil
import struct
from pathlib import Path

CANONICAL_DIR = Path(__file__).resolve().parent.parent / "data" / "canonical"

#: Placeholder name -> canonical file it is seeded from. The comment on each
#: line is roughly how often the guides mention that name.
SEED_FILES: dict[str, str] = {
    # Point workhorse: 766 Foursquare places with name/address attributes.
    "input.parquet": "places.parquet",  # ~202
    "data.parquet": "places.parquet",  # ~180
    "places.parquet": "places.parquet",  # ~8
    "myfile.parquet": "places.parquet",  # ~12
    "large.parquet": "places.parquet",  # ~8
    "large_file.parquet": "places.parquet",  # ~5
    "huge_dataset.parquet": "places.parquet",  # ~4
    "dense.parquet": "places.parquet",  # ~4
    "roads.parquet": "places.parquet",  # ~6
    "geography.parquet": "places.parquet",  # ~3
    "input_v2.parquet": "places.parquet",  # ~5
    # Polygon workhorse: 42 building footprints.
    "buildings.parquet": "buildings.parquet",  # ~22
    "fields.parquet": "buildings.parquet",  # ~36, agricultural field boundaries
    # Other formats.
    "input.geojson": "places.geojson",  # ~4
    "places.geojson": "places.geojson",
    "data.csv": "places.csv",  # ~3
    "points.csv": "places.csv",
    "roads.geojson": "places.geojson",
    "input.csv": "places.csv",
    "places.csv": "places.csv",
}

#: Directories examples write into and expect to exist. Names the guides use only as outputs
#: (``sample.parquet``) are absent above: seeding one makes gpio refuse to overwrite it.

#: Directories examples write into and expect to exist.
SEED_DIRS = ("output_dir",)


def seed_workdir(workdir: Path) -> Path:
    """Populate ``workdir`` with the placeholder files the guides assume, and return it.

    Each block gets its own copies, so one example cannot poison the next.
    """
    workdir.mkdir(parents=True, exist_ok=True)
    for placeholder, canonical in SEED_FILES.items():
        source = CANONICAL_DIR / canonical
        if source.exists():
            shutil.copyfile(source, workdir / placeholder)
    for name in SEED_DIRS:
        (workdir / name).mkdir(exist_ok=True)
    _seed_spherical_geography(workdir / "world_geography.parquet")
    return workdir


def _seed_spherical_geography(path: Path) -> None:
    """Supply the add guide's native GEOGRAPHY input with real spherical edges."""
    import geoarrow.pyarrow as ga

    from tests.native_geo_probes import write_native_geo_only

    line = struct.pack("<BIIdddd", 1, 2, 2, -30.0, 60.0, 30.0, 60.0)
    write_native_geo_only(
        path,
        [(1, "example", line)],
        {"geometry": (2, ga.wkb().with_edge_type(ga.EdgeType.SPHERICAL))},
    )


def missing_canonical_files() -> list[str]:
    """Canonical files referenced by :data:`SEED_FILES` that do not exist."""
    return sorted({name for name in SEED_FILES.values() if not (CANONICAL_DIR / name).exists()})
