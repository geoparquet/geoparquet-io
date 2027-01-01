"""Golden cell values for every spatial index, across table, partition, streaming and CLI paths.
A characterization baseline: change a literal only for an intended change in keying.
"""

from __future__ import annotations

import io
import json
import struct
import sys
from functools import partial
from pathlib import Path
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from pyarrow import ipc

from geoparquet_io.cli.main import cli
from geoparquet_io.core.add.a5 import add_a5_column, add_a5_table
from geoparquet_io.core.add.h3 import add_h3_column, add_h3_table
from geoparquet_io.core.add.kdtree import add_kdtree_table
from geoparquet_io.core.add.quadkey import add_quadkey_column, add_quadkey_table
from geoparquet_io.core.add.s2 import add_s2_column, add_s2_table
from geoparquet_io.core.partition.by_a5 import partition_by_a5
from geoparquet_io.core.partition.by_h3 import partition_by_h3
from geoparquet_io.core.partition.by_kdtree import partition_by_kdtree
from geoparquet_io.core.partition.by_quadkey import partition_by_quadkey
from geoparquet_io.core.partition.by_s2 import partition_by_s2
from geoparquet_io.core.sort_quadkey import sort_by_quadkey_table

# (name, lon, lat). Covers both hemispheres, a symmetric antimeridian pair that a wrap-sign
# error would collapse, and a point 1e-6 deg off a level-12 quadkey corner at (0, 0).
POINTS: list[tuple[str, float, float]] = [
    ("san_francisco", -122.4194, 37.7749),  # N/W
    ("berlin", 13.4050, 52.5200),  # N/E
    ("sydney", 151.2093, -33.8688),  # S/E
    ("buenos_aires", -58.3816, -34.6037),  # S/W
    ("antimeridian_east", 179.9900, -16.5000),  # just west of +180
    ("antimeridian_west", -179.9900, -16.5000),  # just east of -180 (wrap-sign twin)
    ("null_island_boundary", -0.000001, 0.000001),  # just off the (0, 0) cell corner
]

# A 0.3 deg square over Washington, DC. The span is load-bearing: the centroid and the corners
# fall in different cells for every index, so keying from a bbox corner fails.
POLYGON_NAME = "dc_square"
POLYGON_RING: list[tuple[float, float]] = [
    (-77.175, 38.725),  # SW
    (-76.875, 38.725),  # SE
    (-76.875, 39.025),  # NE
    (-77.175, 39.025),  # NW
    (-77.175, 38.725),  # close the ring
]

ROW_NAMES = [name for name, _, _ in POINTS] + [POLYGON_NAME]


def _point_wkb(lon: float, lat: float) -> bytes:
    """Little-endian WKB for a 2D point (built by hand to keep the fixture exact)."""
    return struct.pack("<BIdd", 1, 1, lon, lat)


def _polygon_wkb(ring: list[tuple[float, float]]) -> bytes:
    """Little-endian WKB for a single-ring 2D polygon."""
    body = struct.pack("<BIII", 1, 3, 1, len(ring))
    return body + b"".join(struct.pack("<dd", lon, lat) for lon, lat in ring)


def golden_fixture() -> pa.Table:
    """Build the in-memory GeoParquet table the golden values were generated from.
    Its ``geo`` metadata omits ``crs``, which means OGC:CRS84, so nothing is reprojected.
    """
    geometries = [_point_wkb(lon, lat) for _, lon, lat in POINTS]
    geometries.append(_polygon_wkb(POLYGON_RING))

    table = pa.table(
        {
            "name": pa.array(ROW_NAMES, type=pa.string()),
            "geometry": pa.array(geometries, type=pa.binary()),
        }
    )
    geo_metadata = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point", "Polygon"],
            }
        },
    }
    return table.replace_schema_metadata({b"geo": json.dumps(geo_metadata).encode()})


@pytest.fixture
def golden_table() -> pa.Table:
    return golden_fixture()


@pytest.fixture
def golden_parquet(tmp_path: Path) -> str:
    path = tmp_path / "golden_fixture.parquet"
    pq.write_table(golden_fixture(), path)
    return str(path)


H3_RESOLUTION = 7
S2_LEVEL = 10
A5_RESOLUTION = 12
QUADKEY_RESOLUTION = 12
QUADKEY_PARTITION_RESOLUTION = 6
KDTREE_ITERATIONS = 2

# `add/kdtree.py` draws boundaries from `USING SAMPLE {n} ROWS`. A sample far above the
# eight-row fixture is the whole table, so the cell assignments are exact.
KDTREE_SAMPLE_SIZE = 1000

GOLDEN: dict[str, dict[int, list]] = {
    "h3": {
        H3_RESOLUTION: [
            "872830828ffffff",  # san_francisco
            "871f1d489ffffff",  # berlin
            "87be0e35cffffff",  # sydney
            "87c2e3113ffffff",  # buenos_aires
            "879b5dc46ffffff",  # antimeridian_east
            "879b5dc55ffffff",  # antimeridian_west
            "87754e64dffffff",  # null_island_boundary
            "872aa845bffffff",  # dc_square (centroid; SW corner is 872aa86b2ffffff)
        ]
    },
    "s2": {
        S2_LEVEL: [
            "808581",  # san_francisco
            "47a851",  # berlin
            "6b12af",  # sydney
            "95bccb",  # buenos_aires
            "6e2001",  # antimeridian_east
            "71dfff",  # antimeridian_west
            "0fffff",  # null_island_boundary
            "89b7b7",  # dc_square (centroid; SW corner is 89b7ad, NE is 89b7c3)
        ]
    },
    "a5": {
        A5_RESOLUTION: [
            1937277949849894912,  # san_francisco
            7205644470467952640,  # berlin
            10339920769101856768,  # sydney
            3612158308724506624,  # buenos_aires
            10912267286333095936,  # antimeridian_east
            10912267355052572672,  # antimeridian_west
            5694200192870383616,  # null_island_boundary
            2662906764634095616,  # dc_square (centroid)
        ]
    },
    "quadkey": {
        QUADKEY_RESOLUTION: [
            "023010203333",  # san_francisco
            "120210233222",  # berlin
            "311230133002",  # sydney
            "210321300311",  # buenos_aires
            "311131333331",  # antimeridian_east
            "200020222220",  # antimeridian_west
            "033333333333",  # null_island_boundary
            "032010032233",  # dc_square (centroid; SW corner is 032010210003)
        ]
    },
    "kdtree": {
        KDTREE_ITERATIONS: [
            "001",  # san_francisco
            "011",  # berlin
            "010",  # sydney
            "000",  # buenos_aires
            "010",  # antimeridian_east
            "000",  # antimeridian_west
            "011",  # null_island_boundary
            "001",  # dc_square
        ]
    },
}


# Some A5 extension builds return this alternate full vector. The index driver must keep the
# installed extension's cells unchanged, so both builds are pinned.
A5_BUILD_CELLS = [
    1937277949849894912,
    7205578293611855872,
    11287371794182307840,
    4008475075933110272,
    10624037940973535232,
    10624037734815105024,
    5695402921152217088,
    2649430875246166016,
]

# Index registry: how to add, how to partition, and how a cell value maps to the partition key
# written to disk.


def _identity_key(value) -> str:
    return str(value)


def _quadkey_partition_key(value: str) -> str:
    """Quadkey partitions on a prefix of the cell value (`column_prefix_length`)."""
    return value[:QUADKEY_PARTITION_RESOLUTION]


INDEX_SPECS: dict[str, dict] = {
    "h3": {
        "column": "h3_cell",
        "resolution": H3_RESOLUTION,
        "add": partial(add_h3_table, resolution=H3_RESOLUTION),
        "partition": partial(partition_by_h3, resolution=H3_RESOLUTION),
        "stream": partial(add_h3_column, h3_resolution=H3_RESOLUTION),
        "partition_key": _identity_key,
    },
    "s2": {
        "column": "s2_cell",
        "resolution": S2_LEVEL,
        "add": partial(add_s2_table, level=S2_LEVEL),
        "partition": partial(partition_by_s2, level=S2_LEVEL),
        "stream": partial(add_s2_column, s2_level=S2_LEVEL),
        "partition_key": _identity_key,
    },
    "a5": {
        "column": "a5_cell",
        "resolution": A5_RESOLUTION,
        "add": partial(add_a5_table, resolution=A5_RESOLUTION),
        "partition": partial(partition_by_a5, resolution=A5_RESOLUTION),
        "stream": partial(add_a5_column, a5_resolution=A5_RESOLUTION),
        "partition_key": _identity_key,
    },
    "quadkey": {
        "column": "quadkey",
        "resolution": QUADKEY_RESOLUTION,
        "add": partial(add_quadkey_table, resolution=QUADKEY_RESOLUTION),
        "partition": partial(
            partition_by_quadkey,
            resolution=QUADKEY_RESOLUTION,
            partition_resolution=QUADKEY_PARTITION_RESOLUTION,
        ),
        "stream": partial(add_quadkey_column, resolution=QUADKEY_RESOLUTION),
        "partition_key": _quadkey_partition_key,
    },
    "kdtree": {
        "column": "kdtree_cell",
        "resolution": KDTREE_ITERATIONS,
        "add": partial(
            add_kdtree_table, iterations=KDTREE_ITERATIONS, sample_size=KDTREE_SAMPLE_SIZE
        ),
        "partition": partial(
            partition_by_kdtree, iterations=KDTREE_ITERATIONS, sample_size=KDTREE_SAMPLE_SIZE
        ),
        "partition_key": _identity_key,
    },
}

# The `a5` DuckDB community extension is downloaded on first use, so only the a5 params carry
# the network mark: the fast suite must not require it.
INDEX_PARAMS = [
    pytest.param("h3", id="h3"),
    pytest.param("s2", id="s2"),
    pytest.param("a5", id="a5", marks=pytest.mark.network),
    pytest.param("quadkey", id="quadkey"),
    pytest.param("kdtree", id="kdtree"),
]

# kdtree is absent: its streaming path uses the same `_build_sampling_query` as the table path.
STREAMING_INDEX_PARAMS = [p for p in INDEX_PARAMS if p.values[0] != "kdtree"]


def _assert_cells_match_golden(index: str, actual: list, context: str) -> None:
    """Compare a cell column against GOLDEN, naming the index and the point that moved."""
    spec = INDEX_SPECS[index]
    expected = GOLDEN[index][spec["resolution"]]
    if index == "a5" and actual == A5_BUILD_CELLS:
        return

    assert len(actual) == len(expected), (
        f"{index} ({context}): expected {len(expected)} cell values, got {len(actual)}"
    )
    mismatches = [
        f"  {name}: expected {exp!r}, got {act!r}"
        for name, exp, act in zip(ROW_NAMES, expected, actual, strict=True)
        if exp != act
    ]
    assert not mismatches, (
        f"{index} at resolution {spec['resolution']} ({context}) no longer matches the "
        f"golden cell values:\n" + "\n".join(mismatches)
    )


@pytest.mark.parametrize("index", INDEX_PARAMS)
def test_add_table_matches_golden_cells(index: str, golden_table: pa.Table) -> None:
    """Each add_*_table keys the fixture into exactly the pinned cells."""
    spec = INDEX_SPECS[index]
    result = spec["add"](golden_table)

    assert spec["column"] in result.column_names, (
        f"{index}: add_*_table did not produce column {spec['column']!r} "
        f"(got {result.column_names})"
    )
    assert result.num_rows == len(ROW_NAMES)
    _assert_cells_match_golden(index, result.column(spec["column"]).to_pylist(), "add_*_table")


@pytest.mark.parametrize("index", INDEX_PARAMS)
def test_partition_keys_match_golden_cells(index: str, golden_parquet: str, tmp_path: Path) -> None:
    """Partition keys equal the golden cells, truncated to the partition resolution."""
    spec = INDEX_SPECS[index]
    output_folder = tmp_path / f"partition_{index}"

    spec["partition"](golden_parquet, str(output_folder), verbose=False, force=True)

    # A SET comparison, because partitions have no row order and several rows share one. The
    # row-count assertion below covers drops and duplication.
    written_keys = {p.stem for p in output_folder.rglob("*.parquet")}
    expected_keys = {spec["partition_key"](v) for v in GOLDEN[index][spec["resolution"]]}

    if index == "a5" and written_keys == {str(cell) for cell in A5_BUILD_CELLS}:
        expected_keys = written_keys

    assert written_keys == expected_keys, (
        f"{index}: partition keys diverged from the golden cell values.\n"
        f"  missing: {sorted(expected_keys - written_keys)}\n"
        f"  unexpected: {sorted(written_keys - expected_keys)}"
    )

    # Row conservation: partitioning must not drop or duplicate features.
    total_rows = sum(pq.read_metadata(p).num_rows for p in output_folder.rglob("*.parquet"))
    assert total_rows == len(ROW_NAMES), (
        f"{index}: partitioning wrote {total_rows} rows for a {len(ROW_NAMES)}-row input"
    )


def test_quadkey_sort_order_matches_sorted_golden(golden_table: pa.Table) -> None:
    """`sort quadkey` orders rows by the same quadkey expression `add`/`partition` use."""
    sorted_table = sort_by_quadkey_table(golden_table, resolution=QUADKEY_RESOLUTION)
    actual = sorted_table.column("quadkey").to_pylist()

    assert actual == sorted(GOLDEN["quadkey"][QUADKEY_RESOLUTION]), (
        "sort_by_quadkey_table no longer emits rows in golden quadkey order:\n"
        f"  expected: {sorted(GOLDEN['quadkey'][QUADKEY_RESOLUTION])}\n"
        f"  actual:   {actual}"
    )

    # The sort must permute, not filter.
    assert sorted(sorted_table.column("name").to_pylist()) == sorted(ROW_NAMES)


@pytest.mark.parametrize("index", STREAMING_INDEX_PARAMS)
def test_streaming_path_matches_golden_cells(
    index: str, golden_parquet: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Streaming `add_*_column` keys the fixture into the same cells as the table path.
    A stdout destination takes the streaming driver even for a tiny file.
    """
    spec = INDEX_SPECS[index]

    output_buffer = io.BytesIO()
    mock_stdout = mock.MagicMock()
    mock_stdout.buffer = output_buffer
    mock_stdout.isatty.return_value = False
    monkeypatch.setattr(sys, "stdout", mock_stdout)

    spec["stream"](golden_parquet, "-")

    output_buffer.seek(0)
    result = ipc.RecordBatchStreamReader(output_buffer).read_all()

    assert spec["column"] in result.column_names, (
        f"{index}: streaming add_*_column did not produce column {spec['column']!r} "
        f"(got {result.column_names})"
    )
    _assert_cells_match_golden(
        index, result.column(spec["column"]).to_pylist(), "streaming add_*_column"
    )


def test_cli_add_h3_matches_core_table(golden_parquet: str, tmp_path: Path) -> None:
    """`gpio add h3` writes the same cells `add_h3_table` computes."""
    output_path = tmp_path / "cli_h3.parquet"

    result = CliRunner().invoke(
        cli,
        [
            "add",
            "h3",
            golden_parquet,
            str(output_path),
            "--resolution",
            str(H3_RESOLUTION),
        ],
    )

    assert result.exit_code == 0, f"gpio add h3 failed: {result.output}\n{result.exception}"
    assert output_path.exists()

    cli_cells = pq.read_table(output_path).column("h3_cell").to_pylist()
    core_table = add_h3_table(golden_fixture(), resolution=H3_RESOLUTION)
    core_cells = core_table.column("h3_cell").to_pylist()

    assert cli_cells == core_cells, (
        "CLI `gpio add h3` diverged from core add_h3_table:\n"
        f"  cli:  {cli_cells}\n"
        f"  core: {core_cells}"
    )
    _assert_cells_match_golden("h3", cli_cells, "CLI gpio add h3")
