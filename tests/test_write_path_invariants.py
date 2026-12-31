"""Every write path gives one fixture the same output policy: codec, level, row groups, metadata.
Level is not stored, so it is inferred by re-encoding the geometry at ZSTD 3 and 15.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
import shutil
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from filelock import FileLock, Timeout

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core import parquet_writer
from geoparquet_io.core.parquet_writer import DEFAULT_ROW_GROUP_ROWS, resolve_row_group_rows
from tests._defrag_fixtures import (
    EPOCH,
    SIDECAR_KEYS,
    footer_kv,
    geo_block,
    grid_points_table,
    write_with_geo,
)
from tests.native_geo_probes import projjson

#: The facade's default row-group count, lowered for this module only, so a path that hard-codes
#: a size shows. COPY may overshoot it, so cells compare group counts, not exact sizes.
G7_DEFAULT_ROW_GROUP_ROWS = 4_096
N_ROWS = 12_000
#: The input's own groups: neither one group nor the facade's.
SOURCE_ROW_GROUP_ROWS = 1_000
#: ITRF2014 geographic 2D: a dynamic datum, not an ensemble, so an ``epoch`` on
#: it is one ``check spec`` accepts (an epoch on CRS84's WGS 84 ensemble fails).
DYNAMIC_CRS_EPSG = 9000
EDGES = "spherical"
STRATEGIES = ("duckdb-kv", "in-memory", "streaming", "disk-rewrite")

CLI_PATHS = (
    "convert_geoparquet",
    "sort_hilbert",
    "extract",
    "check_bbox_fix",
    "add_bbox_metadata",
    "aggregate_h3_none",
    "partition_h3",
)
PATHS = CLI_PATHS + tuple(f"table_write_{s}" for s in STRATEGIES)

#: Paths whose output has no geometry by request: no ``geo`` block to compare.
GEOMETRY_FREE = {"aggregate_h3_none"}
#: An aggregate is a derived table, so its geometry-free output is held to the geometry
#: branch's file-level keys, not to the input's sidecar keys.
SIDECAR_REFERENCE = {"aggregate_h3_none": "aggregate_h3_polygon"}

#: Metadata-only commands patch the footer, so their pages are the input's byte for byte: codec,
#: row groups and level are held to the input, not to the facade.
METADATA_ONLY = {"check_bbox_fix", "add_bbox_metadata"}
#: The invariants a footer patch answers by passing the input's pages through.
LAYOUT_INVARIANTS = {"codec", "row_groups", "level"}

XFAIL: dict[tuple[str, str], str] = {}


def _invoke(*args) -> None:
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, (
        f"gpio {' '.join(map(str, args))} failed: {result.output[-1500:]} {result.exception!r}"
    )


def _run_cli(name: str, src: Path, out_dir: Path) -> Path:
    out = out_dir / f"{name}.parquet"
    if name == "convert_geoparquet":
        _invoke("convert", "geoparquet", src, out)
    elif name == "sort_hilbert":
        _invoke("sort", "hilbert", src, out)
    elif name == "extract":
        _invoke("extract", src, out)
    elif name == "check_bbox_fix":
        _invoke("check", "bbox", src, "--fix", "--fix-output", out)
    elif name == "add_bbox_metadata":
        shutil.copy(src, out)
        _invoke("add", "bbox-metadata", out)
    elif name == "aggregate_h3_none":
        # Resolution 15 puts every point in its own cell, so the geometry-free
        # output has as many rows as the input and the row-group policy shows.
        _invoke(
            "process", "aggregate", "h3", src, out, "--resolution", "15", "--out-geometry", "none"
        )
    elif name == "aggregate_h3_polygon":
        _invoke(
            "process",
            "aggregate",
            "h3",
            src,
            out,
            "--resolution",
            "15",
            "--out-geometry",
            "polygon",
        )
    elif name == "partition_h3":
        part = out_dir / "partition_h3"
        previous_versions = []
        published_as = {}
        from geoparquet_io.core import parquet_footer, write_funnels

        atomic_write = parquet_footer.atomic_write

        @contextlib.contextmanager
        def record_publication(destination, **kwargs):
            with atomic_write(destination, **kwargs) as staged:
                yield staged
                destination = Path(destination)
                if destination.is_relative_to(part) and destination.exists():
                    previous = destination.stat().st_mtime_ns // 1_000_000_000
                    # Pin before publication prepares the timestamp.
                    pinned = previous * 1_000_000_000
                    os.utime(staged, ns=(pinned, pinned))
                    previous_versions.append((destination, previous))

        @contextlib.contextmanager
        def record_final_name(destination, **kwargs):
            """The funnel patches its staged file, then moves it to *destination*."""
            with atomic_write(destination, **kwargs) as staged:
                published_as[Path(staged)] = Path(destination)
                yield staged

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(parquet_footer, "atomic_write", record_publication)
            mp.setattr(write_funnels, "atomic_write", record_final_name)
            _invoke("partition", "h3", src, part, "--resolution", "1", "--skip-analysis")
        assert previous_versions, "H3 must publish its spherical-edge footer over COPY output"
        for destination, previous in previous_versions:
            final = published_as[destination]
            assert final.stat().st_mtime_ns // 1_000_000_000 > previous
        out = sorted(part.rglob("*.parquet"))[0]
    return out


def _write_source(path: Path) -> Path:
    table = grid_points_table(N_ROWS)
    geometry = table["geometry"].to_pylist()
    geometry[-1] = struct.pack("<BII", 1, 3, 0)  # POLYGON EMPTY still declares its type.
    table = table.set_column(
        table.schema.get_field_index("geometry"), "geometry", pa.array(geometry)
    )
    bbox = table["bbox"].to_pylist()
    bbox[-1] = None
    table = table.set_column(
        table.schema.get_field_index("bbox"), "bbox", pa.array(bbox, type=table["bbox"].type)
    )
    write_with_geo(
        path,
        table,
        geo_block(
            geometry_types=["Point", "Polygon"],
            epoch=EPOCH,
            edges=EDGES,
            crs=json.loads(projjson(DYNAMIC_CRS_EPSG)),
        ),
        extra_kv=SIDECAR_KEYS,
        compression="snappy",
        row_group_size=SOURCE_ROW_GROUP_ROWS,
    )
    return path


def _write_outputs(source: Path, out_dir: Path) -> dict[str, Path]:
    """Every path's output, written with the owner's default lowered.
    The owner reads ``DEFAULT_ROW_GROUP_ROWS`` at call time, so only paths that ask it move.
    """
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(parquet_writer, "DEFAULT_ROW_GROUP_ROWS", G7_DEFAULT_ROW_GROUP_ROWS)
        result = {
            name: _run_cli(name, source, out_dir)
            for name in (*CLI_PATHS, *SIDECAR_REFERENCE.values())
        }
        for strategy in STRATEGIES:
            out = out_dir / f"table_write_{strategy}.parquet"
            gpio.read(str(source)).write(str(out), write_strategy=strategy)
            result[f"table_write_{strategy}"] = out
    return result


@contextlib.contextmanager
def _session_lock(path: Path):
    """Bounded, OS-released lock shared by every xdist worker in a session."""
    lock = FileLock(path)
    try:
        lock.acquire(timeout=120)
    except Timeout as exc:
        raise RuntimeError(f"Timed out after 120 s waiting for G7 build lock: {path}") from exc
    try:
        yield
    finally:
        lock.release()


@pytest.fixture(scope="module")
def _g7(tmp_path_factory) -> tuple[Path, dict[str, Path]]:
    """The source and every output, written once per test session and shared by xdist workers."""
    if not os.environ.get("PYTEST_XDIST_WORKER"):
        root = tmp_path_factory.mktemp("g7")
        (root / "out").mkdir()
        source = _write_source(root / "source.parquet")
        return source, _write_outputs(source, root / "out")

    root = tmp_path_factory.getbasetemp().parent / "g7_shared"
    manifest = root / "outputs.json"
    with _session_lock(root.with_name("g7_shared.lock")):
        if not manifest.exists():
            shutil.rmtree(root, ignore_errors=True)
            (root / "out").mkdir(parents=True)
            source = _write_source(root / "source.parquet")
            written = _write_outputs(source, root / "out")
            manifest.write_text(json.dumps({k: str(v) for k, v in written.items()}))
    outputs = {name: Path(p) for name, p in json.loads(manifest.read_text()).items()}
    return root / "source.parquet", outputs


@pytest.fixture(scope="module")
def source(_g7) -> Path:
    return _g7[0]


@pytest.fixture(scope="module")
def outputs(_g7) -> dict[str, Path]:
    return _g7[1]


def _columns(path: Path) -> list[pq.ColumnChunkMetaData]:
    md = pq.ParquetFile(str(path)).metadata
    return [
        md.row_group(r).column(c) for r in range(md.num_row_groups) for c in range(md.num_columns)
    ]


def _geo(path: Path) -> dict | None:
    raw = footer_kv(path).get(b"geo")
    return None if raw is None else json.loads(raw)


def _primary_column_meta(path: Path) -> dict:
    geo = _geo(path)
    assert geo is not None, f"{path.name} has no geo block"
    return geo["columns"][geo["primary_column"]]


def _geometry_chunk_bytes(path: Path) -> int:
    return sum(
        chunk.total_compressed_size
        for chunk in _columns(path)
        if chunk.path_in_schema == "geometry"
    )


def _reference_sizes(path: Path, tmp: Path) -> dict[tuple[str, int], int]:
    """The output's geometry values re-encoded at ZSTD 3 and 15 by each encoder."""
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path

    md = pq.ParquetFile(str(path)).metadata
    groups = [md.row_group(r).num_rows for r in range(md.num_row_groups)]
    column = pq.read_table(str(path), columns=["geometry"]).column("geometry")
    if not pa.types.is_binary(column.type):
        column = (
            column.cast(pa.binary())
            if not hasattr(column.type, "storage_type")
            else (
                pa.chunked_array(
                    [chunk.storage for chunk in column.chunks], column.type.storage_type
                )
            )
        )
    table = pa.table({"geometry": column})
    sizes: dict[tuple[str, int], int] = {}
    for level in (3, 15):
        arrow_ref = tmp / f"arrow_{level}.parquet"
        with pq.ParquetWriter(
            str(arrow_ref),
            table.schema,
            compression="zstd",
            compression_level=level,
            use_dictionary=False,
        ) as writer:
            offset = 0
            for rows in groups:
                writer.write_table(table.slice(offset, rows), row_group_size=rows)
                offset += rows
        sizes[("pyarrow", level)] = _geometry_chunk_bytes(arrow_ref)

        duck_ref = tmp / f"duckdb_{level}.parquet"
        con = get_duckdb_connection()
        try:
            con.register("ref", table)
            con.execute(
                f"COPY ref TO {sql_path(str(duck_ref))} (FORMAT parquet, COMPRESSION zstd, "
                f"COMPRESSION_LEVEL {level}, ROW_GROUP_SIZE {groups[0]})"
            )
        finally:
            con.close()
        sizes[("duckdb", level)] = _geometry_chunk_bytes(duck_ref)
    return sizes


def _data_section(path: Path) -> bytes:
    """Every byte below the footer: the pages a footer patch copies verbatim."""
    raw = path.read_bytes()
    footer_length = int.from_bytes(raw[-8:-4], "little")
    return raw[: len(raw) - 8 - footer_length]


def _check_pages_passed_through(path: Path, source: Path, _tmp: Path) -> None:
    assert _data_section(path) == _data_section(source), (
        f"{path.name}: a metadata-only command re-encoded the input's pages"
    )


def _check_codec(path: Path, _source: Path, _tmp: Path) -> None:
    codecs = {(c.path_in_schema, c.compression) for c in _columns(path)}
    assert {codec for _, codec in codecs} == {"ZSTD"}, sorted(codecs)


def _check_row_groups(path: Path, _source: Path, _tmp: Path) -> None:
    md = pq.ParquetFile(str(path)).metadata
    assert resolve_row_group_rows(None, None) == DEFAULT_ROW_GROUP_ROWS
    rows_per_group = G7_DEFAULT_ROW_GROUP_ROWS
    expected = math.ceil(md.num_rows / rows_per_group)
    actual = [md.row_group(r).num_rows for r in range(md.num_row_groups)]
    assert md.num_row_groups == expected, f"{md.num_rows} rows in groups of {actual}"


def _check_sidecar_keys(path: Path, _source: Path, _tmp: Path) -> None:
    kv = footer_kv(path)
    carried = {key: kv.get(key) for key in SIDECAR_KEYS}
    assert carried == SIDECAR_KEYS, f"footer keys: {sorted(kv)}"


def _check_epoch(path: Path, _source: Path, _tmp: Path) -> None:
    assert _primary_column_meta(path).get("epoch") == EPOCH


def _check_edges(path: Path, _source: Path, _tmp: Path) -> None:
    assert _primary_column_meta(path).get("edges") == EDGES


def _check_primary_column(path: Path, source: Path, _tmp: Path) -> None:
    assert _geo(path)["primary_column"] == _geo(source)["primary_column"] == "geometry"


def _check_geometry_types(path: Path, source: Path, _tmp: Path) -> None:
    assert (
        set(_primary_column_meta(path)["geometry_types"])
        == set(_primary_column_meta(source)["geometry_types"])
        == {"Point", "Polygon"}
    )


def _check_spec(path: Path, _source: Path, _tmp: Path) -> None:
    result = CliRunner().invoke(cli, ["check", "spec", str(path)])
    assert result.exit_code == 0, result.output[-2000:]


def _check_level(path: Path, _source: Path, tmp: Path) -> None:
    codecs = {c.compression for c in _columns(path) if c.path_in_schema == "geometry"}
    assert codecs == {"ZSTD"}, f"geometry codec {codecs}: no ZSTD level to read"
    refs = _reference_sizes(path, tmp)
    if all(refs[(enc, 3)] == refs[(enc, 15)] for enc in ("pyarrow", "duckdb")):
        pytest.skip(f"{path.name}: levels 3 and 15 encode its geometry identically: {refs}")
    actual = _geometry_chunk_bytes(path)
    nearest = min(refs, key=lambda key: abs(refs[key] - actual))
    assert nearest[1] == 15, f"geometry chunk {actual} B is nearest {nearest}: {refs}"


INVARIANTS = {
    "codec": _check_codec,
    "row_groups": _check_row_groups,
    "sidecar_keys": _check_sidecar_keys,
    "epoch": _check_epoch,
    "edges": _check_edges,
    "primary_column": _check_primary_column,
    "check_spec": _check_spec,
    "geometry_types": _check_geometry_types,
    "level": _check_level,
}
#: Invariants a geometry-free output cannot have. Those paths assert instead that no ``geo``
#: key is written at all.
GEO_INVARIANTS = {"epoch", "edges", "primary_column", "check_spec", "level", "geometry_types"}


def _cases():
    for path in PATHS:
        for invariant in INVARIANTS:
            # Partitioning selects a cell's rows; the unlocated EMPTY need not
            # belong to the first output cell. Rewrites must retain its type.
            if path == "partition_h3" and invariant == "geometry_types":
                continue
            if path in GEOMETRY_FREE and invariant in GEO_INVARIANTS:
                continue
            marks = []
            if (path, invariant) in XFAIL:
                marks.append(pytest.mark.xfail(strict=True, reason=XFAIL[(path, invariant)]))
            yield pytest.param(path, invariant, marks=marks, id=f"{path}-{invariant}")


@pytest.mark.parametrize(("path", "invariant"), list(_cases()))
def test_write_path_invariant(path, invariant, outputs, source, tmp_path):
    # The selected H3 partition has only 78 rows: one group cannot distinguish
    # the patched default from a hard-coded or writer default.
    if path == "partition_h3" and invariant == "row_groups":
        pytest.skip("partition_h3 row-group coverage gap: 78 rows fit in every default")
    if invariant == "sidecar_keys" and path in SIDECAR_REFERENCE:
        reference = outputs[SIDECAR_REFERENCE[path]]
        keys = set(footer_kv(outputs[path])) - {b"geo"}
        assert keys == set(footer_kv(reference)) - {b"geo"}, sorted(keys)
        return
    if path in METADATA_ONLY and invariant in LAYOUT_INVARIANTS:
        _check_pages_passed_through(outputs[path], source, tmp_path)
        return
    INVARIANTS[invariant](outputs[path], source, tmp_path)


@pytest.mark.parametrize("path", sorted(GEOMETRY_FREE))
def test_geometry_free_output_carries_no_geo_key(path, outputs):
    out = outputs[path]
    assert "geometry" not in pq.read_schema(str(out)).names
    assert _geo(out) is None


def test_the_fixture_makes_every_invariant_observable(source):
    """Non-vacuity: the input differs from the facade's policy on every axis."""
    md = pq.ParquetFile(str(source)).metadata
    assert md.num_rows > G7_DEFAULT_ROW_GROUP_ROWS
    assert md.num_row_groups != math.ceil(md.num_rows / G7_DEFAULT_ROW_GROUP_ROWS)
    assert {c.compression for c in _columns(source)} == {"SNAPPY"}
    column = _primary_column_meta(source)
    assert column["epoch"] == EPOCH and column["edges"] == EDGES
    assert "covering" not in column, "the bbox column must be undeclared for the fix paths"
    assert all(footer_kv(source).get(k) == v for k, v in SIDECAR_KEYS.items())


@pytest.mark.parametrize("version", ["1.1", "2.0"])
@pytest.mark.parametrize("strategy", STRATEGIES)
def test_g7_empty_type_agrees_across_versions(source, tmp_path, version, strategy):
    out = tmp_path / "empty_type.parquet"
    gpio.read(str(source)).write(str(out), geoparquet_version=version, write_strategy=strategy)
    assert set(_primary_column_meta(out)["geometry_types"]) == {"Point", "Polygon"}
