"""The CRS gpio writes and reads back does not depend on the pyarrow release.
CI runs this file on pyarrow 26 and 27, which disagree on what a type without a CRS means.
"""

from __future__ import annotations

import io
import json
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from pyproj import CRS

import geoparquet_io as gpio
from geoparquet_io.api import ops
from geoparquet_io.cli.main import cli
from geoparquet_io.core.crs_utils import crs_of, reset_null_crs_warnings, source_crs_is_unknown
from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from geoparquet_io.core.stream_io import _file_stream_metadata
from geoparquet_io.core.write_funnels import write_geoparquet_table
from tests.native_geo_probes import (
    CRS_NULL,
    EPSG_5070,
    NO_CRS_KEY,
    NO_NATIVE_CRS,
    geo_block_crs_id,
    logical_crs_id,
    projjson,
    spec_failures,
)

CRS84 = {"authority": "OGC", "code": "CRS84"}
WKB = [struct.pack("<BIdd", 1, 1, x, 40.0) for x in (-90.0, -89.0, -88.0)]
ABSENT = object()

#: What the input says, and the CRS that means: ``(geo block crs, Parquet type crs, meaning)``.
SOURCES = {
    "block-absent": (ABSENT, None, "default"),
    "block-null": (None, None, "unknown"),
    "block-projjson": (json.loads(projjson(5070)), None, "epsg:5070"),
    "type-default": (None, "OGC:CRS84", "default"),
    "type-srid0": (None, "srid:0", "unknown"),
    "type-epsg": (None, "EPSG:5070", "epsg:5070"),
    "type-srid": (None, "srid:5070", "epsg:5070"),
    "type-projjson": (None, projjson(5070), "epsg:5070"),
    # DuckDB's 2.0 form: the block omits the key, and only the type says unknown.
    "type-srid0-block-absent": (ABSENT, "srid:0", "unknown"),
}
BLOCK = {"default": {NO_CRS_KEY}, "unknown": {CRS_NULL}, "epsg:5070": {json.dumps(EPSG_5070)}}
TYPE = {
    "default": {NO_NATIVE_CRS, json.dumps(CRS84)},
    "unknown": {"srid:0"},
    "epsg:5070": {json.dumps(EPSG_5070)},
}
VERSIONS = ["1.1", "1.1-geoarrow", "2.0", "parquet-geo-only"]


def _source(path, block_crs, type_crs) -> str:
    storage = pa.array(WKB, pa.binary())
    geometry = ga.wkb().with_crs(type_crs).wrap_array(storage) if type_crs else storage
    table = pa.table({"id": [1, 2, 3], "geometry": geometry})
    if type_crs is None or block_crs is ABSENT:
        column = {"encoding": "WKB", "geometry_types": ["Point"]}
        if block_crs is not ABSENT:
            column["crs"] = block_crs
        version = "2.0.0" if type_crs else "1.1.0"
        geo = {"version": version, "primary_column": "geometry", "columns": {"geometry": column}}
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, path)
    return str(path)


def _run(*args, stdin: bytes | None = None) -> bytes:
    result = CliRunner().invoke(cli, [str(arg) for arg in args], input=stdin)
    assert result.exit_code == 0, result.output
    return result.stdout_bytes


def _cli(*command):
    return lambda src, out, v: _run(*command, src, out, "--geoparquet-version", v)


def _table(strategy):
    return lambda src, out, v: gpio.read(src).write(
        out, geoparquet_version=v, write_strategy=strategy
    )


def _pipe(src, out, version) -> None:
    stream = _run("sort", "hilbert", src, "-")
    _run("extract", "-", out, "--geoparquet-version", version, stdin=stream)


WRITE_PATHS = {
    "convert": _cli("convert", "geoparquet"),
    "extract": _cli("extract"),
    "sort": _cli("sort", "hilbert"),
    "add-bbox": _cli("add", "bbox"),
    "add-kdtree": _cli("add", "kdtree", "--partitions", "2"),
    "simplify": _cli("process", "simplify", "--tolerance", "0"),
    "pipe": _pipe,
    "funnel": lambda src, out, v: write_geoparquet_table(
        gpio.read(src).to_arrow(), str(out), geoparquet_version=v
    ),
    **{f"table-{s}": _table(s) for s in ("duckdb-kv", "in-memory", "streaming", "disk-rewrite")},
}


#: Operations on an in-memory table, which has no file left to ask about the CRS.
OPERATIONS = {
    "add_bbox": lambda t: t.add_bbox(),
    "add_kdtree": lambda t: t.add_kdtree(iterations=1),
    "add_quadkey": lambda t: t.add_quadkey(),
    "extract": lambda t: t.extract(limit=3),
    "simplify": lambda t: t.simplify(0.0),
    "sort_column": lambda t: t.sort_column("id"),
    "sort_hilbert": lambda t: t.sort_hilbert(),
    "sort_quadkey": lambda t: t.sort_quadkey(),
    "sort_str": lambda t: t.sort_str(),
}


def _problems(path, version: str, meaning: str) -> list[str]:
    """What the file at ``path`` says other than ``meaning``, in the block, the type or gpio."""
    problems = []
    if version != "parquet-geo-only":
        block = geo_block_crs_id(path)
        if (block if isinstance(block, str) else json.dumps(block)) not in BLOCK[meaning]:
            problems.append(f"geo block says {block}")
    if version in ("2.0", "parquet-geo-only"):
        logical = logical_crs_id(path)
        if (logical if isinstance(logical, str) else json.dumps(logical)) not in TYPE[meaning]:
            problems.append(f"Parquet type says {logical}")
    if version == "1.1-geoarrow" and meaning == "epsg:5070":
        crs = getattr(pq.read_schema(path).field("geometry").type, "crs", "plain WKB, no type")
        if crs != "plain WKB, no type" and "5070" not in str(crs):
            problems.append(f"Arrow type says {crs}")
    crs = crs_of(str(path), quiet=True)
    read = "unknown" if source_crs_is_unknown(str(path)) else "default"
    if crs is not None:
        read = "{authority}:{code}".format(**crs["id"]).lower()
    if read != meaning:
        problems.append(f"gpio reads {read}")
    return problems + [f"check spec: {name}" for name in spec_failures(path) if "crs" in name]


@pytest.mark.parametrize("source", SOURCES)
def test_every_write_path_keeps_the_crs(source, tmp_path):
    *stated, meaning = SOURCES[source]
    src = _source(tmp_path / "in.parquet", *stated)
    wrong = {}
    for name, write in WRITE_PATHS.items():
        for version in VERSIONS:
            out = tmp_path / f"{name}-{version}.parquet"
            write(src, out, version)
            if problems := _problems(out, version, meaning):
                wrong[f"{name} {version}"] = problems
    assert not wrong, json.dumps(wrong, indent=1)


@pytest.mark.parametrize("source", SOURCES)
def test_every_table_operation_keeps_the_crs(source, tmp_path):
    *stated, meaning = SOURCES[source]
    table = gpio.read(_source(tmp_path / "in.parquet", *stated))
    operations = {**OPERATIONS, "read_partition": lambda _: gpio.read_partition(tmp_path / "in.*")}
    wrong = {}
    for name, operation in operations.items():
        out = tmp_path / f"{name}.parquet"
        operation(table).write(out, geoparquet_version="2.0")
        if problems := _problems(out, "2.0", meaning):
            wrong[name] = problems
    assert not wrong, json.dumps(wrong, indent=1)


@pytest.mark.parametrize("source", SOURCES)
def test_a_stream_states_the_crs(source, tmp_path):
    """Another program may read the stream, and to GeoArrow a missing CRS is an unknown one."""
    *stated, meaning = SOURCES[source]
    src = _source(tmp_path / "in.parquet", *stated)
    expected = {"default": "OGC:CRS84", "unknown": "srid:0", "epsg:5070": "EPSG:5070"}[meaning]
    commands = {
        "extract": expected,
        "convert geoparquet --geoparquet-version parquet-geo-only": expected,
        "add bbox": expected,
        "add kdtree --partitions 2": expected,
        "convert reproject --dst-crs EPSG:3857": "EPSG:3857",
    }
    if meaning == "unknown":
        del commands["convert reproject --dst-crs EPSG:3857"]
    for command, expected in commands.items():
        stream = _run(*command.split(), src, "-")
        field = pa.ipc.open_stream(io.BytesIO(stream)).schema.field("geometry")
        crs = json.loads(field.type.__arrow_ext_serialize__()).get("crs")
        crs = "{authority}:{code}".format(**crs["id"]) if isinstance(crs, dict) else crs
        assert crs == expected, command


def test_a_table_without_a_crs_is_the_default(tmp_path):
    """The documented reading of a Table that names no CRS, through a scratch file and a pipe."""
    bare = pa.table({"id": [1, 2, 3], "geometry": ga.wkb().wrap_array(pa.array(WKB, pa.binary()))})
    sink = io.BytesIO()
    with pa.ipc.new_stream(sink, bare.schema) as writer:
        writer.write_table(bare)
    _run("extract", "-", tmp_path / "pipe.parquet", stdin=sink.getvalue())
    write_geoparquet_table(ops.add_kdtree(bare, iterations=1), str(tmp_path / "kdtree.parquet"))
    gpio.Table(bare).write(tmp_path / "table.parquet")
    for name in ("pipe", "kdtree", "table"):
        path = tmp_path / f"{name}.parquet"
        assert _problems(path, "2.0", "default") == [], name


@pytest.mark.parametrize("source", ["type-srid0", "type-srid", "type-default"])
def test_a_stream_of_a_remote_file_states_the_crs(source, tmp_path):
    """A remote footer has no Arrow schema, so DuckDB describes the file and drops an srid CRS."""
    *stated, meaning = SOURCES[source]
    path = _source(tmp_path / "in.parquet", *stated)
    con = get_duckdb_connection(load_spatial=True)
    metadata = _file_stream_metadata(con, f"'{path}'", path, None, {})
    crs = json.loads(metadata[b"geo"])["columns"]["geometry"].get("crs", "default")
    named = {None: "unknown", "default": "default"}
    assert (f"epsg:{crs['id']['code']}" if isinstance(crs, dict) else named[crs]) == meaning


def test_a_stream_of_a_file_without_an_arrow_schema(tmp_path):
    """DuckDB writes such a file. A new process has not registered the geometry types yet."""
    typed = ga.wkb().with_crs("EPSG:5070").wrap_array(pa.array(WKB, pa.binary()))
    pq.write_table(pa.table({"geometry": typed}), tmp_path / "in.parquet", store_schema=False)
    code = "from geoparquet_io.cli.main import cli; cli()"
    command = ["add", "kdtree", tmp_path / "in.parquet", "-", "--partitions", "2"]
    result = subprocess.run([sys.executable, "-c", code, *command], capture_output=True, check=True)
    field = pa.ipc.open_stream(io.BytesIO(result.stdout)).schema.field("geometry")
    assert "5070" in str(field.type.crs)


def test_projected_coordinates_without_a_crs_warn_once(tmp_path, caplog):
    """pyarrow 27 hands over an unknown CRS as a type that names none, as DuckDB does lon/lat."""

    def warnings(x, y, crs=None):
        caplog.clear()
        reset_null_crs_warnings()
        wkb = [struct.pack("<BIdd", 1, 1, x + i / 100, y) for i in range(1500)]
        bare = ga.wkb().wrap_array(pa.array(wkb, pa.binary()))
        table = gpio.Table(pa.table({"id": range(1500, 0, -1), "geometry": bare}), crs=crs)
        table.sort_column("id").write(tmp_path / "sorted.parquet")
        table.sort_hilbert().add_bbox()
        table.reproject("EPSG:4326", source_crs=crs)
        table.write(tmp_path / "out.parquet")
        return [r.message for r in caplog.records if "names no CRS" in r.message]

    assert len(warnings(500_000.0, 60.0)) == 1
    assert warnings(500_000.0, 60.0, crs="EPSG:5070") == []
    assert warnings(-90.0, 40.0) == warnings(270.0, 40.0) == []


@pytest.mark.parametrize(
    "export",
    [
        lambda table, out: gpio.Table(table).write(f"{out}.gpkg"),
        lambda table, out: gpio.Table(table).partition_by_string(out, "name"),
        lambda table, out: ops.convert_to_geopackage(table, f"{out}.gpkg"),
    ],
)
def test_an_export_through_a_temp_file_warns_too(export, tmp_path, caplog):
    reset_null_crs_warnings()
    wkb = pa.array([struct.pack("<BIdd", 1, 1, 500_000.0, 60.0)] * 100, pa.binary())
    export(pa.table({"geometry": ga.wkb().wrap_array(wkb), "name": ["a"] * 100}), tmp_path / "out")
    assert sum("names no CRS" in r.message for r in caplog.records) == 1


def _written(tmp_path, write) -> list:
    """Every file ``write`` makes, as ``(relative path, Arrow table or text)``."""
    with tempfile.TemporaryDirectory(dir=tmp_path) as root:
        write(Path(root))
        files = sorted(path for path in Path(root).rglob("*") if path.is_file())
        return [
            (
                str(path.relative_to(root)),
                pq.ParquetFile(path).read() if path.suffix == ".parquet" else path.read_text(),
            )
            for path in files
        ]


#: Every other Table method whose result depends on the CRS. The last four write files.
CRS_OPERATIONS = {
    **OPERATIONS,
    "reproject": lambda t: t.reproject("EPSG:4326"),
    "chained": lambda t: t.sort_column("id").head(2).reproject("EPSG:4326"),
    "simplify_crs": lambda t: t.simplify(1.0, simplify_crs="EPSG:3857"),
    "add_a5": lambda t: t.add_a5(resolution=8),
    "add_h3": lambda t: t.add_h3(resolution=5),
    "add_s2": lambda t: t.add_s2(level=8),
    "add_geometry_metrics": lambda t: t.add_geometry_metrics(),
    "aggregate_a5": lambda t: t.aggregate_a5(6),
    "aggregate_h3": lambda t: t.aggregate_h3(4),
    "write 1.1": lambda t: lambda d: t.write(d / "o.parquet", geoparquet_version="1.1"),
    "write 2.0": lambda t: lambda d: t.write(d / "o.parquet", geoparquet_version="2.0"),
    "write geojson": lambda t: lambda d: t.write(d / "o.geojson"),
    "partition_by_h3": lambda t: lambda d: t.partition_by_h3(d, resolution=4),
}


@pytest.mark.parametrize("states", ["no type", "bare type", "srid:0", "block", "block null"])
def test_every_method_uses_the_given_crs(states, tmp_path):
    """``Table(table, crs=...)`` is for a table with none: it equals one that states that CRS."""
    # Three groups of 100: partition_by_h3 refuses smaller files.
    xs = [5e5 + i % 3 * 1e5 + i for i in range(300)]
    points = pa.array([struct.pack("<BIdd", 1, 1, x, 1e5) for x in xs], pa.binary())
    types = {"bare type": ga.wkb(), "srid:0": ga.wkb().with_crs("srid:0")}
    column = types[states].wrap_array(points) if states in types else points
    table = pa.table({"id": range(300, 0, -1), "geometry": column})
    if states.startswith("block"):
        entry = {"encoding": "WKB", "geometry_types": ["Point"]}
        entry |= {"crs": None} if states == "block null" else {}
        geo = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": entry}}
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    typed = ga.wkb().with_crs(projjson(5070)).wrap_array(points)
    stated = gpio.Table(table.replace_schema_metadata(None).set_column(1, "geometry", typed))

    def outcome(source, operation) -> list:
        result = operation(source)
        results = _written(tmp_path, result) if callable(result) else [("", result.to_arrow())]
        described = []
        for name, data in results:
            if isinstance(data, pa.Table):
                crs = crs_of(data, quiet=True)
                columns = [column.combine_chunks() for column in data.columns]
                values = [getattr(array, "storage", array).to_pylist() for array in columns]
                # An aggregate's rows come in no fixed order.
                rows = (
                    sorted(map(repr, zip(*values, strict=True)))
                    if "count" in data.column_names
                    else values
                )
                data = (crs and crs["id"], data.column_names, rows)
            described.append((name, data))
        return described

    wrong = []
    for name, operation in CRS_OPERATIONS.items():
        expected = outcome(stated, operation)
        try:
            actual = outcome(gpio.Table(table, crs="EPSG:5070"), operation)
        except Exception as exc:
            actual = exc
        if actual != expected:
            wrong.append(f"{name}: {actual}"[:200])
    assert not wrong, "\n".join(wrong)


def test_a_given_crs_does_not_replace_the_one_the_table_states(caplog):
    typed = ga.wkb().with_crs("EPSG:5070").wrap_array(pa.array(WKB, pa.binary()))
    table = pa.table({"geometry": typed})
    assert gpio.Table(table, crs="EPSG:5070").crs["id"] == EPSG_5070
    assert not caplog.records
    assert gpio.Table(table, crs="EPSG:3857").crs["id"] == EPSG_5070
    assert "EPSG:3857" in caplog.text


@pytest.mark.parametrize("given", ["crs", "reproject"])
@pytest.mark.parametrize("other_crs", [None, "EPSG:3035"])
def test_the_given_crs_stays_with_its_own_column(given, other_crs, caplog):
    wkb = pa.array([struct.pack("<BIdd", 1, 1, 10.0, 50.0)], pa.binary())
    other = ga.wkb().with_crs(other_crs).wrap_array(wkb) if other_crs else wkb
    data = pa.table({"geometry": wkb, "other": other})
    if not other_crs:
        entry = {"encoding": "WKB", "geometry_types": ["Point"]}
        block = {"version": "1.1.0", "primary_column": "geometry", "columns": {}}
        block["columns"] = {"geometry": entry, "other": entry}
        data = data.replace_schema_metadata({"geo": json.dumps(block)})
    table = gpio.Table(data, geometry_column="geometry", crs="EPSG:5070")
    if given == "reproject":
        table = gpio.Table(data, geometry_column="geometry").reproject("EPSG:5070")
    rest = table.extract(exclude_columns=["geometry"])
    assert rest.geometry_column == "other"
    assert (rest.crs or {}).get("id", {}).get("code") == (3035 if other_crs else None)
    assert "is ignored" not in caplog.text


def test_a_given_crs_goes_on_a_native_geoarrow_type():
    points = ga.as_geoarrow(["POINT (500000 100000)"])
    table = gpio.Table(pa.table({"geometry": points}), crs="EPSG:5070")
    assert table.crs["id"]["code"] == 5070
    assert b"geo" not in (table.to_arrow().schema.metadata or {})  # as before
    assert table.to_arrow().column("geometry").type.extension_name == "geoarrow.point"


@pytest.mark.parametrize("given", [CRS.from_epsg(5070).to_wkt(), CRS.from_epsg(5070)], ids=type)
def test_a_crs_given_in_another_form_is_the_one_the_table_then_states(given, caplog):
    wkb = pa.array([struct.pack("<BIdd", 1, 1, 500_000.0, 100_000.0)], pa.binary())
    table = gpio.Table(pa.table({"id": [1], "geometry": wkb}), crs=given).sort_column("id")
    assert table.crs["id"]["code"] == 5070
    table.reproject(CRS.from_epsg(3857).to_wkt()).sort_column("id")
    assert "is ignored" not in caplog.text


@pytest.mark.parametrize("stated", ["NAD83", "Local Grid"])
def test_a_free_form_crs_is_not_called_ignored(stated, tmp_path, caplog):
    wkb = pa.array([struct.pack("<BIdd", 1, 1, 5.0, 50.0)], pa.binary())
    typed = pa.table({"id": [1], "geometry": ga.wkb().with_crs(stated).wrap_array(wkb)})
    pq.write_table(typed, tmp_path / "in.parquet")
    gpio.convert(tmp_path / "in.parquet").sort_column("id")
    if stated == "NAD83":
        gpio.Table(typed, crs="EPSG:4269").sort_column("id")
    assert "is ignored" not in caplog.text


@pytest.mark.parametrize("first", ["metres", "not WKB", "geoarrow"])
def test_a_crs_given_for_a_second_column_says_nothing_about_the_first(first, tmp_path):
    wkb = pa.array([struct.pack("<BIdd", 1, 1, 500_000.0, 1e5)], pa.binary())
    columns = {"geometry": wkb, "other": wkb}
    if first == "not WKB":
        columns["geometry"] = pa.array([b"photo"])
    elif first == "geoarrow":
        points = ga.as_geoarrow(["POINT (4000000 3000000)"])
        columns["geometry"] = points.type.with_crs("EPSG:3035").wrap_array(points.storage)
    table = gpio.Table(pa.table(columns), geometry_column="other", crs="EPSG:5070")
    table.sort_column("other").write(tmp_path / "sorted.parquet")
    table.write(tmp_path / "out.parquet", geoparquet_version=None if first == "geoarrow" else "2.0")
    for name in ("sorted", "out"):
        file = pq.ParquetFile(tmp_path / f"{name}.parquet")
        described = json.loads(file.metadata.metadata[b"geo"])["columns"]
        assert described["other"]["crs"]["id"] == EPSG_5070
        entry = described.get("geometry")
        assert entry is None or (first == "geoarrow" and entry["crs"]["id"]["code"] == 3035)
        if first != "geoarrow":
            assert "Geometry" not in str(file.schema.column(0).logical_type)
