"""The CRS gpio writes and reads back does not depend on the pyarrow release.
CI runs this file on pyarrow 26 and 27, which disagree on what a type without a CRS means.
"""

from __future__ import annotations

import json
import struct

import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core.crs_utils import crs_of, source_crs_is_unknown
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
