"""A rewrite refuses an input that DuckDB would change, before it writes anything."""

import contextlib
import dataclasses
import decimal
import functools
import io
import json
import tempfile

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from click.testing import CliRunner
from hypothesis import given, settings
from hypothesis import strategies as st

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core import duckdb_metadata
from geoparquet_io.core.convert import convert_to_geoparquet
from geoparquet_io.core.duckdb_utils import (
    duckdb_capabilities,
    file_relation,
    get_duckdb_connection,
    query_schema,
)
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError, RemoteAccessError
from geoparquet_io.core.pmtiles_chunks import _split_input, create_pmtiles_chunked

ROWS = 300

#: Every offline command that writes an input's rows again. ``{in}`` and ``{out}`` are paths.
REWRITES = [
    "check all {in} --fix --no-backup",
    "check compression {in} --fix --no-backup",
    "check row-group {in} --fix --no-backup",
    "check spatial {in} --fix --no-backup",
    "check bbox {in} --fix --no-backup",
    "sort hilbert {in} {out}.parquet",
    "sort quadkey {in} {out}.parquet",
    "sort str {in} {out}.parquet",
    "sort column {in} {out}.parquet id",
    "add bbox {in} {out}.parquet",
    "add quadkey {in} {out}.parquet",
    "add kdtree {in} {out}.parquet --partitions 4",
    "add geometry-metrics {in} {out}.parquet",
    "extract geoparquet {in} {out}.parquet",
    "extract geoparquet {in} -",
    "convert geoparquet {in} {out}.parquet",
    "convert reproject {in} {out}.parquet --dst-crs EPSG:3857",
    "convert csv {in} {out}.csv",
    "convert geojson {in} {out}.geojson",
    "convert geopackage {in} {out}.gpkg",
    "partition string {in} {out} --column id --skip-analysis",
    "partition kdtree {in} {out} --partitions 4 --skip-analysis",
    "partition quadkey {in} {out} --resolution 6 --partition-resolution 2 --skip-analysis",
]


def _points(path, **columns):
    """A file with no bbox column, unsorted rows and Snappy pages: every ``--fix`` applies."""
    rng = np.random.default_rng(1)
    points = shapely.points(rng.uniform(-100, 100, ROWS), rng.uniform(-60, 60, ROWS))
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    table = pa.table(
        {"id": [str(i) for i in range(ROWS)], "geometry": list(shapely.to_wkb(points)), **columns}
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        table.replace_schema_metadata({"geo": json.dumps(geo)}),
        path,
        row_group_size=20,
        compression="snappy",
    )
    return path


def _accepted(source, message, tmp_path):
    """The commands that did not refuse ``source`` with ``message``, or that wrote something."""
    before = source.read_bytes()
    problems = {}
    for number, command in enumerate(REWRITES):
        out = tmp_path / f"out{number}"
        args = [a.format(**{"in": source, "out": out}) for a in command.split()]
        result = CliRunner().invoke(cli, args, input="y\n")
        written = list(tmp_path.glob(f"{out.name}*"))
        if result.exit_code == 0 or message not in result.output or written:
            problems[command] = (result.exit_code, result.output[-200:], written)
        if source.read_bytes() != before:
            problems[command] = "changed the input"
            source.write_bytes(before)
    return problems


def _wide(digits):
    return pa.array([decimal.Decimal("1.23")] * ROWS, pa.decimal256(digits, 10))


@pytest.mark.skipif(duckdb_capabilities().is_v2, reason="DuckDB 2.0 reads wide decimals")
def test_every_rewrite_refuses_decimals_wider_than_38_digits(tmp_path):
    """DuckDB 1.5 reads decimal(50, 10) 1.23 as the DOUBLE 20635975.68."""
    source = _points(tmp_path / "in" / "wide.parquet", price=_wide(50))
    assert _accepted(source, "price holds decimals with more than 38 digits", tmp_path) == {}

    _points(source.parent / "a.parquet", price=_wide(38))
    with pytest.raises(GeoParquetError, match="more than 38 digits"):
        gpio.read_partition(source.parent)
    with pytest.raises(GeoParquetError, match="more than 38 digits"):
        gpio.read(source).add_kdtree(iterations=2)


@pytest.mark.skipif(duckdb_capabilities().is_v2, reason="DuckDB 2.0 reads wide decimals")
@pytest.mark.parametrize(
    "command",
    [
        "extract geoparquet {in} {out} --exclude-cols price",
        "extract geoparquet {in} - --exclude-cols price",
        "process aggregate h3 {in} {out} --resolution 3",
    ],
)
def test_a_wide_decimal_the_command_does_not_read_is_no_reason_to_refuse(tmp_path, command):
    source = _points(tmp_path / "in" / "wide.parquet", price=_wide(50))
    args = command.format(**{"in": source, "out": tmp_path / "out.parquet"}).split()
    refused = CliRunner().invoke(cli, [*args, "--where", "price > 5"])
    assert "price holds decimals" in refused.output and refused.exit_code == 1
    assert "'gpio extract --exclude-cols price' and no --where" in refused.output
    accepted = CliRunner().invoke(cli, args)
    assert accepted.exit_code == 0, accepted.output


@pytest.mark.skipif(duckdb_capabilities().is_v2, reason="DuckDB 2.0 reads wide decimals")
def test_inspect_shows_no_number_for_a_wide_decimal_and_keeps_the_other_columns(tmp_path):
    nested = pa.StructArray.from_arrays([_wide(50)], ["deep"])
    source = _points(tmp_path / "wide.parquet", price=_wide(50), s=nested, ok=_wide(38))
    outputs = {}
    for command in ("head", "tail", "stats", "meta"):
        result = CliRunner().invoke(cli, ["inspect", command, str(source), "--json"])
        assert result.exit_code == 0, result.output
        assert "20635975" not in result.output
        outputs[command] = json.loads(result.output)
    row = outputs["head"]["preview"][0]
    assert (row["price"], row["s"], row["ok"]) == (
        "over 38 digits",
        "over 38 digits",
        "1.2300000000",
    )
    stats = outputs["stats"]["statistics"]
    assert stats["price"] == {"nulls": 0, "min": None, "max": None, "unique": None}
    assert stats["ok"]["min"] == "1.2300000000"

    twins = _points(tmp_path / "twins.parquet", Price=pa.array(range(ROWS)), price=_wide(50))
    for command in ("head", "stats"):
        result = CliRunner().invoke(cli, ["inspect", command, str(twins), "--json"])
        assert result.exit_code == 0 and "20635975" not in result.output, result.output


@pytest.mark.skipif(duckdb_capabilities().is_v2, reason="DuckDB 2.0 reads wide decimals")
def test_a_streamed_selection_checks_the_bounds_it_keeps_and_knows_hive_columns(tmp_path):
    source = _points(tmp_path / "in" / "region=a" / "wide.parquet", price=_wide(50))
    stream = ["extract", "geoparquet", str(tmp_path / "in"), "-"]
    for options in (["--include-cols", "region"], ["--exclude-cols", "region,price"]):
        accepted = CliRunner().invoke(cli, [*stream, *options])
        assert accepted.exit_code == 0, accepted.output

    _points(source, bounds=_wide(50))
    refused = CliRunner().invoke(cli, [*stream, "--include-cols", "id"])
    assert "bounds holds decimals" in refused.output and refused.exit_code == 1


@pytest.mark.skipif(duckdb_capabilities().is_v2, reason="DuckDB 2.0 reads wide decimals")
def test_a_pmtiles_chunk_refuses_a_wide_decimal_only_when_it_carries_it(tmp_path, monkeypatch):
    source = str(_points(tmp_path / "in" / "wide.parquet", price=_wide(50)))
    split = functools.partial(
        _split_input,
        source,
        str(tmp_path),
        geometry_column="geometry",
        key_sql="0",
        where=None,
        scratch=str(tmp_path),
        verbose=False,
    )
    with pytest.raises(GeoParquetError, match="price holds decimals"):
        split(columns=None)
    split(columns=["id", "geometry"])

    monkeypatch.setattr("geoparquet_io.core.pmtiles_chunks._check_tile_join", lambda: True)
    with pytest.raises(GeoParquetError, match="price holds decimals"):
        create_pmtiles_chunked(
            source,
            str(tmp_path / "out.pmtiles"),
            "2x2",
            tiling={"max_zoom": 4},
            force=False,
            verbose=False,
            **dict.fromkeys(
                ("bbox", "where", "include_cols", "layer", "attribution", "profile"), None
            ),
        )
    assert not (tmp_path / "out.pmtiles.parts").exists()


def test_wide_decimals_are_refused_wherever_they_are_and_only_on_duckdb_1(tmp_path, monkeypatch):
    """Nested columns count, and a damaged ``geo`` block that ``convert`` repairs hides nothing."""
    path = tmp_path / "nested.parquet"
    nested = pa.StructArray.from_arrays([_wide(39)], ["amount"])
    table = pq.read_table(_points(path, price=_wide(38), more=nested))
    pq.write_table(table.replace_schema_metadata({"geo": '{"columns": null}'}), path)

    refusals = []
    for reads_wide in (True, False):
        capabilities = dataclasses.replace(duckdb_capabilities(), wide_decimals=reads_wide)
        monkeypatch.setattr(duckdb_metadata, "duckdb_capabilities", lambda c=capabilities: c)
        try:
            duckdb_metadata.resolve_rewrite_url(str(path))
        except GeoParquetError as error:
            refusals.append((reads_wide, str(error)))
    assert len(refusals) == 1 and refusals[0][0] is False
    assert "more holds decimals" in refusals[0][1]


def test_a_remote_file_that_cannot_be_read_keeps_its_remote_error(tmp_path, monkeypatch):
    """The guard is the first read of a remote input, so it must explain a refused one."""

    def unreachable(*args, **kwargs):  # The S3 connection probes the file as it opens.
        raise duckdb.IOException("Could not connect to server")

    monkeypatch.setattr(duckdb_metadata, "_get_connection_for_file", unreachable)
    for url in ("http://127.0.0.1:9/missing.parquet", "s3://bucket/missing.parquet"):
        for convert in (gpio.convert, lambda u: convert_to_geoparquet(u, tmp_path / "o.parquet")):
            with pytest.raises(RemoteAccessError, match="Failed to read remote file"):
                convert(url)

    def not_parquet(*args, **kwargs):
        raise duckdb.InvalidInputException("No magic bytes found at end of file")

    monkeypatch.setattr(duckdb_metadata, "_get_connection_for_file", not_parquet)
    with pytest.raises(GeoParquetError, match="is not a valid Parquet file"):
        convert_to_geoparquet(url, tmp_path / "o.parquet")


def test_every_rewrite_refuses_columns_that_differ_only_in_case(tmp_path):
    """DuckDB would write ``Name`` and ``name`` as ``Name`` and ``name_1``."""
    up, low = ["up"] * ROWS, ["low"] * ROWS
    source = _points(tmp_path / "in" / "twins.parquet", Name=up, name=low)
    assert _accepted(source, "'Name' and 'name', which differ only in case", tmp_path) == {}

    for output in (str(tmp_path / "x.parquet"), "-"):
        args = ["extract", "geoparquet", str(source), output, "--include-cols", "id"]
        left_out = CliRunner().invoke(cli, args)
        assert "differ only in case" in left_out.output and left_out.exit_code != 0

    stream = io.BytesIO()
    with pa.ipc.new_stream(stream, pq.read_schema(source)) as writer:
        writer.write_table(pq.read_table(source))
    args = ["extract", "geoparquet", "-", str(tmp_path / "x.parquet")]
    piped = CliRunner().invoke(cli, args, input=stream.getvalue())
    assert "the input stream has columns 'Name' and 'name'" in piped.output

    table = gpio.read(source)
    for rewrite in (
        lambda: table.sort_column("id"),
        table.add_quadkey,
        lambda: table.write(tmp_path / "table.parquet"),
    ):
        with pytest.raises(InvalidParameterError, match="differ only in case"):
            rewrite()
    assert not (tmp_path / "table.parquet").exists()

    # kdtree reads a scratch copy of the table, where nested names and wide decimals change too.
    fields = pa.StructArray.from_arrays([pa.array(up), pa.array(low)], ["Name", "name"])
    nested = gpio.read(_points(tmp_path / "in" / "nested.parquet", s=fields))
    with pytest.raises(InvalidParameterError, match="the table has columns 'Name' and 'name'"):
        nested.add_kdtree(iterations=2)


@settings(max_examples=40, deadline=None)
@given(
    names=st.lists(st.text("aAbBéÉ_1", min_size=1, max_size=3), min_size=1, max_size=5),
    nested=st.booleans(),
)
def test_a_file_is_refused_exactly_when_duckdb_would_rename_one_of_its_fields(names, nested):
    arrays = [pa.array([number]) for number in range(len(names))]
    with tempfile.TemporaryDirectory() as folder:
        path = f"{folder}/names.parquet"
        if nested:
            table = pa.table({"s": pa.StructArray.from_arrays(arrays, names)})
        else:
            table = pa.Table.from_arrays(arrays, names)
        pq.write_table(table, path)
        with contextlib.closing(get_duckdb_connection()) as con:
            schema = query_schema(con, f"SELECT * FROM {file_relation(path)}")
        read = [f.name for f in schema.field("s").type] if nested else schema.names
        try:
            duckdb_metadata.resolve_rewrite_url(path)
            refused = False
        except InvalidParameterError:
            refused = True
    assert refused == (read != names)


def test_table_stats_keeps_columns_that_differ_only_in_case_apart():
    table = pa.table({"Name": ["a", "b", "c"], "name": ["x", None, "z"]})
    assert gpio.Table(table).stats() == {
        "Name": {"nulls": 0, "min": "a", "max": "c", "unique": 3},
        "name": {"nulls": 1, "min": "x", "max": "z", "unique": 2},
    }
