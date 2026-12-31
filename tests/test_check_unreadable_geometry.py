"""``gpio check`` on geometry it cannot read, or values that hold nothing.

No command ends in a raw traceback or passes a value it did not read.
"""

from __future__ import annotations

import copy
import json
import struct
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, Mock, call, patch

import duckdb
import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner
from hypothesis import given, settings
from hypothesis import strategies as st

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from geoparquet_io.core import geometry_detection
from geoparquet_io.core.check_spatial_order import check_spatial_order
from geoparquet_io.core.convert import convert_to_geoparquet
from geoparquet_io.core.crs_utils import projjson_for_label
from geoparquet_io.core.duckdb_utils import disable_geoparquet_conversion, s3_config_scope
from geoparquet_io.core.file_type import detect_geoparquet_file_type
from geoparquet_io.core.geometry_detection import (
    ExtendedWkb,
    GeometryPresence,
    count_geometry_presence,
    find_extended_wkb,
    resolve_geometry_read,
)
from geoparquet_io.core.remote import open_url
from geoparquet_io.core.validate import CheckStatus, _wkb_encoding_verdict, validate_geoparquet
from tests._fake_s3 import fake_s3


def _wkb_point(x: float, y: float) -> bytes:
    return struct.pack("<BIdd", 1, 1, x, y)


_GEO_V11 = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
}


def _write_wkb_file(path, geoms, geo, column: str = "geometry", extra=()) -> str:
    columns = {"id": pa.array(range(len(geoms))), column: pa.array(geoms, pa.binary())}
    table = pa.table({**columns, **dict(extra)})
    if geo is not None:
        raw = geo if isinstance(geo, bytes) else json.dumps(geo).encode()
        table = table.replace_schema_metadata({b"geo": raw})
    pq.write_table(table, path)
    return str(path)


@pytest.fixture
def geoarrow_point_file(tmp_path) -> str:
    """A geoarrow.point struct column and no ``geo`` key, as R sf + geoarrow writes."""
    coords = pa.StructArray.from_arrays(
        [pa.array([0.0, 1.0, 2.0, 3.0]), pa.array([0.0, 1.0, 2.0, 3.0])], names=["x", "y"]
    )
    field = pa.field(
        "geom",
        coords.type,
        metadata={
            b"ARROW:extension:name": b"geoarrow.point",
            b"ARROW:extension:metadata": b"{}",
        },
    )
    schema = pa.schema([pa.field("id", pa.int64()), field])
    table = pa.Table.from_arrays([pa.array([1, 2, 3, 4]), coords], schema=schema)
    path = tmp_path / "geoarrow_point.parquet"
    pq.write_table(table, path)
    return str(path)


@pytest.fixture
def missing_column_file(tmp_path) -> str:
    """The block names ``nope``; the bytes live in ``pts``, which no rule finds."""
    geo = {
        "version": "1.1.0",
        "primary_column": "nope",
        "columns": {"nope": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    points = [_wkb_point(i, i) for i in range(3)]
    return _write_wkb_file(tmp_path / "missing_col.parquet", points, geo, column="pts")


@pytest.fixture
def stale_primary_file(tmp_path) -> str:
    """The block names ``nope``; the schema's ``geometry`` is the column."""
    geo = json.loads(json.dumps(_GEO_V11))
    geo["primary_column"] = "nope"
    points = [_wkb_point(i, i) for i in range(3)]
    return _write_wkb_file(tmp_path / "stale_primary.parquet", points, geo)


@pytest.fixture
def non_json_geo_file(tmp_path) -> str:
    points = [_wkb_point(i, i) for i in range(3)]
    return _write_wkb_file(tmp_path / "bad_json.parquet", points, b"not json{")


@pytest.fixture
def empty_wkb_file(tmp_path) -> str:
    geoms = [_wkb_point(0, 0), b"", _wkb_point(1, 1)]
    return _write_wkb_file(tmp_path / "empty_wkb.parquet", geoms, _GEO_V11)


@pytest.fixture
def null_geometry_file(tmp_path) -> str:
    geoms = [_wkb_point(0, 0), None, _wkb_point(1, 1)]
    return _write_wkb_file(tmp_path / "null_geom.parquet", geoms, _GEO_V11)


def _invoke(*args):
    return CliRunner().invoke(cli, list(args))


def _assert_no_traceback(result):
    """Exited through Click, not through an escaped exception."""
    if result.exception is not None:
        assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert "Traceback" not in result.output


def _checks_by_prefix(report, prefix):
    return [c for c in report.checks if c.name.startswith(prefix)]


class TestResolveGeometryRead:
    def _resolve(self, path, column):
        con = duckdb.connect()
        con.execute("LOAD spatial")
        disable_geoparquet_conversion(con)
        try:
            return resolve_geometry_read(con, path, column)
        finally:
            con.close()

    def test_wkb_blob_reads_through_st_geomfromwkb(self, null_geometry_file):
        read = self._resolve(null_geometry_file, "geometry")
        assert read.kind == "wkb"
        assert read.readable
        # The THEN branch reads a flat vector too: a bare ST_GeomFromWKB there is evaluated over a
        # whole dictionary and raises on its bad entry.
        assert read.expr == (
            f"(CASE WHEN {read.parseable_sql} "
            'THEN ST_GeomFromWKB(list_extract(["geometry"], 1)) END)'
        )
        assert 'octet_length("geometry") > 0' in read.parseable_sql
        # TRY() on a flat vector, so one bad row does not null its dictionary neighbours.
        assert 'TRY(ST_GeomFromWKB(list_extract(["geometry"], 1)))' in read.parseable_sql
        assert read.parseable_sql in read.present_sql

    def test_geoarrow_struct_is_readable(self, geoarrow_point_file):
        read = self._resolve(geoarrow_point_file, "geom")
        assert read.kind == "geoarrow"
        assert read.readable
        assert read.problem is None

    def test_missing_column_has_a_verdict(self, missing_column_file):
        read = self._resolve(missing_column_file, "nope")
        assert read.kind == "missing"
        assert not read.readable
        assert 'geometry column "nope" not found' in read.problem

    def test_non_geometry_column_is_unsupported(self, null_geometry_file):
        read = self._resolve(null_geometry_file, "id")
        assert read.kind == "unsupported"
        assert not read.readable
        assert "BIGINT" in read.problem

    def test_presence_counts_nulls_and_empties(self, empty_wkb_file, null_geometry_file):
        con = duckdb.connect()
        con.execute("LOAD spatial")
        disable_geoparquet_conversion(con)
        try:
            empty = count_geometry_presence(
                con, empty_wkb_file, resolve_geometry_read(con, empty_wkb_file, "geometry"), ""
            )
            null = count_geometry_presence(
                con,
                null_geometry_file,
                resolve_geometry_read(con, null_geometry_file, "geometry"),
                "",
            )
        finally:
            con.close()
        assert (empty.total, empty.nulls, empty.empties, empty.first_empty_row) == (3, 0, 1, 1)
        assert (empty.unparsable, empty.first_unparsable_row) == (0, None)
        assert (null.total, null.nulls, null.empties, null.first_empty_row) == (3, 1, 0, None)

    def test_presence_counts_unparsable_values(self, tmp_path):
        path = _write_wkb_file(
            tmp_path / "garbage.parquet",
            [_wkb_point(0, 0), b"\x00\x01\x02", b"", _wkb_point(1, 1)],
            _GEO_V11,
        )
        con = duckdb.connect()
        con.execute("LOAD spatial")
        disable_geoparquet_conversion(con)
        try:
            presence = count_geometry_presence(
                con, path, resolve_geometry_read(con, path, "geometry"), ""
            )
        finally:
            con.close()
        assert (presence.empties, presence.first_empty_row) == (1, 2)
        assert (presence.unparsable, presence.first_unparsable_row) == (1, 1)


class TestGeoarrowStructFile:
    def test_not_classified_as_native_parquet_geometry(self, geoarrow_point_file):
        info = detect_geoparquet_file_type(geoarrow_point_file)
        # The struct still counts as geometry with prunable stats ...
        assert info["has_native_geo_types"] is True
        # ... but it is not the Parquet GEOMETRY logical type.
        assert info["file_type"] != "parquet_geo_only"

    def test_spatial_order_reads_the_struct(self, geoarrow_point_file):
        result = check_spatial_order(geoarrow_point_file, 10, 1000, False, return_results=True)
        assert result.get("error") is None
        assert result["ratio"] is not None

    @pytest.mark.parametrize("subcommand", ["all", "spatial"])
    def test_cli_does_not_crash(self, geoarrow_point_file, subcommand):
        result = _invoke("check", subcommand, geoarrow_point_file)
        _assert_no_traceback(result)
        assert "native Parquet GEOMETRY" not in result.output


class TestMissingPrimaryColumn:
    def test_spatial_order_reports_instead_of_raising(self, missing_column_file):
        result = check_spatial_order(missing_column_file, 10, 1000, False, return_results=True)
        assert result["passed"] is False
        assert "No geometry column found" in result["error"]
        assert result["fix_available"] is False

    def test_check_spatial_exits_cleanly_non_zero(self, missing_column_file):
        result = _invoke("check", "spatial", missing_column_file)
        _assert_no_traceback(result)
        assert result.exit_code == 1
        assert "No geometry column found" in result.output

    def test_check_all_still_runs_spec_validation(self, missing_column_file):
        result = _invoke("check", "all", missing_column_file)
        _assert_no_traceback(result)
        assert "Spec Validation:" in result.output
        # A check that could not run is not a pass.
        assert result.exit_code == 1


def test_a_stale_primary_column_is_checked_on_the_schemas_geometry(stale_primary_file):
    """A block naming a column the file lacks is not the answer: the check reads ``geometry``."""
    result = check_spatial_order(stale_primary_file, 10, 1000, False, return_results=True)
    assert result.get("error") is None
    assert result["ratio"] is not None


class TestNonJsonGeo:
    def test_spatial_order_reads_the_blob_as_wkb(self, non_json_geo_file):
        result = check_spatial_order(non_json_geo_file, 10, 1000, False, return_results=True)
        assert result.get("error") is None
        assert result["ratio"] is not None

    @pytest.mark.parametrize("subcommand", ["all", "spatial"])
    def test_cli_does_not_crash(self, non_json_geo_file, subcommand):
        result = _invoke("check", subcommand, non_json_geo_file)
        _assert_no_traceback(result)


class TestZeroLengthWkb:
    def test_encoding_check_fails_naming_the_row(self, empty_wkb_file):
        report = validate_geoparquet(empty_wkb_file, validate_data=True, sample_size=1000)
        (encoding,) = _checks_by_prefix(report, "encoding_matches_data_")
        assert encoding.status is CheckStatus.FAILED
        assert "zero-length" in encoding.message
        assert "row 1" in encoding.message

    def test_type_and_coordinate_checks_read_the_other_rows(self, empty_wkb_file):
        report = validate_geoparquet(empty_wkb_file, validate_data=True, sample_size=1000)
        (types,) = _checks_by_prefix(report, "geometry_types_match_data_")
        (coords,) = _checks_by_prefix(report, "coordinates_valid_for_crs_")
        assert types.status is CheckStatus.PASSED, types.message
        assert coords.status is CheckStatus.PASSED, coords.message
        assert "Invalid Input Error" not in types.message + coords.message

    def test_spatial_order_skips_the_empty_value(self, empty_wkb_file):
        result = check_spatial_order(empty_wkb_file, 10, 1000, False, return_results=True)
        assert result.get("error") is None

    def test_check_all_runs_every_check(self, empty_wkb_file):
        result = _invoke("check", "all", empty_wkb_file)
        _assert_no_traceback(result)
        assert "Spatial Order Analysis:" in result.output
        assert "Spec Validation:" in result.output
        assert "Invalid Input Error" not in result.output


class TestNullGeometry:
    def test_validation_passes_the_data_checks(self, null_geometry_file):
        report = validate_geoparquet(null_geometry_file, validate_data=True, sample_size=1000)
        data_checks = [c for c in report.checks if c.category == "data_validation"]
        assert data_checks
        assert all(c.status is not CheckStatus.FAILED for c in data_checks), [
            (c.name, c.message) for c in data_checks
        ]
        (encoding,) = _checks_by_prefix(report, "encoding_matches_data_")
        assert "(2 checked" in encoding.message

    def test_check_all_passes(self, null_geometry_file):
        result = _invoke("check", "all", null_geometry_file)
        _assert_no_traceback(result)
        assert result.exit_code == 0


def test_check_all_runs_spec_after_spatial_order_raises(null_geometry_file, monkeypatch):
    from geoparquet_io.cli.commands import check as cli_check

    def boom(*_args, **_kwargs):
        raise RuntimeError("spatial exploded")

    monkeypatch.setattr(cli_check, "check_spatial_impl", boom)
    result = _invoke("check", "all", null_geometry_file)
    _assert_no_traceback(result)
    assert "spatial exploded" in result.output
    assert "Spec Validation:" in result.output
    assert result.exit_code == 1


# A dictionary-encoded column with one bad value, at a size DuckDB vectorizes.


@pytest.fixture
def dictionary_file_with_one_bad_value(tmp_path) -> str:
    """250 dictionary-encoded points (10 distinct) with garbage at row 7."""
    geoms = [_wkb_point(i % 10, i % 10) for i in range(250)]
    geoms[7] = b"\x00\x01\x02"
    table = pa.table({"id": pa.array(range(250)), "geometry": pa.array(geoms, pa.binary())})
    table = table.replace_schema_metadata({b"geo": json.dumps(_GEO_V11).encode()})
    path = tmp_path / "dict_bad.parquet"
    pq.write_table(table, path, use_dictionary=True)
    return str(path)


class TestDictionaryColumnWithBadValue:
    def test_spatial_order_reads_the_other_rows(self, dictionary_file_with_one_bad_value):
        result = check_spatial_order(
            dictionary_file_with_one_bad_value, 10, 1000, False, return_results=True
        )
        assert result.get("error") is None
        assert result["ratio"] is not None

    def test_check_spatial_gives_a_verdict(self, dictionary_file_with_one_bad_value):
        result = _invoke("check", "spatial", dictionary_file_with_one_bad_value)
        _assert_no_traceback(result)
        assert "Invalid Input Error" not in result.output
        assert "could not run" not in result.output


def test_spatial_order_sampling_cleanup(null_geometry_file, monkeypatch):
    """Cancel interrupted sampling before close; preserve other outcomes and verdicts."""
    from geoparquet_io.core import check_spatial_order as spatial_mod

    con = Mock()
    sample = Mock()
    monkeypatch.setattr(spatial_mod, "get_duckdb_connection", Mock(return_value=con))
    monkeypatch.setattr(spatial_mod, "disable_geoparquet_conversion", Mock())
    monkeypatch.setattr(spatial_mod, "_sample_distances", sample)

    for exc in (
        KeyboardInterrupt(),
        RuntimeError("Query interrupted"),
        duckdb.InterruptException("INTERRUPT Error: Interrupted!"),
    ):
        con.reset_mock()
        sample.side_effect = exc
        with pytest.raises(type(exc)) as raised:
            check_spatial_order(null_geometry_file, 10, 1000, False, return_results=True)
        assert raised.value is exc
        assert con.mock_calls == [call.interrupt(), call.close()]
        assert sample.call_args.args[0] is con

    con.reset_mock()
    exc = RuntimeError("sampling failed")
    sample.side_effect = exc
    with pytest.raises(RuntimeError) as raised:
        check_spatial_order(null_geometry_file, 10, 1000, False, return_results=True)
    assert raised.value is exc
    assert con.mock_calls == [call.close()]

    con.reset_mock()
    sample.side_effect = duckdb.InvalidInputException("bad WKB")
    result = check_spatial_order(null_geometry_file, 10, 1000, False, return_results=True)
    assert result == spatial_mod._errored_results(
        "could not read geometry column 'geometry' (bad WKB)"
    )
    assert result["passed"] is False
    assert result["error"] == "could not read geometry column 'geometry' (bad WKB)"
    assert con.mock_calls == [call.close()]

    con.reset_mock()
    sample.side_effect = None
    sample.return_value = (1.0, 4.0)
    result = check_spatial_order(null_geometry_file, 10, 1000, False, return_results=True)
    assert result == spatial_mod._build_results_dict(0.25, 1.0, 4.0)
    assert result["passed"] is True
    assert con.mock_calls == [call.close()]


@pytest.mark.parametrize("subcommand", ["spatial", "all"])
def test_unreadable_geometry_reason_is_printed_once(missing_column_file, subcommand):
    result = _invoke("check", subcommand, missing_column_file)
    _assert_no_traceback(result)
    assert result.exit_code == 1
    assert result.output.count("Name one with --geometry-column") == 1, result.output


def test_check_spatial_counts_the_unreadable_file_as_failed(missing_column_file, tmp_path):
    """Two files, so the multi-file summary shows how the error file was counted."""
    import shutil

    second = tmp_path / "second.parquet"
    shutil.copy(missing_column_file, second)
    result = _invoke("check", "spatial", str(tmp_path / "*.parquet"), "--all-files")
    _assert_no_traceback(result)
    assert result.exit_code == 1
    assert "2 failed" in result.output, result.output
    assert result.output.count("Name one with --geometry-column") == 2, result.output


def _point_z_m(order: str, z: bool, m: bool, srid: int | None, extended: bool) -> bytes:
    """``POINT``, with Z and M, as ISO WKB or as the extended WKB that PostGIS writes."""
    if extended:
        kind = 1 | z << 31 | m << 30 | (srid is not None) << 29
    else:
        kind = 1 + 1000 * z + 2000 * m
    prefix = struct.pack(order + "i", srid) if extended and srid is not None else b""
    ordinates = [1.0, 2.0, *[3.0] * z, *[4.0] * m]
    head = struct.pack(order + "BI", order == "<", kind)
    return head + prefix + struct.pack(f"{order}{len(ordinates)}d", *ordinates)


def _in_collection(point: bytes) -> bytes:
    """An ISO ``GEOMETRYCOLLECTION`` that holds an empty polygon and ``point``, all with its Z/M."""
    kind = struct.unpack("<I" if point[0] else ">I", point[1:5])[0]
    iso = (kind & 0x0FFFFFFF) // 1000 or (kind >> 31) + 2 * (kind >> 30 & 1)
    head = struct.pack("<BII", 1, 7 + 1000 * iso, 2)
    return head + struct.pack(">BII", 0, 3 + 1000 * iso, 0) + point


@settings(max_examples=100, deadline=None)
@given(
    st.lists(
        st.builds(
            _point_z_m,
            st.sampled_from("<>"),
            st.booleans(),
            st.booleans(),
            st.none() | st.integers(1, 2**31 - 1),
            st.booleans(),
        ),
        min_size=1,
        max_size=4,
    ),
    st.booleans(),
    st.sampled_from(["1.1.0", "2.0.0", None]),
)
def test_check_spec_passes_iso_wkb_and_fails_extended_wkb(values, nested, version):
    """Parquet requires ISO WKB. Extended WKB of a plain 2-D value is the same bytes."""
    extended = [
        row
        for row, wkb in enumerate(values)
        if struct.unpack("<I" if wkb[0] else ">I", wkb[1:5])[0] & 0xE0000000
    ]
    if nested:
        values = [_in_collection(point) for point in values]
    geo = {**_GEO_V11, "version": version, "columns": {"geometry": {"encoding": "WKB"}}}
    geometry = pa.array([None, *values], pa.binary())
    if version != "1.1.0":  # A Parquet GEOMETRY column, which DuckDB decodes as it reads.
        geometry = ga.wkb().wrap_array(geometry)
    table = pa.table({"geometry": geometry})
    if version:
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    with tempfile.TemporaryDirectory() as folder:
        path = f"{folder}/points.parquet"
        pq.write_table(table, path)
        result = validate_geoparquet(path, validate_data=True, sample_size=0)
    check = next(c for c in result.checks if c.name == "encoding_matches_data_geometry")
    if not extended:
        assert check.status is CheckStatus.PASSED, check.message
    else:
        assert check.status is CheckStatus.FAILED
        assert f"{len(extended)} of {len(values)} geometries" in check.message
        assert f"extended WKB (EWKB), first at row {extended[0] + 1} " in check.message


def test_a_geoarrow_column_beside_a_native_one_is_not_taken_for_wkb(tmp_path):
    coordinates = pa.StructArray.from_arrays([pa.array([1.0]), pa.array([2.0])], ["x", "y"])
    columns = {
        "geometry": ga.wkb().wrap_array(pa.array([_wkb_point(1, 2)])),
        "center": ga.point().wrap_array(coordinates),
    }
    pq.write_table(pa.table(columns), tmp_path / "in.parquet")
    result = validate_geoparquet(str(tmp_path / "in.parquet"), validate_data=True)
    assert [c.message for c in result.checks if c.status is CheckStatus.FAILED] == []
    assert "encoding_matches_data_geometry" in {c.name for c in result.checks}


def test_damaged_extended_wkb_is_reported_as_unparsable_only(tmp_path):
    values = [_point_z_m("<", True, False, 4326, True)[:-1], _wkb_point(1, 2)]
    path = _write_wkb_file(tmp_path / "cut.parquet", values, _GEO_V11)
    result = validate_geoparquet(path, validate_data=True)
    check = next(c for c in result.checks if c.name == "encoding_matches_data_geometry")
    assert (
        check.message.startswith("1 of 2 geometries do not match") and "EWKB" not in check.message
    )


def test_only_the_sampled_rows_are_searched_for_extended_wkb(tmp_path):
    values = [_wkb_point(1, 2)] * 3 + [_point_z_m("<", False, False, 4326, True)]
    path = _write_wkb_file(tmp_path / "late.parquet", values, _GEO_V11)
    assert find_extended_wkb(path, "geometry", 3).count == 0
    assert find_extended_wkb(path, "geometry", 4) == ExtendedWkb(1, 3, (4326,))


def test_convert_looks_for_srids_in_the_rows_check_spec_samples(tmp_path, caplog):
    """The scan must cost little next to the conversion, and give its memory back."""
    ewkb = _point_z_m("<", False, False, 32633, True)
    for name, rows in (("early", 999), ("late", 1000)):
        path = _write_wkb_file(
            tmp_path / f"{name}.parquet", [_wkb_point(1, 2)] * rows + [ewkb], _GEO_V11
        )
        caplog.clear()
        convert_to_geoparquet(path, str(tmp_path / "out.parquet"))
        assert ("name SRID 32633" in caplog.text) == (name == "early")

    released = Mock()
    with patch.object(pa, "default_memory_pool", return_value=Mock(release_unused=released)):
        find_extended_wkb(path, "geometry", 1)
    released.assert_called_once_with()


def test_a_remote_file_whose_bytes_cannot_be_read_says_so(monkeypatch):
    """gs:// has no fsspec backend here, and DuckDB alone cannot answer."""

    def refuse(*args, **options):
        raise ImportError("no reader for gs://")

    monkeypatch.setattr(geometry_detection, "open_url", refuse)
    found = find_extended_wkb("gs://bucket/x.parquet", "geometry")
    assert found == ExtendedWkb(unread="no reader for gs://")
    check = _wkb_encoding_verdict("n", "geometry", "WKB", GeometryPresence(2, 0, 0, None), found)
    assert check.status is CheckStatus.PASSED
    assert "extended WKB was not looked for: no reader for gs://" in check.message


@pytest.mark.parametrize("credentials", [True, False])
def test_a_file_on_a_custom_s3_endpoint_is_searched_there(
    tmp_path, isolated_aws, monkeypatch, credentials
):
    if credentials:
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    values = [_point_z_m("<", False, False, 4326, True)]
    data = Path(_write_wkb_file(tmp_path / "x.parquet", values, _GEO_V11)).read_bytes()
    with (
        fake_s3({"bkt/x.parquet": data}) as (endpoint, _),
        s3_config_scope({"s3_endpoint": endpoint, "s3_use_ssl": False, "s3_region": "us-east-1"}),
    ):
        assert find_extended_wkb("s3://bkt/x.parquet", "geometry") == ExtendedWkb(1, 0, (4326,))


def test_the_s3_options_of_a_run_reach_fsspec(monkeypatch):
    opened = MagicMock()
    monkeypatch.setattr("fsspec.open", opened)
    with s3_config_scope({"profile": "p", "s3_endpoint": "h:1", "s3_region": "r"}):
        for url in ("s3://b/x", "https://h/x"):
            for size in (None, 5):
                with open_url(url, s3_block_size=size):
                    pass
    s3 = {"profile": "p", "endpoint_url": "https://h:1", "client_kwargs": {"region_name": "r"}}
    assert [call.kwargs for call in opened.call_args_list] == [
        s3,
        {**s3, "default_block_size": 5},
        {},
        {},
    ]


@pytest.mark.parametrize("native", [False, True], ids=["listed", "native-unlisted"])
@pytest.mark.parametrize("eager", [False, True], ids=["file", "table"])
def test_the_relabel_command_is_offered_for_the_primary_geometry_only(
    tmp_path, caplog, eager, native
):
    geo = copy.deepcopy(_GEO_V11)
    geo["columns"]["centroid"] = {"encoding": "WKB", "geometry_types": []}
    columns = {
        "geometry": pa.array([_wkb_point(1, 2)]),
        "centroid": pa.array([_point_z_m("<", False, False, 32633, True)]),
    }
    if native:
        table = pa.table({name: ga.wkb().wrap_array(col) for name, col in columns.items()})
    else:
        table = pa.table(columns).replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, tmp_path / "in.parquet")
    if eager:
        gpio.convert(str(tmp_path / "in.parquet"))
    else:
        convert_to_geoparquet(str(tmp_path / "in.parquet"), str(tmp_path / "out.parquet"))
    (said,) = [r.getMessage() for r in caplog.records if "SRID" in r.getMessage()]
    assert "'centroid' name SRID 32633" in said and "reproject" not in said


@pytest.mark.parametrize("eager", [False, True], ids=["file", "table"])
@pytest.mark.parametrize(
    ("crs", "srids", "says"),
    [
        ("absent", [4326], None),
        ("EPSG:32633", [32633, None], None),
        ("EPSG:7415", [7415], None),
        ("EPSG:7415", [28992], None),
        ("EPSG:4979", [4979], None),
        ("no id", [32633], None),
        ("EPSG:32633", [999999], "name SRID 999999, but the file declares EPSG:32633"),
        ("EPSG:32633", [4326], "name SRID 4326, but the file declares EPSG:32633"),
        ("EPSG:32633", [3857, 32633], "name SRIDs 3857, 32633, but the file declares EPSG:32633"),
        ("absent", [32633], "name SRID 32633, but the file declares no other CRS"),
        (None, [32633], "name SRID 32633, but the file does not say which CRS it uses"),
    ],
)
def test_convert_never_drops_an_srid_without_a_word(tmp_path, caplog, crs, srids, says, eager):
    column = {"encoding": "WKB", "geometry_types": []}
    if crs != "absent":
        column["crs"] = crs and projjson_for_label("EPSG:32633" if crs == "no id" else crs)
    if crs == "no id":
        del column["crs"]["id"]
    geo = {**_GEO_V11, "columns": {"geometry": column}}
    values = [_point_z_m("<", False, False, srid, True) for srid in srids]
    path = _write_wkb_file(tmp_path / "in.parquet", values, geo)
    check = validate_geoparquet(path, validate_data=True)
    named = next(c for c in check.checks if c.name == "encoding_matches_data_geometry").message
    assert all(str(srid) in named for srid in srids if srid)

    if eager:
        gpio.convert(path)
    else:
        convert_to_geoparquet(path, str(tmp_path / "out.parquet"))
    warnings = [r.getMessage() for r in caplog.records if "SRID" in r.getMessage()]
    assert len(warnings) == (says is not None)
    if says:
        assert says in warnings[0]
        hint = f"--src-crs EPSG:{srids[0]} --dst-crs EPSG:{srids[0]}"
        assert (hint in warnings[0]) == (len(srids) == 1 and srids != [999999])
