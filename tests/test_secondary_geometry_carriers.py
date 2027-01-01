"""Every write strategy must give a SECONDARY geometry column the right carrier.
Validation applies the same per-version rules to every column in `geo["columns"]`.
"""

import hashlib
import json
import struct
import subprocess
import sys
import textwrap

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from geoparquet_io.core.validate import validate_geoparquet
from geoparquet_io.core.write_funnels import write_parquet_with_metadata
from geoparquet_io.core.write_strategies import WriteStrategy, WriteStrategyFactory
from geoparquet_io.core.write_strategies.base import resolve_geometry_columns

STRATEGIES = ["duckdb-kv", "in-memory", "streaming", "disk-rewrite"]


def _wkb_point(x: float, y: float) -> bytes:
    return struct.pack("<BI2d", 1, 1, x, y)


def _geo_dict() -> dict:
    return {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {"encoding": "WKB", "geometry_types": ["Point"]},
            "geom2": {"encoding": "WKB", "geometry_types": ["Point"]},
        },
    }


def _geometry_info() -> dict:
    geo = _geo_dict()
    return {
        "primary": "geometry",
        "secondary": ["geom2"],
        "metadata": {"geom2": geo["columns"]["geom2"]},
    }


@pytest.fixture
def two_geometry_source(tmp_path):
    """A file declaring two WKB geometry columns."""
    path = tmp_path / "two_geom.parquet"
    table = pa.table(
        {
            "id": [1, 2],
            "geometry": [_wkb_point(1.0, 2.0), _wkb_point(3.0, 4.0)],
            "geom2": [_wkb_point(5.0, 6.0), _wkb_point(7.0, 8.0)],
        }
    )
    pq.write_table(table.replace_schema_metadata({b"geo": json.dumps(_geo_dict()).encode()}), path)
    return str(path)


def _carriers(path: str) -> dict[str, str]:
    """Physical carrier per geometry column: "native" or the Parquet physical type.
    Read without the spatial extension, so the answer is the file's own schema.
    """
    con = get_duckdb_connection(load_spatial=False)
    try:
        rows = con.execute(
            f"SELECT name, type, logical_type FROM parquet_schema('{path}')"
        ).fetchall()
    finally:
        con.close()
    return {
        name: "native" if (logical and "Geometry" in str(logical)) else str(typ).lower()
        for name, typ, logical in rows
        if name in ("geometry", "geom2")
    }


def _failed_checks(path: str) -> list[str]:
    """Validator failures, minus `native_geo_stats_contains_data_*` on win32.
    That check fails there for any native GEOMETRY column, whatever wrote it.
    """
    failed = sorted(
        {c.name for c in validate_geoparquet(path).checks if c.status.value == "failed"}
    )
    if sys.platform == "win32":
        failed = [f for f in failed if not f.startswith("native_geo_stats_contains_data")]
    return failed


def _write_via_query(source: str, out: str, version: str, strategy: str) -> None:
    con = get_duckdb_connection(load_spatial=True)
    try:
        metadata, _ = get_parquet_metadata(source)
        write_parquet_with_metadata(
            con,
            f"SELECT * FROM read_parquet('{source}')",
            out,
            original_metadata=metadata,
            geoparquet_version=version,
            write_strategy=strategy,
            input_file=source,
            geometry_info=_geometry_info(),
        )
    finally:
        con.close()


class TestSecondaryCarrierMatchesTheTargetVersion:
    """The carrier decision is per version and applies to every geometry column."""

    @pytest.mark.parametrize("strategy", STRATEGIES)
    @pytest.mark.parametrize("version", ["1.0"])
    def test_v1x_writes_plain_wkb_for_both_columns(
        self, strategy, version, two_geometry_source, tmp_path
    ):
        """1.0/1.1 require plain BYTE_ARRAY WKB for every column in geo["columns"]."""
        out = str(tmp_path / f"{strategy}_{version}.parquet")

        _write_via_query(two_geometry_source, out, version, strategy)

        carriers = _carriers(out)
        assert carriers["geometry"] == "byte_array"
        assert carriers["geom2"] == "byte_array", (
            f"{strategy} gave the secondary column a {carriers['geom2']} carrier in a "
            f"{version} file"
        )

    @pytest.mark.parametrize("strategy", STRATEGIES)
    @pytest.mark.parametrize("version", ["1.0"])
    def test_v1x_output_is_valid(self, strategy, version, two_geometry_source, tmp_path):
        """The file a native secondary produced failed version_features_match."""
        out = str(tmp_path / f"valid_{strategy}_{version}.parquet")

        _write_via_query(two_geometry_source, out, version, strategy)

        assert _failed_checks(out) == []


class TestSecondaryCarrierOnTheTableEntryPoint:
    """``write_from_table`` gets no ``geometry_info`` — the names come from the table."""

    @staticmethod
    def _table_with_extension_secondary():
        """A table whose SECONDARY column already carries the geoarrow extension type.
        PyArrow writes it as a native Parquet GEOMETRY logical type, which is illegal below 2.0.
        """
        import geoarrow.pyarrow as ga

        table = pa.table(
            {
                "id": [1, 2],
                "geometry": pa.array(
                    [_wkb_point(1.0, 2.0), _wkb_point(3.0, 4.0)], type=pa.binary()
                ),
                "geom2": ga.as_wkb(
                    pa.array([_wkb_point(5.0, 6.0), _wkb_point(7.0, 8.0)], type=pa.binary())
                ),
            }
        )
        return table.replace_schema_metadata({b"geo": json.dumps(_geo_dict()).encode()})

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_extension_typed_secondary_is_written_as_plain_wkb_at_1_1(self, strategy, tmp_path):
        out = str(tmp_path / f"table_{strategy}.parquet")
        table = self._table_with_extension_secondary()
        assert table.schema.field("geom2").type.extension_name == "geoarrow.wkb"

        WriteStrategyFactory.get_strategy(WriteStrategy(strategy)).write_from_table(
            table=table,
            output_path=out,
            geometry_column="geometry",
            geoparquet_version="1.1",
            compression="ZSTD",
            compression_level=None,
            row_group_size_mb=None,
            row_group_rows=None,
            verbose=False,
        )

        assert _carriers(out)["geom2"] == "byte_array", (
            f"{strategy} carried the geoarrow extension type into a 1.1 file"
        )
        assert _failed_checks(out) == []

    @staticmethod
    def _table_with_metadata_only_secondary():
        """The same table, with the extension name carried in FIELD METADATA only.
        gpio's ``add`` operations return this shape; DuckDB still registers it as GEOMETRY.
        """
        marker = {
            b"ARROW:extension:name": b"geoarrow.wkb",
            b"ARROW:extension:metadata": b"{}",
        }
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("geometry", pa.large_binary(), metadata=marker),
                pa.field("geom2", pa.large_binary(), metadata=marker),
            ],
            metadata={b"geo": json.dumps(_geo_dict()).encode()},
        )
        return pa.table(
            {
                "id": [1, 2],
                "geometry": [_wkb_point(1.0, 2.0), _wkb_point(3.0, 4.0)],
                "geom2": [_wkb_point(5.0, 6.0), _wkb_point(7.0, 8.0)],
            },
            schema=schema,
        )

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_metadata_only_secondary_is_written_as_plain_wkb_at_1_1(self, strategy, tmp_path):
        out = str(tmp_path / f"meta_only_{strategy}.parquet")
        table = self._table_with_metadata_only_secondary()
        assert getattr(table.schema.field("geom2").type, "extension_name", None) is None

        WriteStrategyFactory.get_strategy(WriteStrategy(strategy)).write_from_table(
            table=table,
            output_path=out,
            geometry_column="geometry",
            geoparquet_version="1.1",
            compression="ZSTD",
            compression_level=None,
            row_group_size_mb=None,
            row_group_rows=None,
            verbose=False,
        )

        assert _carriers(out)["geom2"] == "byte_array", (
            f"{strategy} carried a metadata-declared geoarrow column into a 1.1 file"
        )
        assert _failed_checks(out) == []

    @staticmethod
    def _table_with_plain_binary_secondary():
        """The same table with NO extension marker anywhere on the secondary.
        It is already the canonical plain ``binary`` carrier, so the writer must leave it alone.
        """
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("geometry", pa.binary()),
                pa.field("geom2", pa.binary()),
            ],
            metadata={b"geo": json.dumps(_geo_dict()).encode()},
        )
        return pa.table(
            {
                "id": [1, 2],
                "geometry": [_wkb_point(1.0, 2.0), _wkb_point(3.0, 4.0)],
                "geom2": [_wkb_point(5.0, 6.0), _wkb_point(7.0, 8.0)],
            },
            schema=schema,
        )

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_unmarked_plain_binary_secondary_is_left_alone_at_1_1(self, strategy, tmp_path):
        out = str(tmp_path / f"unmarked_{strategy}.parquet")
        table = self._table_with_plain_binary_secondary()
        assert table.schema.field("geom2").metadata is None

        WriteStrategyFactory.get_strategy(WriteStrategy(strategy)).write_from_table(
            table=table,
            output_path=out,
            geometry_column="geometry",
            geoparquet_version="1.1",
            compression="ZSTD",
            compression_level=None,
            row_group_size_mb=None,
            row_group_rows=None,
            verbose=False,
        )

        assert _carriers(out)["geom2"] == "byte_array", (
            f"{strategy} changed the carrier of an already-canonical secondary column"
        )
        assert pq.read_table(out).column("geom2").to_pylist() == [
            _wkb_point(5.0, 6.0),
            _wkb_point(7.0, 8.0),
        ]
        assert _failed_checks(out) == []

    @staticmethod
    def _table_with_native_geoarrow_point_secondary():
        """A secondary in the GeoArrow ``point`` encoding, as a struct plus a field-metadata marker.
        Those are NOT WKB bytes: casting them to ``binary`` raises ``ArrowNotImplementedError``.
        """
        geo = _geo_dict()
        geo["columns"]["geom2"] = {"encoding": "point", "geometry_types": ["Point"]}
        point_type = pa.struct([pa.field("x", pa.float64()), pa.field("y", pa.float64())])
        schema = pa.schema(
            [
                pa.field("id", pa.int64()),
                pa.field("geometry", pa.binary()),
                pa.field(
                    "geom2",
                    point_type,
                    metadata={
                        b"ARROW:extension:name": b"geoarrow.point",
                        b"ARROW:extension:metadata": b"{}",
                    },
                ),
            ],
            metadata={b"geo": json.dumps(geo).encode()},
        )
        return pa.table(
            {
                "id": [1, 2],
                "geometry": [_wkb_point(1.0, 2.0), _wkb_point(3.0, 4.0)],
                "geom2": pa.array([{"x": 5.0, "y": 6.0}, {"x": 7.0, "y": 8.0}], type=point_type),
            },
            schema=schema,
        )

    def test_native_geoarrow_point_secondary_is_not_cast_to_binary(self, tmp_path):
        """duckdb-kv must not force a non-WKB geoarrow carrier through a binary cast."""
        out = str(tmp_path / "native_point_secondary.parquet")
        table = self._table_with_native_geoarrow_point_secondary()

        WriteStrategyFactory.get_strategy(WriteStrategy.DUCKDB_KV).write_from_table(
            table=table,
            output_path=out,
            geometry_column="geometry",
            geoparquet_version="1.1",
            compression="ZSTD",
            compression_level=None,
            row_group_size_mb=None,
            row_group_rows=None,
            verbose=False,
        )

        written = pq.read_table(out)
        assert pa.types.is_struct(written.schema.field("geom2").type)
        assert written.column("geom2").to_pylist() == [
            {"x": 5.0, "y": 6.0},
            {"x": 7.0, "y": 8.0},
        ]


_DETERMINISM_SCRIPT = textwrap.dedent(
    """
    import json, struct, sys
    source, out, do_import = sys.argv[1], sys.argv[2], sys.argv[3] == "import"
    if do_import:
        import geoarrow.pyarrow  # noqa: F401
    from geoparquet_io.core.common import get_parquet_metadata
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection
    from geoparquet_io.core.write_funnels import write_parquet_with_metadata

    con = get_duckdb_connection(load_spatial=True)
    metadata, _ = get_parquet_metadata(source)
    write_parquet_with_metadata(
        con,
        "SELECT * FROM read_parquet('" + source + "')",
        out,
        original_metadata=metadata,
        geoparquet_version=sys.argv[4],
        write_strategy=sys.argv[5],
        input_file=source,
        geometry_info={
            "primary": "geometry",
            "secondary": ["geom2"],
            "metadata": {"geom2": {"encoding": "WKB", "geometry_types": ["Point"]}},
        },
    )
    con.close()
    """
)


# ``duckdb-kv`` writes the column with DuckDB's ``COPY``: no Arrow extension type is built, so
# the process's geoarrow registration cannot reach it.
@pytest.mark.parametrize("strategy", [s for s in STRATEGIES if s != "duckdb-kv"])
@pytest.mark.parametrize("version", ["1.1", "2.0"])
def test_secondary_carrier_is_independent_of_geoarrow_import(
    strategy, version, two_geometry_source, tmp_path
):
    """Same input, same bytes out, whatever the process imported.
    Runs in subprocesses, because geoarrow's extension registration cannot be undone.
    """
    outputs = {}
    for label in ("clean", "import"):
        out = tmp_path / f"{strategy}_{version}_{label}.parquet"
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                _DETERMINISM_SCRIPT,
                two_geometry_source,
                str(out),
                label,
                version,
                strategy,
            ],
            capture_output=True,
            text=True,
            stdin=subprocess.DEVNULL,
            timeout=300,
        )
        assert result.returncode == 0, f"subprocess failed:\n{result.stderr}"
        outputs[label] = out

    clean, imported = outputs["clean"], outputs["import"]
    assert (
        hashlib.sha256(clean.read_bytes()).hexdigest()
        == hashlib.sha256(imported.read_bytes()).hexdigest()
    ), (
        f"{strategy} at {version} is import-state dependent: clean wrote "
        f"{_carriers(str(clean))}, after importing geoarrow.pyarrow it wrote "
        f"{_carriers(str(imported))}"
    )
    assert _failed_checks(str(clean)) == []


class TestResolveGeometryColumns:
    """The one place every strategy asks "which columns are geometry?"."""

    def test_primary_only(self):
        assert resolve_geometry_columns("geometry") == {"geometry"}

    def test_includes_secondaries_from_geometry_info(self):
        info = {"primary": "geometry", "secondary": ["geom2", "geom3"], "metadata": {}}
        assert resolve_geometry_columns("geometry", info) == {"geometry", "geom2", "geom3"}

    def test_includes_columns_named_only_in_geo_metadata(self):
        assert resolve_geometry_columns("geometry", None, _geo_dict()) == {"geometry", "geom2"}

    def test_geometry_info_wins_when_geo_metadata_is_absent(self):
        """parquet-geo-only writes no geo metadata, so the names must come from geometry_info."""
        info = {"primary": "geometry", "secondary": ["geom2"], "metadata": {}}
        assert resolve_geometry_columns("geometry", info, None) == {"geometry", "geom2"}

    def test_tolerates_empty_inputs(self):
        assert resolve_geometry_columns("geometry", {}, {}) == {"geometry"}
        assert resolve_geometry_columns("geometry", {"secondary": None}, None) == {"geometry"}


class TestCarrierHelperDefensivePaths:
    """The error and empty-input branches of the helpers this PR adds or fixes."""

    def test_sanitized_carried_geo_handles_every_absent_shape(self):
        from geoparquet_io.core.geo_metadata import sanitized_carried_geo

        assert sanitized_carried_geo(None) == {}
        assert sanitized_carried_geo({}) == {}
        assert sanitized_carried_geo({b"other": b"x"}) == {}

    def test_sanitized_carried_geo_accepts_a_str_key(self):
        from geoparquet_io.core.geo_metadata import sanitized_carried_geo

        assert sanitized_carried_geo({"geo": json.dumps(_geo_dict())})["primary_column"] == (
            "geometry"
        )

    @pytest.mark.parametrize(
        "raw",
        [b"{not json", b"\xff\xfe not utf8", b'"a string, not an object"', b"[1, 2]"],
        ids=["bad_json", "bad_utf8", "json_string", "json_list"],
    )
    def test_sanitized_carried_geo_swallows_unreadable_values(self, raw):
        """An unreadable geo key must not break a write; it warns and names no columns."""
        from geoparquet_io.core.geo_metadata import sanitized_carried_geo

        assert sanitized_carried_geo({b"geo": raw}) == {}

    def test_strip_geoarrow_returns_the_table_when_conversion_fails(self, monkeypatch):
        """A conversion failure must leave the table alone, not raise mid-write."""
        import geoarrow.pyarrow as ga

        from geoparquet_io.core import arrow_geo_metadata

        table = pa.table(
            {"geometry": ga.as_wkb(pa.array([_wkb_point(1.0, 2.0)], type=pa.binary()))}
        )
        monkeypatch.setattr(
            "geoparquet_io.core.write_strategies.arrow_streaming._to_plain_wkb_array",
            lambda array: (_ for _ in ()).throw(ValueError("boom")),
        )

        result = arrow_geo_metadata._strip_geoarrow_to_plain_wkb(table, "geometry", verbose=True)

        assert result is table

    def test_canonicalize_skips_a_column_it_cannot_convert(self, monkeypatch):
        """Same contract for the field-metadata canonicalization pass."""
        from geoparquet_io.core import arrow_geo_metadata

        field = pa.field(
            "geometry", pa.large_binary(), metadata={b"ARROW:extension:name": b"geoarrow.wkb"}
        )
        table = pa.Table.from_arrays(
            [pa.array([_wkb_point(1.0, 2.0)], type=pa.large_binary())],
            schema=pa.schema([field]),
        )
        monkeypatch.setattr(
            "geoparquet_io.core.write_strategies.arrow_streaming._to_plain_wkb_array",
            lambda array: (_ for _ in ()).throw(ValueError("boom")),
        )

        result = arrow_geo_metadata._canonicalize_wkb_columns(table, {"geometry"}, verbose=True)

        assert result.schema.field("geometry").type == pa.large_binary()

    def test_canonicalize_is_a_no_op_when_nothing_needs_changing(self):
        from geoparquet_io.core.arrow_geo_metadata import _canonicalize_wkb_columns

        table = pa.table({"geometry": pa.array([_wkb_point(1.0, 2.0)], type=pa.binary())})

        assert _canonicalize_wkb_columns(table, {"geometry"}) is table

    def test_a_declared_column_missing_from_the_table_is_skipped(self, tmp_path):
        """geo metadata can name a column a projection has already dropped."""
        from geoparquet_io.core.arrow_geo_metadata import _apply_geoparquet_metadata

        table = pa.table(
            {
                "id": [1],
                "geometry": pa.array([_wkb_point(1.0, 2.0)], type=pa.binary()),
            }
        ).replace_schema_metadata({b"geo": json.dumps(_geo_dict()).encode()})

        result = _apply_geoparquet_metadata(
            table,
            geometry_column="geometry",
            geoparquet_version="1.1",
            geometry_info=_geometry_info(),
        )

        assert result.column_names == ["id", "geometry"]


class TestNonGeometryColumnsNamedAsGeometry:
    """A declared geometry column is not always one DuckDB reads as GEOMETRY.
    ``ST_AsWKB(BLOB)`` does not bind, and ``ST_AsWKB(VARCHAR)`` reinterprets text as WKT.
    """

    def test_blob_and_text_secondaries_are_left_alone(self):
        from geoparquet_io.core.duckdb_utils import _wrap_query_with_blob_conversion

        con = get_duckdb_connection()
        con.execute(
            "CREATE TABLE t AS SELECT 1 AS id, ST_Point(1, 2) AS geometry, "
            "'x'::BLOB AS already_wkb, 42 AS not_geometry, 'POINT(3 4)' AS text_col"
        )
        query = _wrap_query_with_blob_conversion(
            "SELECT * FROM t",
            "geometry",
            con,
            secondary_columns=["already_wkb", "not_geometry", "text_col"],
        )

        # Only the real GEOMETRY column is rewritten.
        assert 'ST_AsWKB("geometry")' in query
        for untouched in ("already_wkb", "not_geometry", "text_col"):
            assert f'ST_AsWKB("{untouched}")' not in query

        result = con.sql(query).arrow().read_all()
        assert result.column("already_wkb").to_pylist() == [b"x"]
        assert result.column("not_geometry").to_pylist() == [42]
        assert result.column("text_col").to_pylist() == ["POINT(3 4)"]


class TestSchemaCarriedCrsSurvives:
    """A geo block may omit ``crs``; the schema type is still authoritative at 2.0."""

    def test_crs_carried_only_by_the_schema_type_is_not_cleared(self, tmp_path):
        import geoarrow.pyarrow as ga

        from geoparquet_io.core.write_funnels import write_geoparquet_table

        projected = {
            "type": "ProjectedCRS",
            "name": "WGS 84 / Pseudo-Mercator",
            "id": {"authority": "EPSG", "code": 3857},
        }
        base = ga.as_wkb(pa.array([_wkb_point(1.0, 2.0)], type=pa.binary()))
        with_crs = pa.ExtensionArray.from_storage(base.type.with_crs(projected), base.storage)
        assert with_crs.type.crs is not None, "fixture must carry a CRS to be meaningful"

        geo = {
            "version": "2.0.0",
            "primary_column": "geometry",
            "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
        }
        table = pa.table(
            {"id": [1], "geometry": pa.chunked_array([with_crs])}
        ).replace_schema_metadata({b"geo": json.dumps(geo).encode()})

        out = tmp_path / "projected.parquet"
        write_geoparquet_table(table, str(out), geoparquet_version="2.0")

        written = pq.ParquetFile(str(out)).schema_arrow.field("geometry")
        assert "3857" in str(written.type.crs), (
            f"the schema type's CRS was cleared, leaving {written.type.crs!r}"
        )


class TestMalformedCarriedColumns:
    """A carried ``geo`` block is arbitrary JSON from someone else's file."""

    @pytest.mark.parametrize(
        "columns",
        [None, ["geometry"], "geometry", {"geometry": "WKB"}],
        ids=["null", "list", "string", "dict_of_non_dict"],
    )
    def test_a_malformed_columns_value_does_not_reach_the_carrier_logic(self, columns):
        from geoparquet_io.core.geo_metadata import sanitized_carried_geo

        raw = {"version": "1.1.0", "primary_column": "geometry", "columns": columns}
        parsed = sanitized_carried_geo({b"geo": json.dumps(raw).encode()})

        # Either dropped entirely or reduced to the dict-valued entries, so that
        # `columns[name]["crs"]` downstream cannot raise.
        entries = parsed.get("columns", {})
        assert isinstance(entries, dict)
        assert all(isinstance(entry, dict) for entry in entries.values())
        assert resolve_geometry_columns("geometry", None, parsed) == {"geometry"}
