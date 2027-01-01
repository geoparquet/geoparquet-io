"""Every write path declares the same covering for the same input.
Covers ``Table.write``, the 2.0 fast path and the stdout stream.
"""

from __future__ import annotations

import io
import json
import sys
from pathlib import Path
from unittest import mock

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
import pytest

from tests.conftest import COUNTRY_PARTITION_DIR, PLACES_TEST_FILE
from tests.fix_output_oracle import covering_of, run_cli, spec_failures

#: Every strategy ``Table.write`` accepts, default first.
STRATEGIES = ["duckdb-kv", "streaming", "disk-rewrite", "in-memory"]


def geo_block_of(path: Path) -> dict:
    meta = pq.read_metadata(str(path)).metadata or {}
    return json.loads(meta[b"geo"].decode("utf-8")) if b"geo" in meta else {}


def bbox_covering_column(path: Path) -> str | None:
    """The column the output's primary ``covering.bbox`` names, or None."""
    covering = covering_of(path) or {}
    bbox = covering.get("bbox")
    return bbox["xmin"][0] if isinstance(bbox, dict) and "xmin" in bbox else None


def bbox_covering_columns(path: Path) -> set[str]:
    """Every column named by a ``covering.bbox`` in the output's block, secondaries included."""
    found = set()
    for col_meta in (geo_block_of(path).get("columns") or {}).values():
        bbox = ((col_meta or {}).get("covering") or {}).get("bbox")
        if isinstance(bbox, dict) and "xmin" in bbox:
            found.add(bbox["xmin"][0])
    return found


class TestTableWriteKeepsADeclaredCovering:
    """``Table.write`` keeps a covering over a column of any name, though it passes no metadata."""

    # The default strategy is the documented call; a non-self-evident name on
    # every strategy is ``test_a_gdal_style_covering_survives``.
    @pytest.mark.parametrize("strategy", ["duckdb-kv"])
    def test_the_documented_add_bbox_call_keeps_its_column(
        self, buildings_test_file, strategy, tmp_path
    ):
        """``docs/guide/add.md``: ``add_bbox(column_name='bounds').write(...)`` keeps ``bounds``.
        The input has no bbox column, so no self-evident name can stand in for it.
        """
        import geoparquet_io as gpio

        out = tmp_path / f"{strategy}.parquet"
        gpio.read(str(buildings_test_file)).add_bbox(column_name="bounds").write(
            str(out), write_strategy=strategy
        )

        assert bbox_covering_column(out) == "bounds"
        assert spec_failures(out) == {}

    def test_the_default_strategy_keeps_it(self, buildings_test_file, tmp_path):
        """The documented call says nothing about a strategy, so the default decides."""
        import geoparquet_io as gpio

        out = tmp_path / "default.parquet"
        gpio.read(str(buildings_test_file)).add_bbox(column_name="bounds").write(str(out))

        assert bbox_covering_column(out) == "bounds"
        assert spec_failures(out) == {}

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_a_table_with_no_block_at_all_still_declares_its_bbox(self, strategy, tmp_path):
        """A table with a bbox struct and no ``geo`` block still declares the covering."""
        import geoparquet_io as gpio

        csv = tmp_path / "plain.csv"
        csv.write_text("name,lat,lon\na,1.0,2.0\nb,3.0,4.0\n")
        out = tmp_path / f"csv_{strategy}.parquet"

        with_bbox = gpio.convert(str(csv), lat_column="lat", lon_column="lon").add_bbox()
        table = gpio.Table(with_bbox.table.replace_schema_metadata(None), "geometry")
        assert table._table.schema.metadata is None, "the fixture must carry no block of its own"
        table.write(str(out), write_strategy=strategy)

        assert bbox_covering_column(out) == "bbox"
        assert spec_failures(out) == {}

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_a_gdal_style_covering_survives(self, gdal_style_covering, strategy, tmp_path):
        """GDAL writes ``geometry_bbox``; nothing but the input's block vouches for it."""
        import geoparquet_io as gpio

        out = tmp_path / f"gdal_{strategy}.parquet"
        gpio.read(str(gdal_style_covering)).write(str(out), write_strategy=strategy)

        assert bbox_covering_column(out) == "geometry_bbox"
        assert spec_failures(out) == {}

    # Merging the entries is the composer's (one call for every strategy, which
    # the gdal case above shows each strategy reaches).
    @pytest.mark.parametrize("strategy", ["duckdb-kv"])
    def test_an_index_entry_beside_it_survives_too(self, quadkey_file, strategy, tmp_path):
        """``covering`` holds one entry per kind; carrying it must not lose the others."""
        import geoparquet_io as gpio

        out = tmp_path / f"qk_{strategy}.parquet"
        gpio.read(str(quadkey_file)).write(str(out), write_strategy=strategy)

        covering = covering_of(out) or {}
        assert set(covering) == {"bbox", "quadkey"}, covering
        assert spec_failures(out) == {}

    @pytest.mark.parametrize("strategy", ["streaming"])
    def test_an_illegal_declared_covering_is_still_dropped(
        self, overture_order_covering, strategy, tmp_path
    ):
        """Carrying the input's block is not a way around the struct-shape gate."""
        import geoparquet_io as gpio

        out = tmp_path / f"illegal_{strategy}.parquet"
        gpio.read(str(overture_order_covering)).write(str(out), write_strategy=strategy)

        assert covering_of(out) is None
        assert spec_failures(out) == {}


class TestTheFastPathKeepsALegalCoveringAfterInvalidation:
    """A 2.0 input keeps its declared bbox covering through a filter that voids its stats."""

    # --where and --bbox take the same branch of ``_stale_stat_columns`` as --limit.
    @pytest.mark.parametrize(("flag", "value"), [("--limit", "10")], ids=["limit"])
    def test_extract_keeps_it(self, v2_with_declared_covering, flag, value, tmp_path):
        out = tmp_path / "extracted.parquet"

        run_cli("extract", "geoparquet", v2_with_declared_covering, out, flag, value)

        assert bbox_covering_column(out) == "bbox"
        assert "Point" in geo_block_of(out)["columns"]["geometry"]["geometry_types"]
        assert spec_failures(out) == {}

    def test_check_bbox_stops_calling_the_column_undeclared(
        self, v2_with_declared_covering, tmp_path
    ):
        """The user-visible symptom, before and after."""
        out = tmp_path / "extracted.parquet"
        run_cli("extract", "geoparquet", v2_with_declared_covering, out, "--limit", "10")

        output = run_cli("check", "bbox", out)

        assert "not declared in 'covering'" not in output, output

    @pytest.mark.parametrize(
        ("command", "extra"),
        [("quadkey", ["--auto"]), ("kdtree", ["--partitions", "2"])],
    )
    def test_partition_keeps_it(self, v2_with_declared_covering, command, extra, tmp_path):
        destination = tmp_path / command
        run_cli("partition", command, v2_with_declared_covering, destination, *extra)

        written = sorted(destination.rglob("*.parquet"))
        assert written, "the partition wrote nothing, so nothing is measured"
        for part in written:
            assert bbox_covering_column(part) == "bbox", part
            assert spec_failures(part) == {}, part

    def test_an_unfiltered_copy_keeps_it_too(self, v2_with_declared_covering, tmp_path):
        """The control: nothing invalidated, so the carry never declined here."""
        out = tmp_path / "copy.parquet"
        run_cli("extract", "geoparquet", v2_with_declared_covering, out)

        assert bbox_covering_column(out) == "bbox"

    def test_write_memory_is_honoured_on_the_rewrite(self, v2_with_declared_covering, tmp_path):
        """``--write-memory`` is honoured when keeping the covering forces a rewrite."""
        out = tmp_path / "wm_streaming.parquet"

        output = run_cli(
            "extract",
            "geoparquet",
            v2_with_declared_covering,
            out,
            "--limit",
            "10",
            "--write-strategy",
            "streaming",
            "--write-memory",
            "2GB",
            "--verbose",
        )

        assert "DuckDB memory limit: 2GB" in output, output
        assert bbox_covering_column(out) == "bbox"
        assert spec_failures(out) == {}


class TestASecondaryColumnsIllegalCoveringIsGatedEverywhere:
    """The struct-shape gate runs per *column* on every path, not only for the primary."""

    ILLEGAL_STRUCT = "boundary_extent"

    def test_the_fast_path_drops_it(self, v2_with_illegal_secondary_covering, tmp_path):
        """A 2.0 unfiltered extract: DuckDB's block is replaced by the input's."""
        out = tmp_path / "fast.parquet"
        run_cli("extract", "geoparquet", v2_with_illegal_secondary_covering, out)

        assert self.ILLEGAL_STRUCT not in bbox_covering_columns(out)
        assert spec_failures(out) == {}

    @pytest.mark.parametrize("strategy", STRATEGIES)
    def test_every_rewrite_strategy_drops_it(
        self, v2_with_illegal_secondary_covering, strategy, tmp_path
    ):
        """1.1 output, so every strategy rebuilds the block from the input's."""
        out = tmp_path / f"{strategy}.parquet"
        run_cli(
            "extract",
            "geoparquet",
            v2_with_illegal_secondary_covering,
            out,
            "--geoparquet-version",
            "1.1",
            "--write-strategy",
            strategy,
        )

        assert self.ILLEGAL_STRUCT not in bbox_covering_columns(out)
        assert spec_failures(out) == {}


class TestACoveringNamingAnAbsentColumnIsPrunedOnEveryPath:
    """Every path, ``write_geoparquet_table`` included, prunes a covering on an absent column."""

    ABSENT = "missing_bbox_col"

    @pytest.fixture
    def table_declaring_an_absent_bbox_column(self) -> pa.Table:
        # POINT(0 0) as little-endian WKB: byte order, type 1, two zero doubles.
        point = pa.array([bytes.fromhex("01" + "01000000" + "00" * 16)], type=pa.binary())
        table = pa.table([point, pa.array([1], type=pa.int32())], names=["geometry", "id"])
        geo = {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "geometry_types": ["Point"],
                    "covering": {
                        "bbox": {
                            axis: [self.ABSENT, axis] for axis in ("xmin", "ymin", "xmax", "ymax")
                        }
                    },
                }
            },
        }
        return table.replace_schema_metadata({b"geo": json.dumps(geo).encode("utf-8")})

    def test_the_arrow_table_funnel_prunes_it(
        self, table_declaring_an_absent_bbox_column, tmp_path
    ):
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        out = tmp_path / "funnel.parquet"
        write_geoparquet_table(
            table_declaring_an_absent_bbox_column, str(out), geometry_column="geometry"
        )

        assert self.ABSENT not in bbox_covering_columns(out)
        assert spec_failures(out) == {}

    # The prune runs in ``write_parquet_with_metadata`` before a strategy is chosen.
    @pytest.mark.parametrize("strategy", ["duckdb-kv"])
    def test_the_duckdb_funnel_already_pruned_it(
        self, table_declaring_an_absent_bbox_column, strategy, tmp_path
    ):
        """The parity the table funnel now matches."""
        source = tmp_path / "src.parquet"
        pq.write_table(table_declaring_an_absent_bbox_column, str(source))
        out = tmp_path / f"{strategy}.parquet"
        run_cli(
            "extract",
            "geoparquet",
            source,
            out,
            "--geoparquet-version",
            "1.1",
            "--write-strategy",
            strategy,
        )

        assert self.ABSENT not in bbox_covering_columns(out)
        assert spec_failures(out) == {}


class TestTheStdoutStreamIsGatedLikeAFileWrite:
    """The stdout stream drops a covering with no ``bbox`` member, exactly as a file write does.
    geopandas cannot open a file that carries one.
    """

    @staticmethod
    def _stream(monkeypatch, input_file, **kwargs) -> pa.Table:
        from geoparquet_io.core.extract import extract

        buffer = io.BytesIO()
        fake_stdout = mock.MagicMock()
        fake_stdout.buffer = buffer
        fake_stdout.isatty.return_value = False
        monkeypatch.setattr(sys, "stdout", fake_stdout)
        extract(str(input_file), "-", **kwargs)
        return ipc.open_stream(io.BytesIO(buffer.getvalue())).read_all()

    @staticmethod
    def _covering(table: pa.Table) -> dict | None:
        geo = json.loads((table.schema.metadata or {})[b"geo"].decode("utf-8"))
        column = (geo.get("columns") or {}).get(geo.get("primary_column")) or {}
        return column.get("covering")

    def test_a_projection_that_leaves_only_an_index_entry_drops_the_covering(
        self, quadkey_file, monkeypatch
    ):
        table = self._stream(monkeypatch, quadkey_file, exclude_cols="bbox")

        assert self._covering(table) is None

    def test_the_persisted_stream_is_readable(self, quadkey_file, monkeypatch, tmp_path):
        """The reason it matters: a stream is something people write to a file."""
        geopandas = pytest.importorskip("geopandas")

        table = self._stream(monkeypatch, quadkey_file, exclude_cols="bbox")
        persisted = tmp_path / "persisted.parquet"
        pq.write_table(table, str(persisted))

        assert len(geopandas.read_parquet(str(persisted))) == table.num_rows

    def test_a_covering_that_keeps_its_bbox_member_is_untouched(self, quadkey_file, monkeypatch):
        """The control: the gate drops the unreadable shape, not every covering."""
        table = self._stream(monkeypatch, quadkey_file)

        assert set(self._covering(table) or {}) == {"bbox", "quadkey"}

    def test_an_illegal_struct_is_not_streamed_as_a_covering_either(
        self, overture_order_covering, monkeypatch
    ):
        table = self._stream(monkeypatch, overture_order_covering)

        assert self._covering(table) is None


@pytest.fixture(scope="module")
def gdal_style_covering(tmp_path_factory) -> Path:
    """A ``geometry_bbox`` struct and a covering naming it, as GDAL writes them.
    Only the input's own block vouches for that name.
    """
    tmp_path = tmp_path_factory.mktemp("gdal_style_covering")
    table = pq.read_table(str(PLACES_TEST_FILE))
    index = table.schema.get_field_index("bbox")
    table = table.set_column(index, "geometry_bbox", table.column("bbox"))
    metadata = dict(table.schema.metadata or {})
    geo = json.loads(metadata[b"geo"].decode("utf-8"))
    geo["version"] = "1.1.0"
    geo["columns"][geo["primary_column"]]["covering"] = {
        "bbox": {axis: ["geometry_bbox", axis] for axis in ("xmin", "ymin", "xmax", "ymax")}
    }
    metadata[b"geo"] = json.dumps(geo).encode("utf-8")
    target = tmp_path / "gdal.parquet"
    pq.write_table(table.replace_schema_metadata(metadata), str(target))
    assert spec_failures(target) == {}, "the fixture must be clean, or nothing below is proved"
    return target


@pytest.fixture(scope="module")
def quadkey_file(tmp_path_factory) -> Path:
    """A bbox covering with a ``quadkey`` index entry beside it."""
    tmp_path = tmp_path_factory.mktemp("quadkey_file")
    target = tmp_path / "quadkey.parquet"
    run_cli("add", "quadkey", PLACES_TEST_FILE, target)
    assert set(covering_of(target) or {}) == {"bbox", "quadkey"}
    return target


@pytest.fixture(scope="module")
def overture_order_covering(tmp_path_factory) -> Path:
    """1.1, a covering declared over Overture's ``xmin, xmax, ymin, ymax`` struct."""
    tmp_path = tmp_path_factory.mktemp("overture_order_covering")
    target = tmp_path / "overture_declared.parquet"
    table = pq.read_table(str(COUNTRY_PARTITION_DIR / "Honduras.parquet"))
    pq.write_table(table, str(target))
    assert "covering_bbox_structure_geometry" in spec_failures(target)
    return target


@pytest.fixture(scope="module")
def v2_with_illegal_secondary_covering(tmp_path_factory) -> Path:
    """2.0 with a SECONDARY geometry column whose covering points at an Overture-order struct.
    The entry is footer-patched on at the end, because the conversion would strip it.
    """
    tmp_path = tmp_path_factory.mktemp("v2_with_illegal_secondary_covering")
    from geoparquet_io.core.parquet_footer import _patch_footer_file
    from tests.fixtures.multi_geometry import create_multi_geometry_with_secondary_bbox

    source = tmp_path / "multi_11.parquet"
    create_multi_geometry_with_secondary_bbox(str(source), bbox_name="boundary_extent")

    # The helper writes the spec's order; Overture's is what gpio must refuse.
    table = pq.read_table(str(source))
    index = table.schema.get_field_index("boundary_extent")
    struct = pa.concat_arrays(table.column(index).chunks)
    overture_order = ["xmin", "xmax", "ymin", "ymax"]
    table = table.set_column(
        index,
        "boundary_extent",
        pa.StructArray.from_arrays(
            [struct.field(name) for name in overture_order], names=overture_order
        ),
    )
    pq.write_table(table, str(source))
    assert spec_failures(source) == {}, "nothing declares the struct yet, so the source is clean"

    v2 = tmp_path / "multi_20.parquet"
    run_cli("extract", "geoparquet", source, v2, "--geoparquet-version", "2.0")
    assert "boundary_extent" in pq.read_schema(str(v2)).names

    geo = geo_block_of(v2)
    geo["columns"]["boundary"]["covering"] = {
        "bbox": {axis: ["boundary_extent", axis] for axis in ("xmin", "ymin", "xmax", "ymax")}
    }
    target = tmp_path / "multi_20_declared.parquet"
    _patch_footer_file(str(v2), {"geo": json.dumps(geo)}, output_file=str(target))

    assert set(spec_failures(target)) == {"covering_bbox_structure_boundary"}, (
        "the fixture must carry exactly the defect under test"
    )
    return target


@pytest.fixture(scope="module")
def v2_with_declared_covering(tmp_path_factory) -> Path:
    """GeoParquet 2.0, a bbox column, and a covering the file itself declares."""
    tmp_path = tmp_path_factory.mktemp("v2_with_declared_covering")
    v2 = tmp_path / "v2.parquet"
    run_cli(
        "convert",
        "geoparquet",
        PLACES_TEST_FILE,
        v2,
        "--geoparquet-version",
        "2.0",
    )
    target = tmp_path / "v2_declared.parquet"
    run_cli("add", "bbox", v2, target)
    assert geo_block_of(target)["version"].startswith("2.")
    assert bbox_covering_column(target) == "bbox"
    return target
