"""Arrow IPC piping between CLI commands, in multi-stage subprocess pipelines."""

from __future__ import annotations

import subprocess
import tempfile
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.conftest import safe_rmtree, safe_unlink

# Whole-pipeline subprocess checks belong in the slow lane.
pytestmark = pytest.mark.slow

TEST_DATA_DIR = Path(__file__).parent / "data"
PLACES_PARQUET = TEST_DATA_DIR / "places_test.parquet"


def run_pipeline(commands: list[str], timeout: int = 60) -> subprocess.CompletedProcess:
    """Run a shell pipeline and return the result."""
    pipeline = " | ".join(commands)
    return subprocess.run(
        pipeline,
        shell=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


@pytest.fixture
def output_file():
    """Create a temporary output file path."""
    tmp_path = Path(tempfile.gettempdir()) / f"test_pipe_{uuid.uuid4()}.parquet"
    yield str(tmp_path)
    safe_unlink(tmp_path)


@pytest.fixture
def output_dir():
    """Create a temporary output directory."""
    tmp_path = Path(tempfile.gettempdir()) / f"test_pipe_dir_{uuid.uuid4()}"
    tmp_path.mkdir(exist_ok=True)
    yield str(tmp_path)
    safe_rmtree(tmp_path)


class TestTwoStagePipelines:
    """Tests for two-stage command pipelines."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_add_bbox_to_sort_hilbert(self, output_file):
        """Test: gpio add bbox input | gpio sort hilbert - output."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio add bbox --bbox-name bbox_test {PLACES_PARQUET} -",
                f"gpio sort hilbert - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert Path(output_file).exists()

        # Verify output has bbox_test and is sorted
        table = pq.read_table(output_file)
        assert "bbox_test" in table.column_names
        assert table.num_rows == 766

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_extract_to_add_bbox(self, output_file):
        """Test: gpio extract --limit 100 input | gpio add bbox - output."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio extract --limit 100 {PLACES_PARQUET} -",
                f"gpio add bbox --bbox-name bbox_test - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert Path(output_file).exists()

        table = pq.read_table(output_file)
        assert "bbox_test" in table.column_names
        assert table.num_rows == 100

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_add_bbox_to_add_quadkey(self, output_file):
        """Test: gpio add bbox input | gpio add quadkey - output."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio add bbox --bbox-name bbox_test {PLACES_PARQUET} -",
                f"gpio add quadkey - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert Path(output_file).exists()

        table = pq.read_table(output_file)
        assert "bbox_test" in table.column_names
        assert "quadkey" in table.column_names
        assert table.num_rows == 766


class TestThreeStagePipelines:
    """Tests for three-stage command pipelines."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_extract_add_bbox_add_quadkey(self, output_file):
        """Test: extract | add bbox | add quadkey."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio extract --limit 50 {PLACES_PARQUET} -",
                "gpio add bbox --bbox-name bbox_test - -",
                f"gpio add quadkey - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert Path(output_file).exists()

        table = pq.read_table(output_file)
        assert "bbox_test" in table.column_names
        assert "quadkey" in table.column_names
        assert table.num_rows == 50

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_add_bbox_add_quadkey_sort_hilbert(self, output_file):
        """Test: add bbox | add quadkey | sort hilbert."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio add bbox --bbox-name bbox_test {PLACES_PARQUET} -",
                "gpio add quadkey - -",
                f"gpio sort hilbert - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert Path(output_file).exists()

        table = pq.read_table(output_file)
        assert "bbox_test" in table.column_names
        assert "quadkey" in table.column_names
        assert table.num_rows == 766


class TestPartitionWithPipes:
    """Tests for partition command with stdin input."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_add_quadkey_to_partition(self, output_dir):
        """Test: add quadkey | partition string (stdin to directory)."""
        result = run_pipeline(
            [
                f"gpio add quadkey {PLACES_PARQUET} -",
                f"gpio partition string --column quadkey --chars 2 - {output_dir}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"

        # Check that partitioned files were created
        output_path = Path(output_dir)
        parquet_files = list(output_path.glob("**/*.parquet"))
        assert len(parquet_files) > 0, "No partitioned files created"


class TestFullPipeline:
    """Tests for full multi-stage pipelines."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_full_transform_pipeline(self, output_file):
        """Test: extract | add bbox | add quadkey | sort hilbert."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio extract --limit 100 {PLACES_PARQUET} -",
                "gpio add bbox --bbox-name bbox_test - -",
                "gpio add quadkey - -",
                f"gpio sort hilbert - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert Path(output_file).exists()

        table = pq.read_table(output_file)
        assert "bbox_test" in table.column_names
        assert "quadkey" in table.column_names
        assert table.num_rows == 100


class TestEdgeCases:
    """Tests for edge cases and error handling."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_single_row_pipeline(self, output_file):
        """Test pipeline with single row extract."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio extract --limit 1 {PLACES_PARQUET} -",
                f"gpio add bbox --bbox-name bbox_test - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"

        table = pq.read_table(output_file)
        assert table.num_rows == 1
        assert "bbox_test" in table.column_names

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_column_selection_through_pipe(self, output_file):
        """Test that column selection works through pipe."""
        # Use --bbox-name to avoid conflict with existing bbox column in test file
        result = run_pipeline(
            [
                f"gpio extract --include-cols name,address {PLACES_PARQUET} -",
                f"gpio add bbox --bbox-name bbox_test - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"

        table = pq.read_table(output_file)
        # Should have: name, address, geometry (auto-included), bbox_test (added)
        assert "name" in table.column_names
        assert "address" in table.column_names
        assert "geometry" in table.column_names
        assert "bbox_test" in table.column_names


class TestStdinToNamedGeoJsonOutput:
    """`gpio convert geojson - out.geojson` writes a FeatureCollection from stdin."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_stdin_to_named_geojson_file(self, tmp_path):
        import json

        output = tmp_path / "out.geojson"
        result = run_pipeline(
            [
                f"gpio extract --limit 5 {PLACES_PARQUET} -",
                f"gpio convert geojson - {output}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"

        data = json.loads(output.read_text(encoding="utf-8"))
        assert data["type"] == "FeatureCollection"
        assert len(data["features"]) == 5
        assert all(f["geometry"] is not None for f in data["features"])

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_stdin_redirect_form_still_works(self, tmp_path):
        """The documented form must keep working."""
        import json

        output = tmp_path / "out.geojson"
        result = subprocess.run(
            f"gpio extract --limit 5 {PLACES_PARQUET} - | "
            f"gpio convert geojson - --feature-collection --no-rs > {output}",
            shell=True,
            capture_output=True,
            text=True,
            timeout=60,
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert json.loads(output.read_text(encoding="utf-8"))["type"] == "FeatureCollection"

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_stdin_to_named_file_with_bbox_and_id_field(self, tmp_path):
        """Stdin to a named file with --write-bbox and --id-field gives parseable GeoJSON."""
        import json

        output = tmp_path / "out.geojson"
        result = run_pipeline(
            [
                f"gpio extract --limit 5 {PLACES_PARQUET} -",
                f"gpio convert geojson - {output} --write-bbox --id-field name",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"

        data = json.loads(output.read_text(encoding="utf-8"))
        assert data["type"] == "FeatureCollection"
        assert len(data["features"]) == 5
        for feature in data["features"]:
            assert len(feature["bbox"]) == 4
            assert feature["geometry"] is not None
            assert "properties" in feature


class TestExtractIntoPartition:
    """`extract` -> ... -> `partition` works on the chains in docs/guide/piping.md.
    DuckDB refuses a spooled Parquet whose `geo` metadata lacks `geometry_types`.
    """

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_extract_stream_carries_geometry_types(self):
        """The stream itself, read straight off stdout, must declare the key."""
        import json

        import pyarrow.ipc as ipc

        result = subprocess.run(
            f"gpio extract --bbox=-0.5,9.8,0.5,11.0 {PLACES_PARQUET} -",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr.decode()

        table = ipc.RecordBatchStreamReader(result.stdout).read_all()
        assert table.num_rows > 0
        geo = json.loads(table.schema.metadata[b"geo"].decode("utf-8"))
        col = geo["columns"][geo["primary_column"]]
        assert col["geometry_types"] == ["Point"]

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_spatial_filter_and_partition_chain(self, output_dir):
        """piping.md "Spatial Filter and Partition", verbatim."""
        result = run_pipeline(
            [
                f"gpio extract --bbox=-4,4,4,12 {PLACES_PARQUET} -",
                "gpio add quadkey -",
                f"gpio partition string --column quadkey --chars 4 - {output_dir}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert "Traceback (most recent call last)" not in result.stderr

        files = list(Path(output_dir).glob("**/*.parquet"))
        assert files, "no partitions written"
        assert sum(pq.read_table(f).num_rows for f in files) > 0

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_full_processing_pipeline_chain(self, output_dir):
        """piping.md "Full Processing Pipeline" runs end to end.
        Wider bbox and coarser H3 than printed: few points per cell trip the tiny-partition guard.
        """
        result = run_pipeline(
            [
                f"gpio extract --bbox=-4,4,4,12 {PLACES_PARQUET} -",
                "gpio add bbox --force -",
                "gpio add h3 --resolution 2 -",
                "gpio sort hilbert -",
                f"gpio partition h3 --resolution 2 - {output_dir}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert "Traceback (most recent call last)" not in result.stderr
        assert list(Path(output_dir).glob("**/*.parquet")), "no partitions written"


def _two_geometry_file(path: Path) -> Path:
    """Write a GeoParquet with a primary ``geometry`` and a secondary ``centroid``."""
    import json
    import struct

    import pyarrow as pa

    def wkb_point(x, y):
        return struct.pack("<BIdd", 1, 1, x, y)

    col_meta = {"encoding": "WKB", "geometry_types": ["Point"], "bbox": [0.0, 0.0, 5.0, 5.0]}
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": dict(col_meta), "centroid": dict(col_meta)},
    }
    n = 12
    table = pa.table(
        {
            "id": list(range(n)),
            "name": [f"{chr(ord('a') + i % 4)}-{i}" for i in range(n)],
            "geometry": [wkb_point(i % 5, i % 5) for i in range(n)],
            "centroid": [wkb_point(i % 5, i % 5) for i in range(n)],
        }
    )
    pq.write_table(table.replace_schema_metadata({b"geo": json.dumps(geo).encode("utf-8")}), path)
    return path


def _stream_without_geometry_types(dst: Path) -> Path:
    """Write an Arrow IPC stream file whose ``geo`` omits ``geometry_types``.
    Any producer may send one, and DuckDB refuses a Parquet spooled from it as is.
    """
    import json

    import pyarrow.ipc as ipc

    table = pq.read_table(PLACES_PARQUET)
    metadata = dict(table.schema.metadata or {})
    geo = json.loads(metadata[b"geo"].decode("utf-8"))
    for col_meta in geo["columns"].values():
        col_meta.pop("geometry_types", None)
        col_meta.pop("bbox", None)
    metadata[b"geo"] = json.dumps(geo).encode("utf-8")
    table = table.replace_schema_metadata(metadata)

    with open(dst, "wb") as fh:
        with ipc.new_stream(fh, table.schema) as writer:
            writer.write_table(table)
    return dst


class TestProjectionDropsSecondaryGeometry:
    """``extract --include-cols`` prunes a dropped secondary from the streamed ``geo`` block."""

    def test_stream_geo_metadata_names_only_present_columns(self, tmp_path):
        import json

        import pyarrow.ipc as ipc

        src = _two_geometry_file(tmp_path / "two_geom.parquet")
        result = subprocess.run(
            [
                "gpio",
                "extract",
                "--include-cols",
                "id,name,geometry",
                "--where",
                "id < 8",
                str(src),
                "-",
            ],
            capture_output=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr.decode()

        table = ipc.RecordBatchStreamReader(result.stdout).read_all()
        geo = json.loads(table.schema.metadata[b"geo"].decode("utf-8"))
        assert "centroid" not in table.column_names
        assert set(geo["columns"]) <= set(table.column_names), sorted(geo["columns"])

    def test_projected_stream_pipes_into_partition(self, tmp_path, output_dir):
        src = _two_geometry_file(tmp_path / "two_geom.parquet")
        result = run_pipeline(
            [
                f'gpio extract --include-cols id,name,geometry --where "id < 8" {src} -',
                f"gpio partition string --column name --chars 1 --force --skip-analysis - {output_dir}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        assert "Traceback (most recent call last)" not in result.stderr
        assert list(Path(output_dir).glob("**/*.parquet")), "no partitions written"


class TestStdinWithoutGeometryTypes:
    """Commands that spool stdin to a temp Parquet must fill in the missing key."""

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_reproject_from_stdin(self, tmp_path, output_file):
        stream = _stream_without_geometry_types(tmp_path / "nogt.arrows")
        with open(stream, "rb") as fh:
            result = subprocess.run(
                ["gpio", "convert", "reproject", "--dst-crs", "EPSG:3857", "-", output_file],
                stdin=fh,
                capture_output=True,
                text=True,
                timeout=120,
            )

        assert result.returncode == 0, result.stderr
        assert "Traceback (most recent call last)" not in result.stderr
        assert pq.read_table(output_file).num_rows > 0

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    @pytest.mark.parametrize("carry_geo", [True, False])
    @pytest.mark.parametrize(
        "command",
        [
            ["extract"],
            ["add", "bbox", "--bbox-name", "new_bbox"],
            ["add", "geometry-metrics"],
            ["add", "quadkey"],
            ["add", "h3"],
            ["add", "s2"],
            ["add", "a5"],
            ["add", "kdtree"],
            ["sort", "hilbert"],
            ["sort", "str"],
            ["sort", "quadkey"],
            ["sort", "column"],
            ["convert", "reproject", "--dst-crs", "EPSG:3857"],
            ["convert", "geojson"],
            ["partition", "string", "--column", "group", "--skip-analysis"],
            ["partition", "kdtree", "--partitions", "2", "--skip-analysis"],
            [
                "partition",
                "quadkey",
                "--resolution",
                "4",
                "--skip-analysis",
                "--force",
                "--partition-resolution",
                "2",
            ],
            ["partition", "h3", "--resolution", "2", "--skip-analysis", "--force"],
            ["partition", "s2", "--level", "2", "--skip-analysis", "--force"],
            ["partition", "a5", "--resolution", "2", "--skip-analysis", "--force"],
            [
                "partition",
                "admin",
                "--dataset",
                "overture",
                "--levels",
                "country",
                "--skip-analysis",
                "--force",
            ],
        ],
    )
    def test_sort_quadkey_from_stdin(self, tmp_path, command, carry_geo, monkeypatch):
        stream = _stream_without_geometry_types(tmp_path / "nogt.arrows")
        import pyarrow.ipc as ipc

        with ipc.open_stream(stream.read_bytes()) as reader:
            table = reader.read_all()
        table = table.append_column("group", pa.array(["one"] * table.num_rows))
        if not carry_geo:
            table = pa.table(
                {
                    name: column.cast(pa.binary()) if name == "geometry" else column
                    for name, column in zip(table.column_names, table.columns, strict=True)
                }
            )
        with ipc.new_stream(stream, table.schema) as writer:
            writer.write_table(table)
        output_file = str(
            tmp_path / ("output.geojson" if command == ["convert", "geojson"] else "output.parquet")
        )
        if command[:2] == ["partition", "admin"]:
            from click.testing import CliRunner

            from geoparquet_io.cli.main import cli
            from geoparquet_io.core.admin_datasets import AdminDatasetFactory, OvertureAdminDataset
            from geoparquet_io.core.duckdb_utils import get_duckdb_connection
            from geoparquet_io.core.write_funnels import write_parquet_with_metadata

            admin = str(tmp_path / "admin.parquet")
            with get_duckdb_connection(load_spatial=True, load_httpfs=False) as con:
                write_parquet_with_metadata(
                    con,
                    "SELECT 'country' subtype, 'XX' country, NULL::VARCHAR region, "
                    "ST_MakeEnvelope(-179, -89, 179, 89) geometry, "
                    "{'xmin': -179.0, 'ymin': -89.0, 'xmax': 179.0, 'ymax': 89.0} bbox",
                    admin,
                )
            monkeypatch.setattr(
                AdminDatasetFactory,
                "create",
                staticmethod(lambda *a, **k: OvertureAdminDataset(source_path=admin)),
            )
            invoked = CliRunner().invoke(
                cli, [*command, "-", output_file], input=stream.read_bytes()
            )
            result = subprocess.CompletedProcess(
                command, invoked.exit_code, stderr=invoked.output + repr(invoked.exception)
            )
        else:
            with open(stream, "rb") as fh:
                result = subprocess.run(
                    [
                        "gpio",
                        *command,
                        "-",
                        output_file,
                        *(["name"] if command == ["sort", "column"] else []),
                    ],
                    stdin=fh,
                    capture_output=True,
                    text=True,
                    timeout=120,
                )

        # These file-based paths also reject untyped WKB on the reference build.
        if not carry_geo and (
            command[:2] == ["convert", "reproject"]
            or command[:2]
            in (
                ["partition", "h3"],
                ["partition", "s2"],
                ["partition", "a5"],
                ["partition", "admin"],
            )
        ):
            assert result.returncode != 0
            assert "BLOB" in result.stderr
            return
        assert result.returncode == 0, result.stderr
        assert "Traceback (most recent call last)" not in result.stderr
        if command == ["convert", "geojson"]:
            import json

            assert len(json.loads(Path(output_file).read_text(encoding="utf-8"))["features"]) == 766
        else:
            assert pq.read_table(output_file).num_rows == 766


class TestZeroRowStreams:
    """Streaming a zero-row result must not abort the process inside Arrow C++.
    An abort is not a Python exception, so these shell out. Quoted ``--bbox`` fails on Windows.
    """

    # Far outside the fixture's extent (Ghana/Burkina Faso), so zero rows match.
    EMPTY_BBOX = "--bbox=170,-80,171,-79"

    @staticmethod
    def _read_stream(raw: bytes):
        import pyarrow.ipc as ipc

        return ipc.RecordBatchStreamReader(pa.BufferReader(pa.py_buffer(raw))).read_all()

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_extract_zero_rows_to_stdout(self):
        """`gpio extract <empty bbox> in.parquet -` must emit a valid empty stream."""
        result = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} -",
            shell=True,
            capture_output=True,
            timeout=60,
        )

        assert result.returncode == 0, (
            f"exit={result.returncode} (134 == SIGABRT): {result.stderr.decode(errors='replace')}"
        )
        assert result.stdout, "zero-row stream must still carry a schema, not zero bytes"

        table = self._read_stream(result.stdout)
        assert table.num_rows == 0
        assert "geometry" in table.column_names
        assert "name" in table.column_names

    @staticmethod
    def _narrow(type_: pa.DataType) -> pa.DataType:
        """Reduce a type to the shape that is stable across readers.
        Unwraps geoarrow extension types and maps large offsets to the 32-bit forms.
        """
        if isinstance(type_, pa.ExtensionType):
            type_ = type_.storage_type
        if type_ == pa.large_string():
            return pa.string()
        if type_ == pa.large_binary():
            return pa.binary()
        return type_

    @staticmethod
    def _extension_name(field: pa.Field) -> str:
        """The geoarrow extension name, from the registered type or else from the field metadata."""
        if isinstance(field.type, pa.ExtensionType):
            return field.type.extension_name
        return (field.metadata or {}).get(b"ARROW:extension:name", b"").decode()

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_zero_row_stream_matches_file_output_schema(self, output_file):
        """The stream's schema must match what the file path writes for the same filter."""
        file_result = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} {output_file}",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert file_result.returncode == 0, file_result.stderr.decode(errors="replace")
        file_table = pq.read_table(output_file)
        assert file_table.num_rows == 0

        stream_result = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} -",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert stream_result.returncode == 0, stream_result.stderr.decode(errors="replace")

        stream_table = self._read_stream(stream_result.stdout)
        assert stream_table.column_names == file_table.column_names
        # Types, not fields: the geometry field carries an extra
        # ARROW:extension:name entry on the stream side only.
        assert [self._narrow(f.type) for f in stream_table.schema] == [
            self._narrow(f.type) for f in file_table.schema
        ]

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_zero_row_stream_schema_matches_a_non_empty_stream(self):
        """The empty stream has exactly the non-empty stream's schema, metadata included."""
        empty = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} -",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert empty.returncode == 0, empty.stderr.decode(errors="replace")

        populated = subprocess.run(
            f"gpio extract --limit 5 {PLACES_PARQUET} -",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert populated.returncode == 0, populated.stderr.decode(errors="replace")

        empty_table = self._read_stream(empty.stdout)
        populated_table = self._read_stream(populated.stdout)
        assert empty_table.num_rows == 0
        assert populated_table.num_rows == 5

        empty_geometry = empty_table.schema.field("geometry")
        assert empty_geometry == populated_table.schema.field("geometry")
        assert self._extension_name(empty_geometry) == "geoarrow.wkb"
        assert list(empty_table.schema) == list(populated_table.schema)

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_zero_row_pipe_to_add_bbox(self, output_file):
        """A zero-row stream must be readable by the next stage of a pipe."""
        result = run_pipeline(
            [
                f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} -",
                f"gpio add bbox --bbox-name bbox_test - {output_file}",
            ]
        )

        assert result.returncode == 0, f"Pipeline failed: {result.stderr}"
        table = pq.read_table(output_file)
        assert table.num_rows == 0
        assert "bbox_test" in table.column_names

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_zero_row_pipe_stays_a_stream_through_two_stages(self):
        """Two streaming stages in a row, ending on stdout, still produce a stream."""
        result = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} - | "
            "gpio add bbox --bbox-name bbox_test - -",
            shell=True,
            capture_output=True,
            timeout=60,
        )

        assert result.returncode == 0, result.stderr.decode(errors="replace")
        table = self._read_stream(result.stdout)
        assert table.num_rows == 0
        assert "bbox_test" in table.column_names

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_zero_row_sort_hilbert_to_stdout(self, tmp_path):
        """`sort` shares the streaming writer, so it must survive zero rows too."""
        empty = tmp_path / "empty.parquet"
        prep = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} {empty}",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert prep.returncode == 0, prep.stderr.decode(errors="replace")

        result = subprocess.run(
            f"gpio sort hilbert {empty} -",
            shell=True,
            capture_output=True,
            timeout=60,
        )

        assert result.returncode == 0, result.stderr.decode(errors="replace")
        assert self._read_stream(result.stdout).num_rows == 0

    @pytest.mark.skipif(not PLACES_PARQUET.exists(), reason="Test data not available")
    def test_zero_row_reproject_to_stdout(self, tmp_path):
        """`convert reproject` shares the streaming writer as well."""
        empty = tmp_path / "empty.parquet"
        prep = subprocess.run(
            f"gpio extract {self.EMPTY_BBOX} {PLACES_PARQUET} {empty}",
            shell=True,
            capture_output=True,
            timeout=60,
        )
        assert prep.returncode == 0, prep.stderr.decode(errors="replace")

        result = subprocess.run(
            f"gpio convert reproject {empty} - --dst-crs EPSG:3857",
            shell=True,
            capture_output=True,
            timeout=60,
        )

        assert result.returncode == 0, result.stderr.decode(errors="replace")
        assert self._read_stream(result.stdout).num_rows == 0


def _sort_dataset_source(tmp_path, carrier, shape):
    import json
    import struct

    import geoarrow.pyarrow as ga
    from pyproj import CRS

    parts = tmp_path / f"{carrier}-{shape}"
    parts.mkdir()
    for index, coordinate in enumerate((1.0, 90.0)):
        geometry = (
            struct.pack("<BIdd", 1, 1, coordinate, coordinate)
            if not index
            else (struct.pack("<BII4d", 1, 2, 2, 1.0, 1.0, coordinate, coordinate))
        )
        table = pa.table({"id": [index], "quadkey": [f"12{index}"], "geometry": [geometry]})
        if shape == "union" and index:
            table = table.append_column("note", pa.array(["later"]))
        entry = {
            "encoding": "WKB",
            "geometry_types": ["LineString" if index else "Point"],
            "bbox": [1.0, 1.0, coordinate, coordinate],
            "crs": CRS("EPSG:4269").to_json_dict(),
        }
        if carrier == "spherical":
            entry["edges"] = "spherical"
        if carrier != "wkb":
            native_type = ga.wkb().with_crs("EPSG:4269")
            if carrier == "spherical":
                native_type = native_type.with_edge_type(ga.EdgeType.SPHERICAL)
            table = table.set_column(
                2,
                "geometry",
                pa.ExtensionArray.from_storage(native_type, table["geometry"].combine_chunks()),
            )
        if carrier != "native-only":
            table = table.replace_schema_metadata(
                {
                    b"geo": json.dumps(
                        {
                            "version": "1.1.0" if carrier == "wkb" else "2.0.0",
                            "primary_column": "geometry",
                            "columns": {"geometry": entry},
                        }
                    ).encode()
                }
            )
        pq.write_table(table, parts / f"{index}.parquet")
    source = (
        str(parts / "0.parquet")
        if shape == "single"
        else (str(parts) if shape == "directory" else str(parts / "*.parquet"))
    )
    return source


def _assert_dataset_sort_output(table, carrier, shape, cell):
    import json

    from geoparquet_io.core.crs_utils import crs_equal, crs_of
    from geoparquet_io.core.edges import geoarrow_type_edges

    assert crs_equal(crs_of(table), "EPSG:4269"), cell
    block = json.loads(table.schema.metadata[b"geo"])
    entry = block["columns"]["geometry"]
    assert entry.get("edges", "planar") == ("spherical" if carrier == "spherical" else "planar"), (
        cell
    )
    if isinstance(table.schema.field("geometry").type, pa.ExtensionType):
        assert geoarrow_type_edges(table.schema.field("geometry").type) == entry.get(
            "edges", "planar"
        ), cell
    for field, column in zip(table.schema, table.columns, strict=True):
        if isinstance(field.type, pa.ExtensionType):
            table = table.set_column(
                table.schema.get_field_index(field.name),
                field.name,
                pa.chunked_array([chunk.storage for chunk in column.chunks]),
            )
    assert table.num_rows == (1 if shape == "single" else 2), cell
    assert ("note" in table.column_names) == (shape == "union"), cell
    bbox = entry["bbox"]
    maximum = 1 if shape == "single" else 90
    assert bbox[0] <= 1 and bbox[1] <= 1 and bbox[2] >= maximum and bbox[3] >= maximum, cell
    if carrier != "spherical":
        assert bbox == [1, 1, maximum, maximum], cell
    assert set(entry["geometry_types"]) == (
        {"Point"} if shape == "single" else {"Point", "LineString"}
    ), cell
    return table, block


def test_dataset_sort_file_stdout_parity(tmp_path):
    """All sorts retain fields and measured dataset extents through the input owner."""
    from itertools import product

    from click.testing import CliRunner

    from geoparquet_io.cli.commands.sort import sort
    from geoparquet_io.core.crs_utils import crs_equal

    for carrier, shape in product(
        ("wkb", "native", "native-only", "spherical"),
        ("single", "directory", "glob", "union"),
    ):
        source = _sort_dataset_source(tmp_path, carrier, shape)
        for method in ("column", "quadkey", "hilbert", "str"):
            tables = []
            for stdout in (False, True):
                dest = tmp_path / "sorted.parquet"
                args = [method, source, "-" if stdout else str(dest), "--overwrite"]
                if method == "column":
                    args += ["note" if shape == "union" else "id"]
                if shape == "union":
                    args += ["--allow-schema-diff"]
                result = CliRunner().invoke(sort, args)
                cell = (carrier, shape, method, stdout)
                if method in ("hilbert", "str"):
                    if shape == "union":
                        assert result.exit_code != 0, cell
                        assert "No such option '--allow-schema-diff'" in result.output, cell
                        continue
                    if shape != "single" and not stdout:
                        assert result.exit_code != 0, cell
                        assert "requires a single parquet file" in result.output, cell
                        continue
                assert result.exit_code == 0, (cell, result.output, result.exception)
                table = (
                    pa.ipc.open_stream(result.stdout_bytes).read_all()
                    if stdout
                    else pq.read_table(dest)
                )
                table, block = _assert_dataset_sort_output(table, carrier, shape, cell)
                tables.append((table, block))
            if len(tables) == 2:
                left, right = tables
                assert left[0].column_names == right[0].column_names
                assert left[0].to_pydict() == right[0].to_pydict()
                assert crs_equal(
                    left[1]["columns"]["geometry"]["crs"], right[1]["columns"]["geometry"]["crs"]
                )
                for _, block in tables:
                    block["columns"]["geometry"].pop("crs")
                    # Spherical file bounds may conservatively span all longitudes.
                    block["columns"]["geometry"].pop("bbox")
                    block["columns"]["geometry"]["geometry_types"].sort()
                assert left[1] == right[1]
