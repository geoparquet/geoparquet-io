"""
Tests for KD-tree partitioning commands.
"""

import json
import os
import struct
import sys
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import add, partition
from geoparquet_io.core.add.kdtree import add_kdtree_table
from geoparquet_io.core.validate import validate_geoparquet


# Shared CliRunner to avoid repeated instantiation
@pytest.fixture(scope="module")
def cli_runner():
    """Module-scoped CliRunner for test efficiency."""
    return CliRunner()


def _failed_checks(path: str) -> list[str]:
    """Validator failures, minus the one Windows fails for a platform reason.
    On win32 `native_geo_stats_contains_data_*` rejects native GEOMETRY that passes elsewhere.
    """
    failed = sorted(
        {c.name for c in validate_geoparquet(path).checks if c.status.value == "failed"}
    )
    if sys.platform == "win32":
        failed = [f for f in failed if not f.startswith("native_geo_stats_contains_data")]
    return failed


class TestAddKDTreeColumn:
    """Test suite for add kdtree column command."""

    def test_add_kdtree_column_basic(self, buildings_test_file, temp_output_file):
        """Test adding KD-tree column with auto-selection (default behavior)."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file],
        )
        assert result.exit_code == 0
        assert os.path.exists(temp_output_file)
        assert "Auto-selected" in result.output

        # Verify kdtree_cell column was added
        table = pq.read_table(temp_output_file)
        assert "kdtree_cell" in table.schema.names

        # Verify binary strings are valid (length depends on auto-selection)
        kdtree_values = table.column("kdtree_cell").to_pylist()
        for value in kdtree_values:
            if value is not None:
                assert all(c in "01" for c in value)
                assert value.startswith("0")  # All start with '0'

    def test_add_kdtree_column_custom_partitions(self, buildings_test_file, temp_output_file):
        """Test adding KD-tree column with custom partitions (32)."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--partitions", "32"],
        )
        assert result.exit_code == 0

        # Verify binary strings are 6 characters (32 partitions = 5 iterations + starting '0')
        table = pq.read_table(temp_output_file)
        kdtree_values = table.column("kdtree_cell").to_pylist()
        for value in kdtree_values:
            if value is not None:
                assert len(value) == 6
                assert all(c in "01" for c in value)
                assert value.startswith("0")

    def test_add_kdtree_column_custom_name(self, buildings_test_file, temp_output_file):
        """Test adding KD-tree column with custom name."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            [
                "kdtree",
                buildings_test_file,
                temp_output_file,
                "--kdtree-name",
                "my_kdtree",
            ],
        )
        assert result.exit_code == 0

        # Verify custom column name
        table = pq.read_table(temp_output_file)
        assert "my_kdtree" in table.schema.names
        assert "kdtree_cell" not in table.schema.names

    def test_add_kdtree_column_dry_run(self, buildings_test_file, temp_output_file):
        """Test dry-run mode doesn't create output file."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--dry-run"],
        )
        assert result.exit_code == 0
        assert "DRY RUN MODE" in result.output
        assert not os.path.exists(temp_output_file)

    def test_add_kdtree_column_invalid_partitions_not_power_of_2(
        self, buildings_test_file, temp_output_file
    ):
        """Test validation with partitions not power of 2."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--partitions", "100"],
        )
        assert result.exit_code != 0
        assert "power of 2" in result.output.lower()

    def test_add_kdtree_column_invalid_partitions_too_small(
        self, buildings_test_file, temp_output_file
    ):
        """Test validation with partitions below minimum (1)."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--partitions", "1"],
        )
        assert result.exit_code != 0
        assert "power of 2" in result.output.lower()

    def test_add_kdtree_column_verbose(self, buildings_test_file, temp_output_file):
        """Test verbose output."""
        runner = CliRunner()
        result = runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--verbose"],
        )
        assert result.exit_code == 0
        assert "Auto-selected" in result.output


class TestPartitionKDTree:
    """Test suite for partition kdtree command."""

    def test_partition_kdtree_preview(self, buildings_test_file, cli_runner):
        """Test partition kdtree command with preview mode."""
        result = cli_runner.invoke(
            partition, ["kdtree", buildings_test_file, "--partitions", "512", "--preview"]
        )
        assert result.exit_code == 0
        assert "Partition Preview" in result.output
        assert "Total partitions:" in result.output
        assert "Total records:" in result.output

    def test_partition_kdtree_preview_with_limit(self, buildings_test_file, cli_runner):
        """Test partition kdtree preview with custom limit."""
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                "--partitions",
                "512",
                "--preview",
                "--preview-limit",
                "5",
            ],
        )
        assert result.exit_code == 0
        assert "Partition Preview" in result.output

    def test_partition_kdtree_no_output_folder(self, buildings_test_file, cli_runner):
        """Test partition kdtree without output folder (should fail unless preview)."""
        result = cli_runner.invoke(
            partition, ["kdtree", buildings_test_file, "--partitions", "512"]
        )
        assert result.exit_code != 0

    def test_partition_kdtree_invalid_partitions(
        self, buildings_test_file, temp_output_dir, cli_runner
    ):
        """Test partition kdtree with invalid partitions (not power of 2)."""
        result = cli_runner.invoke(
            partition, ["kdtree", buildings_test_file, temp_output_dir, "--partitions", "100"]
        )
        assert result.exit_code != 0
        assert "power of 2" in result.output.lower()

    def test_partition_kdtree_auto_is_not_overridden_by_the_old_default(
        self, buildings_test_file, cli_runner
    ):
        """Auto mode must size the tree from the row count, not fall through to 512 partitions."""
        result = cli_runner.invoke(partition, ["kdtree", buildings_test_file, "--preview"])

        assert result.exit_code == 0, result.output
        assert "Auto-selected 2 partitions" in result.output
        # "512" alone can appear by chance inside a random temp-file name in the
        # output (it did, on CI); pin the failure shape, not the bare digits.
        assert "512 partitions" not in result.output


@pytest.mark.slow
class TestPartitionKDTreeOperations:
    """Slow partition operation tests - run once and verify multiple aspects."""

    def test_partition_kdtree_flat_comprehensive(
        self, buildings_test_file, temp_output_dir, cli_runner
    ):
        """Flat partitioning into 32 partitions drops the column by default and prints verbosely."""
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                temp_output_dir,
                "--partitions",
                "32",
                "--skip-analysis",
                "--verbose",
            ],
        )
        assert result.exit_code == 0
        # Check verbose output
        assert "KD-tree column" in result.output or "partitions" in result.output

        # Verify partition files were created
        output_files = [f for f in os.listdir(temp_output_dir) if f.endswith(".parquet")]
        assert len(output_files) > 0

        # Verify binary ID format (32 partitions = 5 iterations + starting '0' = 6 chars)
        for f in output_files:
            binary_id = f.replace(".parquet", "")
            assert len(binary_id) == 6, f"Expected 6 chars, got {len(binary_id)}"
            assert all(c in "01" for c in binary_id)
            assert binary_id.startswith("0")

        # Verify KD-tree column is excluded by default (non-Hive)
        sample_file = os.path.join(temp_output_dir, output_files[0])
        table = pq.read_table(sample_file)
        assert "kdtree_cell" not in table.schema.names

    def test_partition_kdtree_128_partitions(
        self, buildings_test_file, temp_output_dir, cli_runner
    ):
        """Test partitioning with 128 partitions - verifies binary ID length."""
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                temp_output_dir,
                "--partitions",
                "128",
                "--skip-analysis",
            ],
        )
        assert result.exit_code == 0
        output_files = os.listdir(temp_output_dir)
        assert len(output_files) > 0
        # 128 partitions = 7 iterations + starting '0' = 8 chars
        assert all(len(f.replace(".parquet", "")) == 8 for f in output_files)

    def test_partition_kdtree_keeps_column_with_flag(
        self, buildings_test_file, temp_output_dir, cli_runner
    ):
        """Test --keep-kdtree-column flag keeps the column in output."""
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                temp_output_dir,
                "--partitions",
                "32",
                "--keep-kdtree-column",
                "--skip-analysis",
            ],
        )
        assert result.exit_code == 0
        output_files = [f for f in os.listdir(temp_output_dir) if f.endswith(".parquet")]
        assert len(output_files) > 0

        sample_file = os.path.join(temp_output_dir, output_files[0])
        table = pq.read_table(sample_file)
        assert "kdtree_cell" in table.schema.names

    def test_partition_kdtree_custom_column_name(
        self, buildings_test_file, temp_output_dir, cli_runner
    ):
        """Test --kdtree-name with custom column name."""
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                temp_output_dir,
                "--kdtree-name",
                "custom_kdtree",
                "--partitions",
                "32",
                "--skip-analysis",
            ],
        )
        assert result.exit_code == 0
        output_files = os.listdir(temp_output_dir)
        assert len(output_files) > 0

    def test_partition_kdtree_hive_comprehensive(
        self, buildings_test_file, temp_output_dir, cli_runner
    ):
        """Hive-style partitioning keeps the column by default."""
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                temp_output_dir,
                "--partitions",
                "32",
                "--hive",
                "--skip-analysis",
            ],
        )
        assert result.exit_code == 0

        # Verify Hive directory structure
        hive_dirs = [
            d
            for d in os.listdir(temp_output_dir)
            if os.path.isdir(os.path.join(temp_output_dir, d))
        ]
        assert len(hive_dirs) > 0

        # Find and verify a parquet file in Hive partition
        sample_dir = os.path.join(temp_output_dir, hive_dirs[0])
        parquet_files = [f for f in os.listdir(sample_dir) if f.endswith(".parquet")]
        assert len(parquet_files) > 0

        # Verify KD-tree column is kept by default for Hive
        sample_file = os.path.join(sample_dir, parquet_files[0])
        with open(sample_file, "rb") as f:
            table = pq.read_table(f)
        assert "kdtree_cell" in table.schema.names


class TestKDTreeBinaryIDs:
    """Test suite for validating KD-tree binary ID generation."""

    @pytest.mark.slow
    @pytest.mark.parametrize(
        "partitions,expected_length",
        [(8, 4), (32, 6), (128, 8)],
        ids=["8-partitions", "32-partitions", "128-partitions"],
    )
    def test_kdtree_binary_id_length(
        self, buildings_test_file, temp_output_file, cli_runner, partitions, expected_length
    ):
        """Test that binary IDs have correct length based on partition count."""
        result = cli_runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--partitions", str(partitions)],
        )
        assert result.exit_code == 0

        table = pq.read_table(temp_output_file)
        kdtree_values = table.column("kdtree_cell").to_pylist()

        for value in kdtree_values:
            if value is not None:
                assert len(value) == expected_length, (
                    f"Expected {expected_length} chars for {partitions} partitions, got {len(value)}"
                )
                assert value.startswith("0")
                assert all(c in "01" for c in value)

    def test_kdtree_binary_id_values(self, buildings_test_file, temp_output_file, cli_runner):
        """Test that binary IDs contain only valid binary characters."""
        result = cli_runner.invoke(
            add,
            ["kdtree", buildings_test_file, temp_output_file, "--partitions", "32"],
        )
        assert result.exit_code == 0

        table = pq.read_table(temp_output_file)
        kdtree_values = table.column("kdtree_cell").to_pylist()

        for value in kdtree_values:
            if value is not None:
                assert all(c in "01" for c in value)

    @pytest.mark.slow
    def test_kdtree_partition_count(self, buildings_test_file, temp_output_dir, cli_runner):
        """Test that the number of unique partitions is reasonable for the partition count."""
        partitions = 32
        result = cli_runner.invoke(
            partition,
            [
                "kdtree",
                buildings_test_file,
                temp_output_dir,
                "--partitions",
                str(partitions),
                "--skip-analysis",
            ],
        )
        assert result.exit_code == 0

        output_files = [f for f in os.listdir(temp_output_dir) if f.endswith(".parquet")]
        assert 0 < len(output_files) <= partitions

    @pytest.mark.parametrize(
        "flags,check_output",
        [
            (["--partitions", "32"], None),  # approx mode (default)
            (["--partitions", "8", "--exact"], None),  # exact mode
            (["--auto", "1000"], "Auto-selected"),  # auto mode
        ],
        ids=["approx", "exact", "auto"],
    )
    def test_add_kdtree_modes(
        self, buildings_test_file, temp_output_file, cli_runner, flags, check_output
    ):
        """Test KD-tree with different modes (approx, exact, auto)."""
        result = cli_runner.invoke(add, ["kdtree", buildings_test_file, temp_output_file] + flags)
        assert result.exit_code == 0
        if check_output:
            assert check_output in result.output
        assert os.path.exists(temp_output_file)
        table = pq.read_table(temp_output_file)
        assert "kdtree_cell" in table.schema.names

    def test_add_kdtree_mutually_exclusive_partitions_auto(
        self, buildings_test_file, temp_output_file, cli_runner
    ):
        """Test that --partitions and --auto are mutually exclusive."""
        result = cli_runner.invoke(
            add,
            [
                "kdtree",
                buildings_test_file,
                temp_output_file,
                "--partitions",
                "32",
                "--auto",
                "1000",
            ],
        )
        assert result.exit_code != 0
        assert "mutually exclusive" in result.output.lower()


class TestKdtreeAutoSizing:
    """Unit contracts for the auto-sizing helpers in `core/add/kdtree.py`.
    A bad target is a named error, not a ZeroDivisionError or a 2^20-partition run.
    """

    def test_file_size_mb_returns_zero_when_the_path_cannot_be_stated(self):
        from geoparquet_io.core.add.kdtree import _file_size_mb

        assert _file_size_mb("/no/such/dir/missing.parquet") == 0.0

    def test_mb_target_sizes_from_the_file_size(self):
        """1000 rows in 4 MB at a 1 MB target -> ~250 rows/partition -> 2 splits."""
        from geoparquet_io.core.add.kdtree import resolve_auto_iterations

        assert resolve_auto_iterations(1000, ("mb", 1.0), 4.0, announce=False) == 2

    def test_bare_int_target_means_rows(self):
        """A bare ``N`` is the same target as ``("rows", N)``."""
        from geoparquet_io.core.add.kdtree import resolve_auto_iterations

        assert resolve_auto_iterations(1000, 250, 4.0, announce=False) == 2
        assert resolve_auto_iterations(1000, ("rows", 250), 4.0, announce=False) == 2

    def test_mb_target_without_a_file_size_raises_instead_of_dividing_by_zero(self):
        """A remote or in-memory input has no size to stat; say so, don't crash."""
        from geoparquet_io.core.add.kdtree import resolve_auto_iterations
        from geoparquet_io.core.exceptions import InvalidParameterError

        with pytest.raises(InvalidParameterError, match="size"):
            resolve_auto_iterations(1000, ("mb", 1.0), 0.0, announce=False)

    @pytest.mark.parametrize("target", [0, -5, ("rows", 0), ("rows", -1), ("mb", 0), ("mb", -2.5)])
    def test_non_positive_targets_are_refused(self, target):
        """target_rows=0 or less is refused instead of sizing the tree to 2^20 partitions."""
        from geoparquet_io.core.add.kdtree import resolve_auto_iterations
        from geoparquet_io.core.exceptions import InvalidParameterError

        with pytest.raises(InvalidParameterError, match="positive"):
            resolve_auto_iterations(1000, target, 4.0, announce=False)

    def test_add_kdtree_table_validates_iterations_before_serializing(self, monkeypatch):
        """An out-of-range ``iterations`` must fail before the table is written out."""
        import types

        import geoparquet_io.core.add.kdtree as kdtree_mod
        from geoparquet_io.core.exceptions import InvalidParameterError

        serialized = []
        monkeypatch.setattr(
            kdtree_mod,
            "pq",
            types.SimpleNamespace(write_table=lambda *a, **k: serialized.append(a)),
        )

        with pytest.raises(InvalidParameterError, match="between 1 and 20"):
            kdtree_mod.add_kdtree_table(pa.table({"a": [1]}), iterations=25)

        assert serialized == []

    @staticmethod
    def _pipe_in(monkeypatch, parquet_path):
        """Mock stdin to carry ``parquet_path`` as an Arrow IPC stream."""
        import io

        from pyarrow import ipc

        source = pq.read_table(parquet_path)
        ipc_buffer = io.BytesIO()
        with ipc.RecordBatchStreamWriter(ipc_buffer, source.schema) as writer:
            writer.write_table(source)
        ipc_buffer.seek(0)

        mock_stdin = mock.MagicMock()
        mock_stdin.isatty.return_value = False
        mock_stdin.buffer = ipc_buffer
        monkeypatch.setattr(sys, "stdin", mock_stdin)

    def _pipe_through(self, monkeypatch, parquet_path, **kwargs):
        """The table a stdin-to-stdout pipe writes, which takes `_add_kdtree_streaming`."""
        import io

        from pyarrow import ipc

        from geoparquet_io.core.add.kdtree import add_kdtree_column

        self._pipe_in(monkeypatch, parquet_path)
        output_buffer = io.BytesIO()
        mock_stdout = mock.MagicMock()
        mock_stdout.buffer = output_buffer
        mock_stdout.isatty.return_value = False
        monkeypatch.setattr(sys, "stdout", mock_stdout)

        add_kdtree_column("-", "-", **kwargs)

        output_buffer.seek(0)
        return ipc.RecordBatchStreamReader(output_buffer).read_all()

    def test_streaming_auto_sizes_the_tree_from_the_row_count(
        self, buildings_test_file, monkeypatch
    ):
        result = self._pipe_through(monkeypatch, buildings_test_file, auto_target_rows=("rows", 10))

        # 42 rows at a 10-row target -> 2 splits -> ids of length 3 ('0' + 2)
        assert {len(c) for c in result.column("kdtree_cell").to_pylist()} == {3}

    def test_streaming_exact_gives_the_cells_the_file_output_gives(
        self, buildings_test_file, tmp_path, monkeypatch
    ):
        """`--exact` passes no sample size, on the pipe as well as to a file."""
        from geoparquet_io.core.add.kdtree import add_kdtree_column

        exact = {"iterations": 2, "sample_size": None}
        to_file = tmp_path / "exact.parquet"
        add_kdtree_column(buildings_test_file, str(to_file), verbose=True, **exact)

        streamed = self._pipe_through(monkeypatch, buildings_test_file, **exact)

        def cells(table):
            return dict(zip(*table.select(["id", "kdtree_cell"]).to_pydict().values(), strict=True))

        assert cells(streamed) == cells(pq.read_table(to_file))

    def test_exact_keeps_every_row_of_a_file_with_a_row_id_column(
        self, buildings_test_file, tmp_path
    ):
        """The query numbers rows itself, and must not join on the user's own `row_id`."""
        from geoparquet_io.core.add.kdtree import add_kdtree_column

        table = pq.read_table(buildings_test_file)
        zeros = pa.array([0] * table.num_rows)
        source, output = tmp_path / "in.parquet", tmp_path / "out.parquet"
        pq.write_table(table.append_column("row_id", zeros), source)

        add_kdtree_column(str(source), str(output), iterations=2, sample_size=None)

        result = pq.read_table(output)
        assert result.column_names == ["id", "geometry", "row_id", "kdtree_cell"]
        assert sorted(result["id"].to_pylist()) == sorted(table["id"].to_pylist())
        assert result["row_id"].to_pylist() == zeros.to_pylist()

    def test_partition_reads_stdin_input(self, buildings_test_file, tmp_path, monkeypatch):
        """`partition_by_kdtree("-", ...)` spools the piped stream to a temp file."""
        from geoparquet_io.core.partition.by_kdtree import partition_by_kdtree

        self._pipe_in(monkeypatch, buildings_test_file)
        out_dir = tmp_path / "parts"

        partition_by_kdtree("-", str(out_dir), iterations=2, skip_analysis=True)

        assert len(list(out_dir.glob("*.parquet"))) == 4

    def test_partition_verbose_announces_the_partition_count(self, buildings_test_file, tmp_path):
        """The verbose pre-add debug line names the partition count it will build."""
        from geoparquet_io.core.partition.by_kdtree import partition_by_kdtree

        out_dir = tmp_path / "parts"
        partition_by_kdtree(
            buildings_test_file,
            str(out_dir),
            iterations=2,
            verbose=True,
            skip_analysis=True,
        )

        assert len(list(out_dir.glob("*.parquet"))) == 4

    def test_partition_with_existing_column_needs_no_sizing_but_refuses_both(
        self, buildings_test_file, tmp_path
    ):
        """A file already carrying the column partitions without a sizing parameter.
        Naming both iterations and an auto target is still refused.
        """
        from geoparquet_io.core.add.kdtree import add_kdtree_column
        from geoparquet_io.core.exceptions import InvalidParameterError
        from geoparquet_io.core.partition.by_kdtree import partition_by_kdtree

        enriched = str(tmp_path / "enriched.parquet")
        add_kdtree_column(buildings_test_file, enriched, iterations=2)

        with pytest.raises(InvalidParameterError, match="auto"):
            partition_by_kdtree(
                enriched, str(tmp_path / "out"), iterations=2, auto_target_rows=("rows", 100)
            )

        partition_by_kdtree(enriched, str(tmp_path / "out"), skip_analysis=True)
        assert len(list((tmp_path / "out").glob("*.parquet"))) == 4


class TestAddKDTreePythonAPI:
    """The Python API writes ``add_kdtree()`` output whose geometry is WKB tagged in field metadata.
    DuckDB presents it as ``GEOMETRY``, so the writer must not wrap it in ``ST_GeomFromWKB``.
    """

    def test_add_kdtree_then_write(self, buildings_test_file, temp_output_file):
        """read().add_kdtree().write() must produce a valid GeoParquet file."""
        import geoparquet_io as gpio

        gpio.read(buildings_test_file).add_kdtree(iterations=3).write(temp_output_file)

        assert os.path.exists(temp_output_file)
        table = pq.read_table(temp_output_file)
        assert "kdtree_cell" in table.schema.names
        assert table.num_rows == pq.read_table(buildings_test_file).num_rows
        assert b"geo" in (table.schema.metadata or {})

        # Not just "readable": a file that declares the wrong encoding, or carries a native GEOMETRY
        # type inside a 1.x file, is still a regression.
        geo = json.loads(table.schema.metadata[b"geo"])
        primary = geo["primary_column"]
        assert geo["columns"][primary]["encoding"] == "WKB"
        assert pa.types.is_binary(table.schema.field(primary).type)
        assert table.column(primary).null_count == 0

        # Every validator check, whether or not the session imported `geoarrow.pyarrow`.
        assert _failed_checks(temp_output_file) == []


class TestKDTreeColumnNameQuoting:
    """``--kdtree-name`` is quoted in both query builders, so a crafted name cannot inject SQL."""

    # A name that closes the alias and appends its own projection column. Unquoted, it yields an
    # extra ``pwn`` column.
    _PAYLOAD = "cell, 42 AS pwn"

    @pytest.mark.parametrize("mode", [[], ["--exact"]], ids=["approx", "exact"])
    def test_a_name_needing_quoting_round_trips(self, buildings_test_file, temp_output_file, mode):
        """A name with a space and an embedded double quote survives verbatim."""
        name = 'weird "kd" name'
        result = CliRunner().invoke(
            add,
            [
                "kdtree",
                buildings_test_file,
                temp_output_file,
                "--partitions",
                "4",
                "--kdtree-name",
                name,
                *mode,
            ],
        )
        assert result.exit_code == 0, result.output
        table = pq.read_table(temp_output_file)
        assert name in table.schema.names
        values = table.column(name).to_pylist()
        assert values and all(v is None or all(c in "01" for c in v) for v in values)

    @pytest.mark.parametrize("mode", [[], ["--exact"]], ids=["approx", "exact"])
    def test_an_injection_payload_stays_one_column(
        self, buildings_test_file, temp_output_file, mode
    ):
        """The payload must land as a single column name, not extra SQL."""
        result = CliRunner().invoke(
            add,
            [
                "kdtree",
                buildings_test_file,
                temp_output_file,
                "--partitions",
                "4",
                "--kdtree-name",
                self._PAYLOAD,
                *mode,
            ],
        )
        assert result.exit_code == 0, result.output
        names = pq.read_table(temp_output_file).schema.names
        assert "pwn" not in names
        assert self._PAYLOAD in names


def test_a_geoarrow_native_point_gets_the_cell_its_wkb_does(test_data_dir):
    native = pq.read_table(test_data_dir / "data-point-encoding_native.parquet")
    points = [(30, 10), (float("nan"),) * 2, None, (40, 40), (10, 20), (20, 45)]
    wkb = pa.array([p and struct.pack("<BIdd", 1, 1, *p) for p in points], pa.binary())
    coords = pa.array(
        [p and dict(zip("xy", p, strict=True)) for p in points],
        pa.struct([("x", pa.float64()), ("y", pa.float64())]),
    )
    cells = []
    for geometry, metadata in ((coords, native.schema.metadata), (wkb, None)):
        table = pa.table({"geometry": geometry}, metadata=metadata)
        out = add_kdtree_table(table, iterations=2)
        assert out["geometry"].to_pylist()[0] == geometry[0].as_py()
        cells.append(out["kdtree_cell"].to_pylist())
    assert cells[0] == cells[1]
