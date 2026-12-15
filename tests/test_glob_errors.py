"""Tests for helpful error messages when shell expands glob patterns."""

from click.testing import CliRunner

from geoparquet_io.cli.main import cli


class TestGlobAwareCommand:
    """Test GlobAwareCommand provides helpful errors for shell-expanded globs."""

    def test_extract_shell_expanded_glob_error(self):
        """Test extract shows helpful error when glob is shell-expanded."""
        runner = CliRunner()
        # Simulate shell expansion: multiple parquet files as args
        result = runner.invoke(
            cli,
            [
                "extract",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
                "output.parquet",
            ],
        )
        assert result.exit_code != 0
        assert "Received 4 parquet files" in result.output
        assert "shell expanded a glob pattern" in result.output
        assert 'gpio extract "path/*.parquet"' in result.output

    def test_inspect_shell_expanded_glob_error(self):
        """Test inspect shows helpful error when glob is shell-expanded."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "inspect",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
            ],
        )
        assert result.exit_code != 0
        assert "Received 3 parquet files" in result.output
        assert "shell expanded a glob pattern" in result.output
        # Default subcommand "summary" is omitted from hint for cleaner UX
        assert 'gpio inspect "path/*.parquet"' in result.output

    def test_check_all_shell_expanded_glob_error(self):
        """Test check all shows helpful error when glob is shell-expanded."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "check",
                "all",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
            ],
        )
        assert result.exit_code != 0
        assert "Received 3 parquet files" in result.output
        assert "shell expanded a glob pattern" in result.output
        # Default subcommand "all" is omitted from hint for cleaner UX
        assert 'gpio check "path/*.parquet"' in result.output


class TestSingleFileCommand:
    """Test SingleFileCommand provides helpful errors suggesting gpio extract."""

    def test_convert_shell_expanded_glob_error(self):
        """Test convert shows helpful error suggesting gpio extract."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "convert",
                "geoparquet",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
                "output.parquet",
            ],
        )
        assert result.exit_code != 0
        assert "Received 4 parquet files" in result.output
        assert "The 'convert' command requires a single file" in result.output
        assert 'gpio extract "path/*.parquet"' in result.output
        assert "gpio convert consolidated.parquet" in result.output

    def test_sort_hilbert_shell_expanded_glob_error(self):
        """Test sort hilbert shows helpful error suggesting gpio extract."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "sort",
                "hilbert",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
                "output.parquet",
            ],
        )
        assert result.exit_code != 0
        assert "Received 4 parquet files" in result.output
        assert "The 'sort hilbert' command requires a single file" in result.output
        assert 'gpio extract "path/*.parquet"' in result.output
        assert "gpio sort hilbert consolidated.parquet" in result.output

    def test_add_bbox_shell_expanded_glob_error(self):
        """Test add bbox shows helpful error suggesting gpio extract."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "add",
                "bbox",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
            ],
        )
        assert result.exit_code != 0
        assert "Received 3 parquet files" in result.output
        assert "The 'add bbox' command requires a single file" in result.output
        assert 'gpio extract "path/*.parquet"' in result.output
        assert "gpio add bbox consolidated.parquet" in result.output

    def test_partition_admin_shell_expanded_glob_error(self):
        """Test partition admin shows helpful error suggesting gpio extract."""
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "partition",
                "admin",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
                "output_folder",
            ],
        )
        assert result.exit_code != 0
        assert "Received 3 parquet files" in result.output
        assert "The 'partition admin' command requires a single file" in result.output
        assert 'gpio extract "path/*.parquet"' in result.output
        assert "gpio partition admin consolidated.parquet" in result.output

    def test_convert_iceberg_shell_expanded_glob_error(self):
        """Test convert iceberg tells the user to QUOTE the glob, not to consolidate.

        This command reads a quoted glob natively (DuckDB reads the matches as
        one relation), and both its docstring and the guide advertise that --
        so the advice has to be the glob-supporting branch's. It was declared
        `cls=SingleFileCommand`, whose branch says "requires a single file ...
        first consolidate using gpio extract", sending the user away from an
        input that works.

        Directory-output like `partition admin` above: OUTPUT_DIR is the
        second positional and never ends in `.parquet`, so it does not count
        toward the >2 threshold and the message still reports exactly the
        input files. Never reaches `write_iceberg_table` -- the glob check
        runs in `make_context`, before the command body -- so this needs no
        DuckDB >= 2.0.
        """
        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "convert",
                "iceberg",
                "file1.parquet",
                "file2.parquet",
                "file3.parquet",
                "table_dir",
            ],
        )
        assert result.exit_code != 0
        assert "Received 3 parquet files" in result.output
        assert "Use quotes to pass the pattern to gpio" in result.output
        assert 'gpio convert iceberg "path/*.parquet"' in result.output
        # The advice this command must NOT give: its input can be a glob.
        assert "requires a single file" not in result.output
        assert "consolidated.parquet" not in result.output


class TestTwoFilesNotTriggered:
    """Test that 2 parquet files (input + output) don't trigger the error."""

    def test_extract_two_files_ok(self):
        """Two parquet files should not trigger glob expansion error."""
        runner = CliRunner()
        # Two files is normal: input + output
        result = runner.invoke(cli, ["extract", "input.parquet", "output.parquet"])
        # Should fail for different reason (file not found), not glob expansion
        if result.exit_code != 0:
            assert "shell expanded a glob pattern" not in result.output

    def test_convert_two_files_ok(self):
        """Two parquet files should not trigger glob expansion error."""
        runner = CliRunner()
        result = runner.invoke(cli, ["convert", "geoparquet", "input.parquet", "output.parquet"])
        # Should fail for different reason (file not found), not glob expansion
        if result.exit_code != 0:
            assert "requires a single file" not in result.output
