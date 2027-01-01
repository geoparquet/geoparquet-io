"""A file path is escaped for SQL exactly once, at the SQL boundary, through ``sql_path``.
Every ``duckdb_metadata`` getter takes a RAW path.
"""

from __future__ import annotations

import importlib.util
import json
import logging
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import add, check, convert, inspect
from geoparquet_io.core.bbox_structure import check_bbox_structure
from geoparquet_io.core.duckdb_metadata import (
    detect_geometry_columns,
    get_column_names,
    get_compression_info,
    get_file_metadata,
    get_per_row_group_bbox_stats,
    get_schema_info,
)
from geoparquet_io.core.duckdb_utils import (
    _escape_sql_string,
    fetch_one,
    get_duckdb_connection,
    sql_path,
)
from geoparquet_io.core.exceptions import FileNotFoundGeoParquetError
from geoparquet_io.core.file_utils import resolve_file_url
from geoparquet_io.core.geo_metadata import raw_geo_of_file

REPO_ROOT = Path(__file__).resolve().parent.parent
TEST_DATA_DIR = Path(__file__).parent / "data"


@pytest.fixture
def apostrophe_file(tmp_path):
    """A GeoParquet file inside a directory whose name contains an apostrophe."""
    directory = tmp_path / "o'brien"
    directory.mkdir()
    path = str(directory / "q.parquet")

    con = duckdb.connect()
    con.execute("INSTALL spatial; LOAD spatial;")
    values = ", ".join(
        f"({i + 1}, ST_AsWKB(ST_GeomFromText('POINT ({i} {i})')))" for i in range(10)
    )
    table = con.sql(f"SELECT * FROM (VALUES {values}) AS t(id, geometry)").arrow().read_all()
    con.close()

    geo = {
        "version": "1.0.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "bbox": [0.0, 0.0, 9.0, 9.0],
            }
        },
    }
    table = table.replace_schema_metadata({b"geo": json.dumps(geo).encode()})
    pq.write_table(table, path)
    return path


@pytest.fixture
def apostrophe_file_with_bbox(apostrophe_file, tmp_path):
    """The same file, with a bbox covering column added."""
    out = str(tmp_path / "o'brien" / "q_bbox.parquet")
    runner = CliRunner()
    result = runner.invoke(add, ["bbox", apostrophe_file, out])
    assert result.exit_code == 0, result.output
    return out


class TestEscapingIsAppliedOnce:
    """Passing an already-escaped path to a duckdb_metadata getter must not
    re-escape it. Before the fix these raised FileNotFoundGeoParquetError."""

    def test_escaping_twice_is_fatal(self, apostrophe_file):
        """The premise of this module: escaping is not idempotent."""
        once = _escape_sql_string(resolve_file_url(apostrophe_file))
        assert "o''brien" in once
        # An escaped value handed back to a filesystem API names a file that
        # is not there: the existence check fails on a file that plainly is.
        with pytest.raises(FileNotFoundGeoParquetError):
            resolve_file_url(once)

    @pytest.mark.parametrize(
        "getter",
        [
            get_file_metadata,
            get_schema_info,
            raw_geo_of_file,
            get_column_names,
            detect_geometry_columns,
            check_bbox_structure,
        ],
    )
    def test_metadata_getters_accept_raw_path(self, apostrophe_file, getter):
        # No exception, and something truthy comes back.
        assert getter(apostrophe_file) is not None

    def test_compression_info_accepts_raw_path(self, apostrophe_file):
        assert get_compression_info(apostrophe_file)

    def test_bbox_stats_accept_raw_path(self, apostrophe_file_with_bbox):
        bbox_col = check_bbox_structure(apostrophe_file_with_bbox)["bbox_column_name"]
        assert bbox_col == "bbox"
        assert get_per_row_group_bbox_stats(apostrophe_file_with_bbox, bbox_col)


class TestCliCommandsOnApostrophePath:
    """End-to-end: every command reported broken by the audit must succeed on a
    path containing an apostrophe."""

    @pytest.mark.parametrize(
        ("group", "args"),
        [
            ("check", ["spatial"]),
            ("check", ["all"]),
            ("check", ["bbox"]),
            ("check", ["spec"]),
            ("check", ["compression"]),
            ("check", ["row-group"]),
            ("inspect", ["meta"]),
            ("inspect", ["summary"]),
            ("inspect", ["head"]),
            ("inspect", ["stats"]),
        ],
    )
    def test_read_only_command_succeeds(self, apostrophe_file, group, args):
        runner = CliRunner()
        cli_group = {"check": check, "inspect": inspect}[group]
        result = runner.invoke(cli_group, [*args, apostrophe_file])

        assert result.exit_code == 0, result.output
        assert "o''brien" not in result.output

    def test_add_bbox_succeeds(self, apostrophe_file, tmp_path):
        out = str(tmp_path / "o'brien" / "out.parquet")
        runner = CliRunner()
        result = runner.invoke(add, ["bbox", apostrophe_file, out])

        assert result.exit_code == 0, result.output
        assert "bbox" in pq.read_schema(out).names

    def test_add_kdtree_succeeds(self, apostrophe_file, tmp_path):
        """Not just ``--dry-run``: the SQL has to execute, with an apostrophe in both paths."""
        out = str(tmp_path / "o'brien" / "kdtree.parquet")
        runner = CliRunner()
        result = runner.invoke(add, ["kdtree", apostrophe_file, out, "--partitions", "4"])

        assert result.exit_code == 0, result.output
        assert "kdtree_cell" in pq.read_schema(out).names
        assert pq.read_metadata(out).num_rows == 10

    def test_add_quadkey_succeeds(self, apostrophe_file, tmp_path):
        out = str(tmp_path / "o'brien" / "quadkey.parquet")
        runner = CliRunner()
        result = runner.invoke(add, ["quadkey", apostrophe_file, out])

        assert result.exit_code == 0, result.output
        assert "quadkey" in pq.read_schema(out).names
        assert pq.read_metadata(out).num_rows == 10

    @pytest.mark.parametrize("fmt", ["geojson", "csv"])
    def test_convert_succeeds(self, apostrophe_file, tmp_path, fmt):
        out = str(tmp_path / "o'brien" / f"out.{fmt}")
        runner = CliRunner()
        result = runner.invoke(convert, [fmt, apostrophe_file, out])

        assert result.exit_code == 0, result.output
        with open(out) as fh:
            assert fh.read().strip()


class TestSqlPath:
    """``sql_path`` is the one place a file path becomes a SQL literal."""

    def test_wraps_and_escapes_in_one_step(self):
        assert sql_path("/tmp/it's_data.parquet") == "'/tmp/it''s_data.parquet'"

    def test_plain_path_is_merely_quoted(self):
        assert sql_path("/tmp/data.parquet") == "'/tmp/data.parquet'"

    def test_result_is_a_usable_duckdb_literal(self, apostrophe_file):
        con = get_duckdb_connection(load_spatial=False)
        try:
            rows = fetch_one(con.execute(f"SELECT count(*) FROM {sql_path(apostrophe_file)}"))
        finally:
            con.close()
        assert rows[0] == 10

    def test_accepts_a_pathlib_path(self, apostrophe_file):
        """Callers hold ``Path`` objects as often as strings.
        ``Path.replace`` renames a file, so an unconverted ``Path`` must not reach ``str.replace``.
        """
        assert sql_path(Path(apostrophe_file)) == sql_path(apostrophe_file)
        p = Path("/tmp") / "it's_data.parquet"
        expected = "'" + os.fspath(p).replace("'", "''") + "'"
        assert sql_path(p) == expected

    def test_takes_a_raw_path_not_an_escaped_one(self, apostrophe_file):
        """The contract is RAW in.
        No heuristic guard is possible, because ``a''b.parquet`` is a legal filename.
        """
        assert sql_path(apostrophe_file) == f"'{_escape_sql_string(apostrophe_file)}'"


class TestApostropheInInputPath:
    """Commands accept an input path with an apostrophe."""

    def test_convert_geoparquet_succeeds(self, apostrophe_file, tmp_path):
        """Was: ``Error: Conversion failed: File not found: .../o''brien/q.parquet``."""
        out = str(tmp_path / "converted.parquet")
        runner = CliRunner()
        result = runner.invoke(convert, ["geoparquet", apostrophe_file, out])

        assert result.exit_code == 0, result.output
        assert "o''brien" not in result.output
        assert pq.read_metadata(out).num_rows == 10

    def test_convert_reproject_succeeds(self, apostrophe_file, tmp_path):
        """``convert reproject`` reads a path with an apostrophe."""
        out = str(tmp_path / "reprojected.parquet")
        runner = CliRunner()
        result = runner.invoke(
            convert, ["reproject", apostrophe_file, out, "--dst-crs", "EPSG:3857"]
        )

        assert result.exit_code == 0, result.output
        assert "o''brien" not in result.output
        assert pq.read_metadata(out).num_rows == 10

    def test_add_bbox_metadata_succeeds(self, apostrophe_file_with_bbox):
        """``add bbox-metadata`` rewrites a path with an apostrophe in place."""
        runner = CliRunner()
        result = runner.invoke(add, ["bbox-metadata", apostrophe_file_with_bbox])

        assert result.exit_code == 0, result.output
        assert "''" not in result.output
        geo = json.loads(pq.read_schema(apostrophe_file_with_bbox).metadata[b"geo"])
        assert geo["columns"]["geometry"]["covering"]["bbox"]["xmin"] == ["bbox", "xmin"]

    def test_crs_of_takes_a_raw_path(self, apostrophe_file):
        """The helper's contract is RAW in, like every duckdb_metadata getter."""
        from geoparquet_io.core.crs_utils import crs_of

        # No exception: the file is plainly there, whatever the CRS turns out to be.
        crs_of(apostrophe_file)

    @pytest.mark.parametrize(
        ("fixture", "extra_args"),
        [
            # The plain read path...
            ("buildings_test.gpkg", []),
            # ...and the linearized one, which re-reads the source separately.
            ("curved_geometry_test.gpkg", ["--linearize-curves"]),
        ],
    )
    def test_convert_geoparquet_from_gpkg_with_apostrophe(self, tmp_path, fixture, extra_args):
        """GeoPackage takes the *spatial* branch of the CRS detection, which escapes its argument.
        Escaped twice, the missing file would be reported as a missing CRS.
        """
        source = TEST_DATA_DIR / fixture
        gpkg = tmp_path / "o'brien.gpkg"
        gpkg.write_bytes(source.read_bytes())
        out = str(tmp_path / "out.parquet")

        runner = CliRunner()
        result = runner.invoke(convert, ["geoparquet", str(gpkg), out, *extra_args])

        assert result.exit_code == 0, result.output
        assert "o''brien" not in result.output
        assert pq.read_metadata(out).num_rows > 0

    def test_get_row_group_geo_stats_takes_a_raw_path(self, tmp_path):
        """The public API takes a raw path with an apostrophe."""
        from geoparquet_io.api import ops

        source = TEST_DATA_DIR / "fields_pgo_crs84_bbox_snappy.parquet"
        path = tmp_path / "o'brien.parquet"
        path.write_bytes(source.read_bytes())

        stats = ops.get_row_group_geo_stats(str(path))

        assert stats
        assert {"row_group_id", "xmin", "ymin", "xmax", "ymax"} <= set(stats[0])


class TestApostropheInOutputPath:
    """Commands accept an output path with an apostrophe."""

    def test_add_geometry_metrics_succeeds(self, apostrophe_file, tmp_path):
        """Was: ``Error: Cannot read schema: .../o'brien/out''_gm.parquet``."""
        out = str(tmp_path / "o'brien" / "out'_gm.parquet")
        runner = CliRunner()
        result = runner.invoke(add, ["geometry-metrics", apostrophe_file, out])

        assert result.exit_code == 0, result.output
        assert "''" not in result.output
        assert "metrics:area" in pq.read_schema(out).names

    def test_get_result_stats_quotes_the_output_path(self, tmp_path):
        """The stats helper quotes its output path.
        Exercised directly, because the CLI path needs a downloaded admin dataset.
        """
        from geoparquet_io.core.add.admin_divisions import _get_result_stats

        class _StubDataset:
            def get_output_column_name(self, level, prefix=None):
                return level

        out = str(tmp_path / "adm'_out.parquet")
        con = get_duckdb_connection(load_spatial=False)
        try:
            con.execute(
                "COPY (SELECT * FROM (VALUES (1, 'Europe'), (2, NULL)) AS t(id, continent)) "
                f"TO {sql_path(out)} (FORMAT PARQUET)"
            )
            total, with_admin, uniques = _get_result_stats(
                con, out, _StubDataset(), ["continent"], False
            )
        finally:
            con.close()

        assert total == 2
        assert with_admin == 1
        assert uniques == [("continent", 1)]

    def test_admin_divisions_dry_run_quotes_the_output_path(self, apostrophe_file, tmp_path):
        """The printed ``COPY ... TO '...'`` must be valid SQL too."""
        out = str(tmp_path / "adm'_out.parquet")
        runner = CliRunner()
        result = runner.invoke(
            add,
            [
                "admin-divisions",
                apostrophe_file,
                out,
                "--dataset",
                "gaul",
                "--levels",
                "continent",
                "--dry-run",
                "--no-cache",
            ],
        )

        assert result.exit_code == 0, result.output
        assert f"TO {sql_path(out)}" in result.output


class TestSqlPathLiteralRatchet:
    """The pre-commit check bans hand-written ``FROM '{path}'`` call sites, and ignores prose."""

    @staticmethod
    def _checker():
        return REPO_ROOT / "scripts" / "check_sql_path_literals.py"

    def test_baseline_is_empty(self):
        """The baseline is empty, so nothing is exempt.
        ``--update`` would record a new literal and make it pass; this test is what stops that.
        """
        entries = [
            line
            for line in (REPO_ROOT / "scripts" / "sql_path_literals_baseline.txt")
            .read_text(encoding="utf-8")
            .splitlines()
            if line.strip() and not line.startswith("#")
        ]
        assert entries == []

    def test_checker_is_wired_into_the_precommit_hook(self):
        """The hook's ``-f`` guard means a missing script would silently pass."""
        assert self._checker().exists()
        config = (REPO_ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
        assert "scripts/check_sql_path_literals.py" in config

    def test_current_tree_is_at_or_below_its_baseline(self):
        result = subprocess.run(
            [sys.executable, str(self._checker())],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
        assert result.returncode == 0, result.stdout + result.stderr

    @pytest.mark.parametrize(
        "source",
        [
            "q = f\"SELECT * FROM '{path}'\"\n",
            "q = f\"COPY (SELECT 1) TO '{out}' (FORMAT PARQUET)\"\n",
            "q = f\"SELECT * FROM read_parquet('{url}')\"\n",
        ],
    )
    def test_new_hand_written_literal_is_rejected(self, source):
        spec = importlib.util.spec_from_file_location("_sql_path_checker", self._checker())
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        assert module.PATTERN.search(source)

    @pytest.mark.parametrize(
        "source",
        [
            'q = f"SELECT * FROM {sql_path(path)}"\n',
            "# FROM '{path}' in a comment is prose, not code\n",
            "q = f\"SELECT {col} FROM t WHERE name = '{value}'\"\n",
            # Prose in a docstring is not a call site either -- and counting it
            # would let a reworded docstring pay for a real new violation.
            '"""Never write FROM \'{path}\' by hand; use sql_path()."""\n',
            'def f():\n    """Bad:  FROM \'{path}\'\n\n    Good: FROM {sql_path(path)}\n    """\n',
        ],
    )
    def test_correct_code_is_not_flagged(self, source, tmp_path):
        spec = importlib.util.spec_from_file_location("_sql_path_checker", self._checker())
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        probe = tmp_path / "probe.py"
        probe.write_text(source, encoding="utf-8")
        assert module.count_in(probe) == 0

    def test_docstring_prose_cannot_pay_for_a_new_violation(self, tmp_path):
        """Rewording a docstring must not free up a slot for a real interpolation."""
        checker = tmp_path / "scripts" / "check_sql_path_literals.py"
        checker.parent.mkdir()
        checker.write_text(self._checker().read_text(encoding="utf-8"), encoding="utf-8")
        for root in ("geoparquet_io", "plugins"):
            (tmp_path / root).mkdir()
        module = tmp_path / "geoparquet_io" / "reader.py"

        # A file whose docstring explains the rule by quoting the bad form.
        module.write_text(
            '"""Read a file.\n'
            "\n"
            "Never write FROM '{path}' by hand -- the escape gets forgotten.\n"
            "Prefer FROM {sql_path(path)}, which quotes and escapes in one step.\n"
            '"""\n'
            "\n"
            "\n"
            "def read(con, path):\n"
            "    return con.execute(f'SELECT * FROM {sql_path(path)}')\n",
            encoding="utf-8",
        )

        def run(*args):
            return subprocess.run(
                [sys.executable, str(checker), *args],
                cwd=tmp_path,
                capture_output=True,
                text=True,
                encoding="utf-8",
            )

        assert run("--update").returncode == 0
        assert run().returncode == 0, "the unmodified tree is its own baseline"

        # Reword the docstring down to one line, and spend the freed slot on a
        # real hand-written interpolation.
        module.write_text(
            '"""Read a file."""\n'
            "\n"
            "\n"
            "def read(con, path):\n"
            "    return con.execute(f\"SELECT * FROM '{path}'\")\n",
            encoding="utf-8",
        )

        result = run()
        assert result.returncode != 0, result.stdout + result.stderr
        assert "geoparquet_io/reader.py" in result.stdout


class TestDisplayedPathsAreNotEscaped:
    """A message shows the path the user typed, not its SQL escape."""

    @staticmethod
    def _assert_shows_raw(text, path):
        """No ``--`` prose line may carry an escaped path.
        In the echoed SQL, ``o''brien`` is the correct literal.
        """
        prose = [line for line in text.splitlines() if line.strip().startswith("--")]
        assert prose, text
        for line in prose:
            assert "o''brien" not in line, line
        assert str(path) in text, text

    def test_add_computed_column_dry_run_header(self, apostrophe_file, tmp_path, caplog):
        """The ``add_computed_column`` dry-run header shows the raw path."""
        from geoparquet_io.core.common import add_computed_column

        out = str(tmp_path / "o'brien" / "computed.parquet")
        with caplog.at_level(logging.INFO, logger="geoparquet_io"):
            add_computed_column(
                apostrophe_file,
                out,
                column_name="answer",
                sql_expression="42",
                dry_run=True,
            )

        assert f"-- Input file: {apostrophe_file}" in caplog.text
        self._assert_shows_raw(caplog.text, apostrophe_file)
        # The echoed COPY is SQL, so there the escape is correct -- and the
        # printed statement has to be runnable.
        assert f"TO {sql_path(out)}" in caplog.text

    def test_add_kdtree_dry_run_header(self, apostrophe_file, tmp_path):
        out = str(tmp_path / "kdtree.parquet")
        runner = CliRunner()
        result = runner.invoke(
            add, ["kdtree", apostrophe_file, out, "--partitions", "4", "--dry-run"]
        )

        assert result.exit_code == 0, result.output
        assert f"-- Input: {apostrophe_file}" in result.output
        self._assert_shows_raw(result.output, apostrophe_file)

    def test_add_quadkey_dry_run_header(self, apostrophe_file, tmp_path):
        out = str(tmp_path / "quadkey.parquet")
        runner = CliRunner()
        result = runner.invoke(add, ["quadkey", apostrophe_file, out, "--dry-run"])

        assert result.exit_code == 0, result.output
        assert f"-- Input file: {apostrophe_file}" in result.output
        self._assert_shows_raw(result.output, apostrophe_file)

    def test_add_admin_divisions_dry_run_header(self, apostrophe_file, tmp_path):
        out = str(tmp_path / "adm.parquet")
        runner = CliRunner()
        result = runner.invoke(
            add,
            [
                "admin-divisions",
                apostrophe_file,
                out,
                "--dataset",
                "gaul",
                "--levels",
                "continent",
                "--dry-run",
                "--no-cache",
            ],
        )

        assert result.exit_code == 0, result.output
        assert f"-- Input file: {apostrophe_file}" in result.output
        self._assert_shows_raw(result.output, apostrophe_file)


class TestEscapedValuesDoNotCrossFunctionBoundaries:
    """A function hands back a RAW path, so the next consumer cannot escape it twice."""

    def test_get_input_file_info_returns_a_raw_path(self, apostrophe_file):
        from geoparquet_io.core.partition.admin_hierarchical import _get_input_file_info

        input_path, _, _ = _get_input_file_info(apostrophe_file, verbose=False)

        assert input_path == apostrophe_file

    def test_admin_join_chain_escapes_the_raw_path_and_keeps_its_tables_bare(self, apostrophe_file):
        """The chain's relation alternates between the input path and a temp table.
        The RAW path is what reaches the SQL boundary, once.
        """
        from geoparquet_io.core.admin_datasets import OvertureAdminDataset, run_admin_join

        steps = []
        con = get_duckdb_connection(load_spatial=True)
        try:
            run_admin_join(
                con,
                OvertureAdminDataset(source_path="admin.parquet"),
                ["country", "region"],
                input_path=apostrophe_file,
                input_geom_col="geometry",
                input_bbox_col=None,
                admin_bbox_col=None,
                select_for=lambda levels, columns: "b.country AS admin_country",
                final_step=steps.append,
                dry_run=True,
                on_step=steps.append,
            )
        finally:
            con.close()

        first, second = (step.query for step in steps)
        assert f"FROM {sql_path(apostrophe_file)})" in first
        assert "FROM _gpio_admin_step_0)" in second


class TestBboxMetadataFallbackPath:
    """The ``add bbox-metadata`` fallback rewrite reads a RAW path.
    The same path goes to SQL and to the filesystem, so it is escaped only for SQL.
    """

    def test_apostrophe_in_the_directory(self, tmp_path, monkeypatch):
        import json

        import pyarrow.parquet as pq

        from geoparquet_io.core.add import bbox_metadata
        from geoparquet_io.core.parquet_footer import FooterPatchUnsupported

        (tmp_path / "o'brien").mkdir()
        path = str(tmp_path / "o'brien" / "points.parquet")
        geo = {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
        }
        con = get_duckdb_connection(load_spatial=True)
        try:
            con.execute(
                "COPY (SELECT {'xmin': 1.0::DOUBLE, 'ymin': 1.0::DOUBLE, 'xmax': 1.0::DOUBLE, "
                "'ymax': 1.0::DOUBLE} AS bbox, "
                "ST_AsWKB(ST_Point(1, 1))::BLOB AS geometry) "
                f"TO {sql_path(path)} (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE', "
                f"KV_METADATA {{geo: '{json.dumps(geo)}'}})"
            )
        finally:
            con.close()

        def refuse(*args, **kwargs):
            raise FooterPatchUnsupported("planted")

        monkeypatch.setattr("geoparquet_io.core.parquet_footer._patch_footer_file", refuse)
        bbox_metadata.add_bbox_metadata(path)

        written = json.loads(pq.read_metadata(path).metadata[b"geo"])
        assert "covering" in written["columns"]["geometry"]


class TestAggregateByAdminSource:
    """``_get_admin_ref`` escapes a per-level admin source path.
    That is ``--dataset-source`` or a cache file, so a home directory can hold the apostrophe.
    """

    def test_per_level_source_is_escaped(self, apostrophe_file):
        from geoparquet_io.core.admin_datasets import AdminDatasetFactory
        from geoparquet_io.core.process.aggregate.by_admin import _get_admin_ref

        dataset = AdminDatasetFactory.create("overture", source_path=apostrophe_file)
        assert dataset.supports_per_level_sources()

        ref = _get_admin_ref(dataset, "country")

        assert ref == f"read_parquet({sql_path(apostrophe_file)}, hive_partitioning=1)"

    def test_per_level_source_ref_is_runnable_sql(self, apostrophe_file):
        from geoparquet_io.core.admin_datasets import AdminDatasetFactory
        from geoparquet_io.core.process.aggregate.by_admin import _get_admin_ref

        dataset = AdminDatasetFactory.create("overture", source_path=apostrophe_file)
        ref = _get_admin_ref(dataset, "country")

        con = get_duckdb_connection(load_spatial=False)
        try:
            assert fetch_one(con.execute(f"SELECT count(*) FROM {ref}"))[0] == 10
        finally:
            con.close()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
