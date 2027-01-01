"""Six call sites route through `get_duckdb_connection()`, and the hook bans bare connects.

The factory's settings are asserted once; each call site pins only the kwargs it chose.
"""

from pathlib import Path

import pyarrow as pa
import pytest

from geoparquet_io.core.duckdb_utils import fetch_one
from geoparquet_io.core.duckdb_utils import get_duckdb_connection as real_get_duckdb_connection
from tests._precommit_hook import core_tree, hook_script, needs_bash, run_hook_script

TEST_DATA_DIR = Path(__file__).parent / "data"
GEOJSON_FILE = TEST_DATA_DIR / "buildings_test.geojson"

# Standard ISO WKB point (x=1, y=2), matches the byte-order-0x01 path.
WKB_POINT = b"\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@"


def _spy_factory(monkeypatch, module) -> list[dict]:
    """Patch ``module.get_duckdb_connection`` with a delegating spy; return each call's kwargs."""
    captured: list[dict] = []

    def spy(*args, **kwargs):
        assert not args, f"call site should pass keyword arguments, got {args!r}"
        captured.append(kwargs)
        return real_get_duckdb_connection(**kwargs)

    monkeypatch.setattr(module, "get_duckdb_connection", spy)
    return captured


def _kwargs_only_spy(monkeypatch, module) -> list[dict]:
    """Like ``_spy_factory``, but never loads httpfs, a possible network install."""
    captured: list[dict] = []

    def spy(**kwargs):
        captured.append(kwargs)
        return real_get_duckdb_connection(**{**kwargs, "load_httpfs": False})

    monkeypatch.setattr(module, "get_duckdb_connection", spy)
    return captured


class TestFactoryAppliesMandatorySettings:
    """The single place where get_duckdb_connection's mandatory settings are asserted."""

    def test_arrow_large_buffer_size_is_always_set(self):
        with real_get_duckdb_connection(load_spatial=False, load_httpfs=False) as con:
            setting = fetch_one(con.execute("SELECT current_setting('arrow_large_buffer_size')"))
        assert setting[0] is True

    def test_geometry_always_xy_is_set_when_spatial_is_loaded(self):
        with real_get_duckdb_connection(load_httpfs=False) as con:
            setting = fetch_one(con.execute("SELECT current_setting('geometry_always_xy')"))
        assert setting[0] is True


class TestBenchmarkGetFileInfo:
    """core/benchmark.py (get_file_info)."""

    def test_routes_through_factory(self, monkeypatch):
        import geoparquet_io.core.benchmark as benchmark

        captured = _spy_factory(monkeypatch, benchmark)

        info = benchmark.get_file_info(GEOJSON_FILE)

        assert "error" not in info, info
        assert info["feature_count"] > 0
        # Local file, and the geometry work needs the spatial extension that
        # the factory loads by default.
        assert captured == [{"load_httpfs": False}]


class TestBenchmarkDuckdb:
    """core/benchmark.py (benchmark_duckdb)."""

    def test_routes_through_factory(self, monkeypatch, tmp_path):
        import geoparquet_io.core.benchmark as benchmark

        captured = _spy_factory(monkeypatch, benchmark)
        output_path = tmp_path / "out.parquet"

        benchmark.benchmark_duckdb(GEOJSON_FILE, output_path)

        assert output_path.exists()
        assert captured == [{"load_httpfs": False}]

    def test_factory_setup_is_outside_the_measured_window(self, monkeypatch, tmp_path):
        """The connection is built before the timer starts.

        Extension loading is overhead the GeoPandas/pyogrio arms never pay, so it would bias them.
        """
        import geoparquet_io.core.benchmark as benchmark

        events: list[str] = []
        real_factory = benchmark.get_duckdb_connection
        real_time = benchmark.time

        def spy_factory(**kwargs):
            events.append("connect")
            return real_factory(**kwargs)

        class _TimeSpy:
            """Proxy benchmark's `time` module, recording perf_counter calls.

            Scoped to the benchmark module, so it cannot disturb pytest's own perf_counter use.
            """

            def __getattr__(self, name):
                return getattr(real_time, name)

            def perf_counter(self):
                events.append("timer")
                return real_time.perf_counter()

        monkeypatch.setattr(benchmark, "get_duckdb_connection", spy_factory)
        monkeypatch.setattr(benchmark, "time", _TimeSpy())

        benchmark.benchmark_duckdb(GEOJSON_FILE, tmp_path / "out.parquet")

        assert "connect" in events, "benchmark_duckdb never built a connection"
        assert "timer" in events, "benchmark_duckdb never started its timer"
        assert events.index("connect") < events.index("timer"), (
            f"connection setup landed inside the measured window: {events}"
        )


class TestWkbToWktPreview:
    """core/inspect_utils.py (wkb_to_wkt_preview)."""

    def test_routes_through_factory(self, monkeypatch):
        import geoparquet_io.core.inspect_utils as inspect_utils

        captured = _spy_factory(monkeypatch, inspect_utils)

        wkt = inspect_utils.wkb_to_wkt_preview(WKB_POINT)

        assert "POINT" in wkt
        # Converts bytes in memory, so no httpfs. None is the auto sentinel: the factory loads
        # spatial only when DuckDB's core lacks the GEOMETRY functions.
        assert captured == [{"load_spatial": None, "load_httpfs": False}]


class TestGetColumnStatistics:
    """core/inspect_utils.py (get_column_statistics)."""

    def test_routes_through_factory_and_computes_stats(self, monkeypatch, fields_v2_file):
        import geoparquet_io.core.inspect_utils as inspect_utils

        captured = _spy_factory(monkeypatch, inspect_utils)

        columns_info = [{"name": "id", "is_geometry": False}]
        stats = inspect_utils.get_column_statistics(fields_v2_file, columns_info)

        # Per-column failures become a default dict, so assert values, not keys.
        # APPROX_COUNT_DISTINCT is an estimate that differs between DuckDB versions.
        assert 80 <= stats["id"]["unique"] <= 120
        assert stats["id"]["nulls"] == 0
        assert captured == [{"load_httpfs": False}]

    def test_requests_httpfs_for_a_remote_file(self, monkeypatch):
        """A local file needs no httpfs, but a cloud-storage one does."""
        import geoparquet_io.core.inspect_utils as inspect_utils

        captured = _kwargs_only_spy(monkeypatch, inspect_utils)

        # Even an empty column list queries the file, and that would leave the machine.
        monkeypatch.setattr(inspect_utils, "compute_column_statistics", lambda *args: {})
        inspect_utils.get_column_statistics("s3://example-bucket/data.parquet", [])

        assert captured == [{"load_httpfs": True}]


class TestDiskRewriteWriteFromTable:
    """core/write_strategies/disk_rewrite.py (write_from_table)."""

    def test_routes_through_factory(self, monkeypatch, tmp_path):
        import geoparquet_io.core.write_strategies.disk_rewrite as disk_rewrite

        captured = _spy_factory(monkeypatch, disk_rewrite)

        table = pa.table({"id": [1, 2, 3], "geometry": [WKB_POINT] * 3})
        strategy = disk_rewrite.DiskRewriteStrategy()
        output_path = str(tmp_path / "out.parquet")

        strategy.write_from_table(
            table=table,
            output_path=output_path,
            geometry_column="geometry",
            geoparquet_version="1.1",
            compression="ZSTD",
            compression_level=None,
            row_group_size_mb=None,
            row_group_rows=None,
            verbose=False,
        )

        assert Path(output_path).exists()
        # Writes to a local temp file; the input is an in-memory Arrow table.
        assert captured == [{"load_httpfs": False}]


@needs_bash
class TestAntipatternHookBansBareConnect:
    """Self-test that the extended duckdb-antipatterns hook rejects a bare
    ``duckdb.connect(`` reintroduced outside core/duckdb_utils.py."""

    @staticmethod
    def _hook_script():
        """Extract the duckdb-antipatterns hook script from
        .pre-commit-config.yaml, exactly as pre-commit would invoke it."""
        return hook_script("duckdb-antipatterns")

    def _run_hook(self, cwd):
        return run_hook_script(self._hook_script(), cwd)

    def _write_workspace(self, tmp_path, extra_files):
        """Build an isolated `geoparquet_io/` tree, so xdist workers never touch the repo."""
        # A minimal stand-in for the factory's own internal connect, which
        # must stay exempt.
        files = {
            "duckdb_utils.py": (
                "def get_duckdb_connection(config=None):\n"
                "    con = duckdb.connect(config=config) if config else duckdb.connect()\n"
                "    return con\n"
            ),
            **extra_files,
        }
        return core_tree(tmp_path, files)

    def test_hook_rejects_reintroduced_bare_connect(self, tmp_path):
        """A bare `duckdb.connect(` in a core module other than
        duckdb_utils.py must fail the hook."""
        workspace = self._write_workspace(
            tmp_path,
            {"some_module.py": "import duckdb\n\ncon = duckdb.connect()\n"},
        )
        result = self._run_hook(cwd=workspace)
        assert result.returncode != 0
        assert "duckdb.connect" in (result.stdout + result.stderr)

    def test_hook_ignores_the_factorys_own_internal_connect(self, tmp_path):
        """duckdb_utils.py's own `duckdb.connect(...)` must stay allowed —
        it's the factory's internal implementation, not a bypass."""
        workspace = self._write_workspace(tmp_path, {})
        result = self._run_hook(cwd=workspace)
        assert result.returncode == 0, result.stdout + result.stderr

    @pytest.mark.parametrize(
        ("label", "source"),
        [
            ("alias_import", "import duckdb as d\n\ncon = d.connect()\n"),
            ("symbol_import", "from duckdb import connect\n\ncon = connect()\n"),
            ("implicit_sql", 'import duckdb\n\nduckdb.sql("select 1")\n'),
            ("implicit_execute", 'import duckdb\n\nduckdb.execute("select 1")\n'),
            ("implicit_read_parquet", 'import duckdb\n\nduckdb.read_parquet("f")\n'),
        ],
    )
    def test_hook_rejects_evasions_of_the_duckdb_prefix(self, tmp_path, label, source):
        """The hook rejects the other ways past the factory.

        These are a module alias, a direct `connect` import and the implicit default connection.
        """
        workspace = self._write_workspace(tmp_path, {f"{label}.py": source})
        result = self._run_hook(cwd=workspace)
        assert result.returncode != 0, result.stdout + result.stderr

    def test_hook_honors_the_allow_bare_connect_escape_hatch(self, tmp_path):
        """A deliberate plain connection stays possible, mirroring the
        `# allow-cwd-change` hatch on the no-cwd-change-in-tests hook."""
        workspace = self._write_workspace(
            tmp_path,
            {"deliberate.py": "import duckdb\n\ncon = duckdb.connect()  # allow-bare-connect\n"},
        )
        result = self._run_hook(cwd=workspace)
        assert result.returncode == 0, result.stdout + result.stderr

    def test_hook_does_not_exempt_a_nested_duckdb_utils_module(self, tmp_path):
        """The exemption is for the one real factory module, matched on the
        path field — not any file that happens to be named duckdb_utils.py."""
        nested = tmp_path / "geoparquet_io" / "core" / "partition"
        workspace = self._write_workspace(tmp_path, {})
        nested.mkdir(parents=True)
        (nested / "duckdb_utils.py").write_text(
            "import duckdb\n\ncon = duckdb.connect()\n", encoding="utf-8"
        )
        result = self._run_hook(cwd=workspace)
        assert result.returncode != 0, result.stdout + result.stderr
