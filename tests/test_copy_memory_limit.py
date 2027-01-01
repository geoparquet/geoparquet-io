"""The plain-COPY write path is memory-bounded like the duckdb-kv strategy.

The default is a share of the cgroup ceiling, not of free memory, which counts page cache.
"""

from __future__ import annotations

import json
import sys
from types import SimpleNamespace

import duckdb
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core import memory_limits
from geoparquet_io.core.duckdb_utils import (
    fetch_one,
    get_duckdb_connection,
    restore_duckdb_settings,
    sql_path,
)
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.sizing import displayed_size_max, parse_size_string
from geoparquet_io.core.write_funnels import write_parquet_with_metadata

GIB = 1024**3


def _points_parquet(con, path: str, rows: int = 2000) -> str:
    con.execute("INSTALL spatial; LOAD spatial;")
    con.execute(
        f"""COPY (SELECT i AS id, ST_Point((i % 500) * 0.001, (i % 499) * 0.001) AS geometry
            FROM range({rows}) t(i))
            TO {sql_path(path)} (FORMAT PARQUET)"""
    )
    return f"SELECT * FROM read_parquet({sql_path(path)})"


def _setting(con, key):
    return fetch_one(con.execute(f"SELECT current_setting('{key}')"))[0]


@pytest.fixture
def con():
    connection = get_duckdb_connection()
    yield connection
    connection.close()


class TestFastPathMemoryLimit:
    def test_convert_to_2_0_write_memory_is_used(self, test_data_dir, tmp_path):
        """2.0 output skips the duckdb-kv strategy; the flag must not vanish there."""
        result = CliRunner().invoke(
            cli,
            [
                "convert",
                "geoparquet",
                str(test_data_dir / "buildings_test.geojson"),
                str(tmp_path / "out.parquet"),
                "--geoparquet-version",
                "2.0",
                "--write-memory",
                "523MB",
                "--verbose",
            ],
        )
        assert result.exit_code == 0, result.output
        assert "DuckDB memory limit: 523MB" in result.output

    def test_fast_path_limit_is_enforced(self, tmp_path, con):
        """The limit is really SET for the COPY, not only logged."""
        query = _points_parquet(con, str(tmp_path / "src.parquet"), rows=200_000)
        with pytest.raises(duckdb.OutOfMemoryException):
            write_parquet_with_metadata(
                con,
                f"{query} ORDER BY id DESC",
                str(tmp_path / "out.parquet"),
                geoparquet_version="2.0",
                memory_limit="1MB",
            )

    @pytest.mark.fresh_duckdb
    def test_fast_path_default_leaves_headroom_under_the_ceiling(
        self, tmp_path, monkeypatch, caplog
    ):
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: 10 * GIB)
        # Opened under the same stub, so the session limit is the 5.0GB default the write applies.
        # One opened earlier carries the host's share, which on a small host is stricter than 5.0GB.
        connection = get_duckdb_connection()
        try:
            query = _points_parquet(connection, str(tmp_path / "src.parquet"))
            write_parquet_with_metadata(
                connection,
                query,
                str(tmp_path / "out.parquet"),
                geoparquet_version="2.0",
                verbose=True,
            )
        finally:
            connection.close()
        assert "DuckDB memory limit: 5.0GiB" in caplog.text

    def test_small_ceiling_formats_in_megabytes(self, monkeypatch):
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: GIB)
        assert memory_limits.default_memory_limit() == "512MiB"

    def test_unknown_ceiling_leaves_duckdb_default(self, tmp_path, monkeypatch, caplog, con):
        """No ceiling to measure: keep DuckDB's own limit rather than invent one."""
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: None)
        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        write_parquet_with_metadata(
            con, query, str(tmp_path / "out.parquet"), geoparquet_version="2.0", verbose=True
        )
        # A zero limit cannot reach the thread-cap calculation: even reading
        # the saved settings needs memory and fails before entering the scope.
        with duckdb.connect() as empty:
            empty.execute("SET memory_limit = '0B'")
            with pytest.raises(duckdb.OutOfMemoryException):
                with memory_limits.scoped_write_memory_limit(empty, None, verbose=False):
                    pytest.fail("a zero-memory connection entered the write scope")
        assert "DuckDB memory limit" not in caplog.text
        assert (tmp_path / "out.parquet").exists()

    def test_limit_holds_during_the_write_and_is_restored_after(self, con):
        """The connection is the caller's; one write must not leave its limit behind."""
        before = _setting(con, "memory_limit")
        with memory_limits.scoped_write_memory_limit(con, "700MB", verbose=False):
            assert _setting(con, "memory_limit") == "667.5 MiB"
        assert _setting(con, "memory_limit") == before

    @pytest.mark.parametrize("caller_limit", ["3GB", "1000MB", "123456789B"])
    def test_caller_set_limit_survives_a_write(self, tmp_path, con, caller_limit):
        """DuckDB displays sizes truncated, so a naive restore reset them to its default."""
        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        con.execute(f"SET memory_limit = '{caller_limit}'")
        before = _setting(con, "memory_limit")
        for i in range(3):  # a partition loop: no drift from one write to the next
            write_parquet_with_metadata(
                con,
                query,
                str(tmp_path / f"out{i}.parquet"),
                geoparquet_version="2.0",
                memory_limit="700MB",
            )
            assert _setting(con, "memory_limit") == before

    def test_default_does_not_loosen_a_stricter_caller_limit(self, con, monkeypatch):
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: 100 * GIB)
        con.execute("SET memory_limit = '1GB'")
        with memory_limits.scoped_write_memory_limit(con, None, verbose=False):
            assert _setting(con, "memory_limit") == "953.6 MiB"

    def test_default_tightens_duckdbs_own_default(self, con, monkeypatch):
        con.execute("RESET memory_limit")
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: GIB)
        with memory_limits.scoped_write_memory_limit(con, None, verbose=False):
            assert _setting(con, "memory_limit") == "512.0 MiB"  # 512MiB

    def test_threads_shrink_with_the_limit_and_come_back(self, con):
        """Under ~250MB a thread, DuckDB raises OutOfMemory instead of spilling."""
        con.execute("SET threads = 8")
        with memory_limits.scoped_write_memory_limit(con, "2GiB", verbose=False):
            assert _setting(con, "threads") == 4
        assert _setting(con, "threads") == 8

    def test_threads_untouched_when_the_limit_affords_them(self, con):
        con.execute("SET threads = 2")
        with memory_limits.scoped_write_memory_limit(con, "8GiB", verbose=False):
            assert _setting(con, "threads") == 2

    def test_settings_restored_when_the_write_fails(self, con):
        con.execute("SET threads = 8")
        before = _setting(con, "memory_limit")
        with pytest.raises(RuntimeError):
            with memory_limits.scoped_write_memory_limit(con, "600MB", verbose=False):
                raise RuntimeError("boom")
        assert (_setting(con, "memory_limit"), _setting(con, "threads")) == (before, 8)


class TestEveryStrategyHonoursTheLimit:
    """``memory_limit`` caps the DuckDB work of every strategy, not only duckdb-kv."""

    @pytest.mark.parametrize("strategy", ["duckdb-kv", "in-memory", "streaming", "disk-rewrite"])
    def test_query_write_is_bounded(self, tmp_path, con, strategy):
        query = _points_parquet(con, str(tmp_path / "src.parquet"), rows=200_000)
        with pytest.raises(duckdb.OutOfMemoryException):
            write_parquet_with_metadata(
                con,
                f"{query} ORDER BY id DESC",
                str(tmp_path / "out.parquet"),
                geoparquet_version="1.1",
                write_strategy=strategy,
                memory_limit="1MB",
            )

    @pytest.mark.parametrize("strategy", ["duckdb-kv", "disk-rewrite"])
    def test_table_write_is_bounded(self, tmp_path, con, strategy, caplog):
        """The table strategies that open a DuckDB connection bound it too."""
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        table = con.sql(query).arrow().read_all()
        write_geoparquet_table(
            table,
            str(tmp_path / "out.parquet"),
            write_strategy=strategy,
            memory_limit="517MB",
            verbose=True,
        )
        assert "DuckDB memory limit: 517MB" in caplog.text

    @pytest.mark.parametrize(
        "table",
        [None, "disk-rewrite", "duckdb-kv"],
        ids=["funnel_query", "disk_rewrite_table", "duckdb_kv_table"],
    )
    def test_the_row_group_sample_is_bounded(self, tmp_path, con, monkeypatch, table):
        """An MB target samples the query before any strategy's scope was entered."""
        from geoparquet_io.core import parquet_writer
        from geoparquet_io.core.write_funnels import write_geoparquet_table

        real = parquet_writer.resolve_row_group_rows_for_query
        sampled: list[str] = []

        def recording(con_, query, row_group_rows, *args, **kwargs):
            if row_group_rows is None:  # a sample is taken only without a row count
                sampled.append(_setting(con_, "memory_limit"))
            return real(con_, query, row_group_rows, *args, **kwargs)

        monkeypatch.setattr(parquet_writer, "resolve_row_group_rows_for_query", recording)
        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        out = str(tmp_path / "out.parquet")
        if table:
            write_geoparquet_table(
                con.sql(query).arrow().read_all(),
                out,
                write_strategy=table,
                row_group_size_mb=1,
                memory_limit="517MB",
            )
        else:
            write_parquet_with_metadata(
                con, query, out, geoparquet_version="2.0", row_group_size_mb=1, memory_limit="517MB"
            )
        bounded = duckdb.connect()
        bounded.execute("SET memory_limit='517MB'")
        expected = _setting(bounded, "memory_limit")
        bounded.close()
        assert sampled and set(sampled) == {expected}

    def test_disk_rewrite_bounds_every_scan_of_the_write(self, tmp_path, con, monkeypatch):
        """The stats scan before the COPY and the type scan after it ran unbounded."""
        from geoparquet_io.core.write_strategies import disk_rewrite

        seen: dict[str, list[str]] = {}

        def spy(name):
            real = getattr(disk_rewrite, name)

            def recording(*args, **kwargs):
                seen.setdefault(name, []).append(_setting(con, "memory_limit"))
                return real(*args, **kwargs)

            monkeypatch.setattr(disk_rewrite, name, recording)

        spy("geometry_stats_of")
        spy("missing_geometry_types")
        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        write_parquet_with_metadata(
            con,
            f"SELECT *, geometry AS boundary FROM ({query})",
            str(tmp_path / "out.parquet"),
            geoparquet_version="1.1",
            write_strategy="disk-rewrite",
            row_group_size_mb=1,
            memory_limit="517MB",
        )
        bounded = duckdb.connect()
        bounded.execute("SET memory_limit='517MB'")
        expected = _setting(bounded, "memory_limit")
        bounded.close()
        assert seen.keys() == {"geometry_stats_of", "missing_geometry_types"}
        assert {v for values in seen.values() for v in values} == {expected}

    def test_streaming_closes_its_reader_before_restoring_settings(
        self, tmp_path, con, monkeypatch
    ):
        """A mid-stream failure closes the reader before the settings are restored.

        DuckDB 2.0 refuses any statement on a connection whose reader is open.
        """
        import itertools

        import pyarrow as pa

        from geoparquet_io.core.write_strategies import arrow_streaming

        readers, open_at_restore = [], []
        real_regroup = arrow_streaming.regroup
        real_restore = memory_limits.restore_duckdb_settings

        def failing_regroup(reader, batch_size):
            readers.append(reader)
            yield from itertools.islice(real_regroup(reader, batch_size), 1)
            raise RuntimeError("mid-stream")

        def restore(*args, **kwargs):
            try:
                readers[-1].read_next_batch()
                open_at_restore.append(True)
            except (pa.ArrowInvalid, StopIteration):
                open_at_restore.append(False)
            return real_restore(*args, **kwargs)

        monkeypatch.setattr(arrow_streaming, "regroup", failing_regroup)
        monkeypatch.setattr(memory_limits, "restore_duckdb_settings", restore)
        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        con.execute("SET threads=3")
        before = _setting(con, "memory_limit")
        with pytest.raises(RuntimeError, match="mid-stream"):
            write_parquet_with_metadata(
                con,
                query,
                str(tmp_path / "out.parquet"),
                geoparquet_version="1.1",
                write_strategy="streaming",
                row_group_rows=100,
                memory_limit="517MB",
            )
        assert open_at_restore == [False]
        assert (_setting(con, "memory_limit"), _setting(con, "threads")) == (before, 3)


@pytest.mark.fresh_duckdb
class TestResolveLimitReadsTheSessionThroughTheDisplay:
    """``current_setting`` truncates a size, so "5.0GB" reads back as "4.6 GiB".

    The comparison allows that display step, but leaves a genuinely stricter limit alone.
    """

    @pytest.fixture
    def bounded(self, monkeypatch):
        """A connection carrying gpio's own default for a 10 GiB ceiling: 5.0GB."""
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: 10 * GIB)
        connection = get_duckdb_connection(load_spatial=False)
        yield connection
        connection.close()

    def test_the_connections_own_default_is_recognised_and_re_set(self, bounded):
        assert _setting(bounded, "memory_limit") == "5.0 GiB"
        assert memory_limits._resolve_limit(bounded, None) == "5.0GiB"

    def test_a_stricter_caller_limit_is_still_left_alone(self, bounded):
        bounded.execute("SET memory_limit = '300MB'")
        assert memory_limits._resolve_limit(bounded, None) is None

    def test_a_looser_caller_limit_is_tightened_to_the_default(self, bounded):
        bounded.execute("SET memory_limit = '100GB'")
        assert memory_limits._resolve_limit(bounded, None) == "5.0GiB"

    def test_an_explicit_limit_wins_whatever_the_session_says(self, bounded):
        bounded.execute("SET memory_limit = '300MB'")
        assert memory_limits._resolve_limit(bounded, "700MB") == "700MB"


class TestRestoreSettings:
    def test_engine_default_comes_back(self, con):
        before = _setting(con, "memory_limit")
        con.execute("SET memory_limit = '1GB'")
        restore_duckdb_settings(con, {"memory_limit": before})
        assert _setting(con, "memory_limit") == before

    def test_setting_names_are_checked(self, con):
        with pytest.raises(ValueError, match="setting name"):
            restore_duckdb_settings(con, {"threads; DROP TABLE x": 1})
        before = _setting(con, "threads")
        with pytest.raises(ValueError, match="setting name"):
            with memory_limits.pin_duckdb_settings(con, {"threads; DROP TABLE x": 1}):
                pytest.fail("invalid setting entered the scope")
        assert _setting(con, "threads") == before
        original = _setting(con, "disabled_optimizers")
        with pytest.raises(RuntimeError, match="restore"):
            with memory_limits.pin_duckdb_settings(
                con, {"disabled_optimizers": "statistics_propagation"}
            ):
                assert _setting(con, "disabled_optimizers") == "statistics_propagation"
                raise RuntimeError("restore")
        assert _setting(con, "disabled_optimizers") == original
        with memory_limits.pin_duckdb_settings(con, {"threads": 1}):
            with pytest.raises(RuntimeError, match="reset"):
                with memory_limits.pin_duckdb_settings(con, {"threads": None}):
                    assert int(_setting(con, "threads")) >= 1
                    raise RuntimeError("reset")
            assert _setting(con, "threads") == 1
        assert _setting(con, "threads") == before


class TestDisplayedSizeMax:
    """One display step up: what a truncated size could be hiding."""

    @pytest.mark.parametrize(
        "displayed, expected",
        [
            ("7.4 GiB", "7.5GiB"),
            ("7.9 GiB", "8.0GiB"),  # the tenth carries into the whole number
            ("286.1 MiB", "286.2MiB"),
            ("0 bytes", None),  # not a truncated size: nothing to allow for
            ("lots", None),
        ],
    )
    def test_one_step_up_from_the_display(self, displayed, expected):
        assert displayed_size_max(displayed) == expected


def _fake_cgroups(tmp_path, proc_lines: list[str], files: dict[str, str]):
    proc = tmp_path / "proc_self_cgroup"
    proc.write_text("\n".join(proc_lines) + "\n", encoding="utf-8")
    root = tmp_path / "cgroup"
    for rel, value in files.items():
        f = root / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(value + "\n", encoding="utf-8")
    return str(proc), str(root)


class TestCgroupMemory:
    def test_v2_limit_on_an_ancestor_of_the_process_cgroup(self, tmp_path):
        """Slurm (cgroup v2): the job cgroup carries the cap, the task cgroup says max."""
        proc, root = _fake_cgroups(
            tmp_path,
            ["0::/system.slice/slurmstepd.scope/job_195428/step_batch/user/task_0"],
            {
                "memory.max": "max",
                "system.slice/slurmstepd.scope/job_195428/memory.max": str(120 * GIB),
                "system.slice/slurmstepd.scope/job_195428/memory.current": str(20 * GIB),
                "system.slice/slurmstepd.scope/job_195428/step_batch/user/task_0/memory.max": (
                    "max"
                ),
            },
        )
        assert memory_limits._cgroup_limit(proc, root) == 120 * GIB

    def test_v1_memory_controller_path(self, tmp_path):
        """Slurm on Rocky 8 (cgroup v1): the limit lives under the memory hierarchy."""
        proc, root = _fake_cgroups(
            tmp_path,
            [
                "11:cpuset:/slurm/uid_1000/job_195428/step_batch",
                "4:memory:/slurm/uid_1000/job_195428/step_batch",
                "1:name=systemd:/system.slice/slurmd.service",
            ],
            {
                "memory/memory.limit_in_bytes": str(2**63 - 4096),
                "memory/slurm/uid_1000/job_195428/memory.limit_in_bytes": str(120 * GIB),
                "memory/slurm/uid_1000/job_195428/memory.usage_in_bytes": str(GIB),
                "memory/slurm/uid_1000/job_195428/step_batch/memory.limit_in_bytes": str(
                    2**63 - 4096
                ),
            },
        )
        assert memory_limits._cgroup_limit(proc, root) == 120 * GIB

    def test_tightest_ancestor_wins(self, tmp_path):
        proc, root = _fake_cgroups(
            tmp_path,
            ["0::/outer/inner"],
            {"outer/memory.max": str(64 * GIB), "outer/inner/memory.max": str(8 * GIB)},
        )
        assert memory_limits._cgroup_limit(proc, root) == 8 * GIB

    def test_container_root_cgroup_still_detected(self, tmp_path):
        """A cgroup namespace (Docker, Kubernetes) shows the process at the root."""
        proc, root = _fake_cgroups(tmp_path, ["0::/"], {"memory.max": str(4 * GIB)})
        assert memory_limits._cgroup_limit(proc, root) == 4 * GIB

    def test_no_cgroup_information(self, tmp_path):
        assert (
            memory_limits._cgroup_limit(str(tmp_path / "missing"), str(tmp_path / "missing_root"))
            is None
        )

    def test_unlimited_everywhere(self, tmp_path):
        proc, root = _fake_cgroups(
            tmp_path, ["0::/a"], {"memory.max": "max", "a/memory.max": "max"}
        )
        assert memory_limits._cgroup_limit(proc, root) is None

    def _point_at(self, monkeypatch, proc, root, ram):
        # memory_limits defers `import psutil` to call time, so patch psutil at its source.
        import psutil

        monkeypatch.setattr(memory_limits, "_PROC_SELF_CGROUP", proc)
        monkeypatch.setattr(memory_limits, "_CGROUP_ROOT", root)
        monkeypatch.setattr(psutil, "virtual_memory", lambda: SimpleNamespace(total=ram))

    def test_ceiling_is_the_cgroup_when_it_is_lower(self, tmp_path, monkeypatch):
        proc, root = _fake_cgroups(tmp_path, ["0::/job"], {"job/memory.max": str(2 * GIB)})
        self._point_at(monkeypatch, proc, root, ram=64 * GIB)
        assert memory_limits.memory_ceiling() == 2 * GIB

    def test_ceiling_is_ram_when_it_is_lower(self, tmp_path, monkeypatch):
        proc, root = _fake_cgroups(tmp_path, ["0::/job"], {"job/memory.max": str(64 * GIB)})
        self._point_at(monkeypatch, proc, root, ram=8 * GIB)
        assert memory_limits.memory_ceiling() == 8 * GIB

    def test_busy_job_cgroup_still_gets_half_its_cap(self, tmp_path, monkeypatch):
        """A job whose cgroup usage is at the cap (page cache) still gets half the cap."""
        proc, root = _fake_cgroups(
            tmp_path,
            ["0::/slurm/job_1/step_batch"],
            {
                "slurm/job_1/memory.max": str(120 * GIB),
                "slurm/job_1/memory.current": str(int(119.9 * GIB)),
            },
        )
        self._point_at(monkeypatch, proc, root, ram=512 * GIB)
        assert memory_limits.default_memory_limit() == "60.0GiB"


class TestCeilingWithoutPsutil:
    """A host that vendors the embeddable surface may not ship psutil, so it must stay optional.

    ``sys.modules["psutil"] = None`` makes ``import psutil`` raise ImportError.
    """

    @pytest.fixture(autouse=True)
    def no_psutil(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "psutil", None)

    def _point_at(self, monkeypatch, proc, root):
        monkeypatch.setattr(memory_limits, "_PROC_SELF_CGROUP", proc)
        monkeypatch.setattr(memory_limits, "_CGROUP_ROOT", root)

    def test_ceiling_is_the_cgroup_cap(self, tmp_path, monkeypatch):
        proc, root = _fake_cgroups(tmp_path, ["0::/job"], {"job/memory.max": str(2 * GIB)})
        self._point_at(monkeypatch, proc, root)
        assert memory_limits.memory_ceiling() == 2 * GIB
        assert memory_limits.default_memory_limit() == "1.0GiB"

    def test_ceiling_is_unknown_without_a_cgroup_cap(self, tmp_path, monkeypatch):
        self._point_at(monkeypatch, str(tmp_path / "missing"), str(tmp_path / "missing_root"))
        assert memory_limits.memory_ceiling() is None
        assert memory_limits.default_memory_limit() is None

    @pytest.mark.fresh_duckdb
    def test_connection_opens_with_duckdbs_own_default(self, tmp_path, monkeypatch):
        self._point_at(monkeypatch, str(tmp_path / "missing"), str(tmp_path / "missing_root"))
        con = get_duckdb_connection(load_spatial=False, load_httpfs=False)
        try:
            plain = duckdb.connect()
            assert _setting(con, "memory_limit") == _setting(plain, "memory_limit")
            plain.close()
        finally:
            con.close()

    def test_spill_sweep_keeps_everything(self, tmp_path):
        """Without psutil, liveness is unknowable, so the sweep must not delete."""
        from geoparquet_io.core.duckdb_utils import sweep_orphaned_spill_dirs

        leftover = tmp_path / "gpio-spill-999999999-0123456789ab"
        leftover.mkdir()
        assert sweep_orphaned_spill_dirs(tmp_path) == []
        assert leftover.is_dir()


class TestConvertSortsOnce:
    """Convert sorts the input once: the invalid-geometry count does not run over the ordered query.

    DuckDB keeps an ORDER BY inside a COUNT subquery, so counting there would sort everything.
    """

    @pytest.mark.parametrize(
        "source", ["buildings_test.geojson", "buildings_test.parquet", "points_geometry.csv"]
    )
    def test_repair_count_query_is_not_sorted(self, test_data_dir, tmp_path, monkeypatch, source):
        from geoparquet_io.core import convert as convert_mod
        from geoparquet_io.core.geometry_repair import repair_query_geometry

        src = test_data_dir / source
        seen = []

        def spy(con, query, geometry_column, *, repair=True, **kwargs):
            seen.append(query)
            return repair_query_geometry(con, query, geometry_column, repair=repair, **kwargs)

        monkeypatch.setattr(convert_mod, "repair_query_geometry", spy)
        out = tmp_path / "out.parquet"
        convert_mod.convert_to_geoparquet(str(src), str(out), geoparquet_version="2.0")
        assert seen, "repair_query_geometry was not called"
        assert all("ORDER BY" not in q.upper() for q in seen)
        assert out.exists()


class TestDirectCopyMemoryLimit:
    """Direct ``COPY ... TO`` sites run inside ``scoped_write_memory_limit``.

    The scope restores the caller's limit and threads, and never loosens a stricter limit.
    """

    @staticmethod
    def _spy_scoped_limit(monkeypatch, module, record):
        """Route ``module``'s scoped_write_memory_limit through a recorder.

        Records ``(memory_limit_arg, displayed_limit, threads)`` right after the wrapped COPY ran.
        """
        from contextlib import contextmanager

        real = module.scoped_write_memory_limit

        @contextmanager
        def wrapper(con, memory_limit, verbose, **kwargs):
            with real(con, memory_limit, verbose, **kwargs):
                try:
                    yield
                finally:
                    record.append(
                        (
                            memory_limit,
                            str(_setting(con, "memory_limit")),
                            int(str(_setting(con, "threads"))),
                        )
                    )

        monkeypatch.setattr(module, "scoped_write_memory_limit", wrapper)

    def test_partition_staging_copy_holds_the_limit_and_restores_settings(
        self, tmp_path, con, monkeypatch
    ):
        """--write-memory bounds the PARTITION_BY COPY; the caller's session survives it."""
        from geoparquet_io.core.partition import staging

        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        con.execute("SET threads = 4")
        keys = ("memory_limit", "threads", "preserve_insertion_order")
        before = {key: _setting(con, key) for key in keys}
        seen = []
        self._spy_scoped_limit(monkeypatch, staging, seen)

        staging.run_partitioned_copy(
            con,
            f"SELECT *, id % 3 AS part FROM ({query})",
            ["part"],
            str(tmp_path / "staging"),
            True,  # the verbose COPY echo moved inside the scope with the COPY
            "700MB",
        )

        assert seen == [("700MB", "667.5 MiB", 1)]
        assert {key: _setting(con, key) for key in keys} == before
        parts = sorted(p.name for p in (tmp_path / "staging").iterdir())
        assert parts == ["part=0", "part=1", "part=2"]

    def test_pmtiles_split_copy_is_memory_bounded(self, tmp_path, monkeypatch, test_data_dir):
        """pmtiles chunking has no --write-memory, so the ceiling-based default applies."""
        from geoparquet_io.core import pmtiles_chunks as pc
        from geoparquet_io.core.bbox_structure import dataset_bounds
        from geoparquet_io.core.partition import staging

        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: 10 * GIB)
        seen = []
        self._spy_scoped_limit(monkeypatch, staging, seen)

        buildings = str(test_data_dir / "buildings_test.parquet")
        parts_dir = tmp_path / "out.pmtiles.parts"
        parts_dir.mkdir()
        pc._split_input(
            buildings,
            str(parts_dir),
            geometry_column="geometry",
            key_sql=pc.chunk_key_sql(
                "geometry", tuple(dataset_bounds(buildings, geometry_column="geometry")), 2, 2
            ),
            where=None,
            projection="*",
            scratch=str(tmp_path),
            verbose=False,
        )

        ((memory_limit_arg, during, _threads),) = seen
        assert memory_limit_arg is None
        limit_bytes = parse_size_string(during)
        assert limit_bytes is not None and limit_bytes <= 5 * GIB  # half the ceiling
        assert list(parts_dir.glob("chunk_*.parquet"))

    @pytest.mark.parametrize("write_memory", [None, "700MB"])
    def test_admin_cache_download_copy_is_memory_bounded(
        self, tmp_path, monkeypatch, con, write_memory
    ):
        """The cache download COPY of a multi-GB admin dataset is bounded too,
        by --write-memory when the command was given one."""
        from geoparquet_io.core import admin_datasets as ad

        _points_parquet(con, str(tmp_path / "src.parquet"))
        monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: 10 * GIB)
        dataset = ad.CurrentAdminDataset()
        dataset.memory_limit = write_memory
        monkeypatch.setattr(dataset, "get_default_source", lambda: str(tmp_path / "src.parquet"))
        monkeypatch.setattr(dataset, "get_s3_config", lambda: {})
        seen = []
        self._spy_scoped_limit(monkeypatch, ad, seen)

        cache_path = tmp_path / "cache" / "dataset.parquet"
        assert dataset._download_to_cache(cache_path) == cache_path
        assert cache_path.exists()
        ((memory_limit_arg, during, _threads),) = seen
        assert memory_limit_arg == write_memory
        if write_memory is not None:
            assert during == "667.5 MiB"
        limit_bytes = parse_size_string(during)
        assert limit_bytes is not None and limit_bytes <= 5 * GIB

    def test_admin_per_level_cache_copy_is_memory_bounded(self, tmp_path, monkeypatch):
        """Each level's Overture cache COPY runs inside one scoped limit, with no explicit limit.

        The connection is a mock, so this does not show what DuckDB does with it.
        """
        from contextlib import contextmanager
        from unittest.mock import MagicMock

        from geoparquet_io.core import admin_datasets as ad

        monkeypatch.setattr(ad, "get_cache_dir", lambda: tmp_path)
        mock_con = MagicMock()
        monkeypatch.setattr(ad, "open_bounded_connection", lambda **kwargs: mock_con)
        dataset = ad.OvertureAdminDataset()
        monkeypatch.setattr(dataset, "get_version", lambda: "2026-07-22.0")
        monkeypatch.setattr(dataset, "get_default_source", lambda: "s3://stub/divisions")

        scopes = []

        @contextmanager
        def fake_scope(con, memory_limit, verbose):
            before = mock_con.execute.call_count
            yield
            during = mock_con.execute.call_args_list[before:]
            assert any("COPY" in str(call.args[0]) for call in during), (
                "no COPY ran inside the memory-limit scope"
            )
            scopes.append(memory_limit)

        monkeypatch.setattr(ad, "scoped_write_memory_limit", fake_scope)

        dataset._download_per_level_caches()

        assert scopes == [None] * len(dataset.get_available_levels())

    def test_bbox_metadata_rewrite_fallback_is_memory_bounded(self, monkeypatch, places_v11_file):
        """The full-file rewrite behind an unpatchable footer streams one row group at a time.

        ``write_funnels.rewrite_footer_kv`` uses pyarrow and opens no DuckDB connection.
        """
        import pyarrow.parquet as pq

        from geoparquet_io.core import write_funnels
        from geoparquet_io.core.add import bbox_metadata as bm
        from geoparquet_io.core.parquet_footer import FooterPatchUnsupported

        def refuse(*args, **kwargs):
            raise FooterPatchUnsupported("forced for the test")

        def unbounded(*args, **kwargs):
            raise AssertionError("the fallback read the whole file")

        def no_duckdb(*args, **kwargs):
            raise AssertionError("the fallback opened a DuckDB connection")

        monkeypatch.setattr("geoparquet_io.core.parquet_footer._patch_footer_file", refuse)
        monkeypatch.setattr(pq, "read_table", unbounded)
        monkeypatch.setattr(write_funnels, "get_duckdb_connection", no_duckdb)

        bm.add_bbox_metadata(places_v11_file)

        assert b"covering" in pq.read_metadata(places_v11_file).metadata[b"geo"]


class TestDirectCopyRegressions:
    """What the scoped limit's restore must keep doing."""

    def test_a_stricter_caller_limit_survives_the_staging_copy(self, tmp_path, con):
        """The split must not loosen a limit the caller set (main set the default)."""
        from geoparquet_io.core.partition import staging

        query = _points_parquet(con, str(tmp_path / "src.parquet"))
        con.execute("SET memory_limit = '300MB'")
        before = _setting(con, "memory_limit")
        during = []
        real_execute = con.execute

        class Spy:
            def execute(self, sql, *args, **kwargs):
                if sql.lstrip().upper().startswith("COPY"):
                    during.append(
                        real_execute("SELECT current_setting('memory_limit')").fetchone()[0]
                    )
                return real_execute(sql, *args, **kwargs)

            def __getattr__(self, name):
                return getattr(con, name)

        staging.run_partitioned_copy(
            Spy(),
            f"SELECT *, id % 3 AS part FROM ({query})",
            ["part"],
            str(tmp_path / "staging"),
            False,
        )

        assert during == [before]
        assert _setting(con, "memory_limit") == before

    def test_the_no_geometry_duckdb_kv_write_honours_write_memory(self, tmp_path, monkeypatch):
        """duckdb-kv's no-geometry branch bounds its own COPY when partitioning."""
        from geoparquet_io.core.partition.common import partition_by_column
        from geoparquet_io.core.write_strategies import duckdb_kv

        source = tmp_path / "plain.parquet"
        con = get_duckdb_connection()
        try:
            con.execute(
                f"""COPY (SELECT i AS id, CAST(i % 3 AS VARCHAR) AS cat FROM range(300) t(i))
                    TO {sql_path(str(source))} (FORMAT PARQUET)"""
            )
        finally:
            con.close()
        seen = []
        TestDirectCopyMemoryLimit._spy_scoped_limit(monkeypatch, duckdb_kv, seen)

        partition_by_column(
            str(source),
            str(tmp_path / "out"),
            column_name="cat",
            skip_analysis=True,
            write=WriteOptions(memory_limit="700MB"),
        )

        assert seen, "the no-geometry write ran outside scoped_write_memory_limit"
        assert {(arg, during) for arg, during, _threads in seen} == {("700MB", "667.5 MiB")}

    def test_partition_admin_hands_write_memory_to_the_dataset(
        self, tmp_path, monkeypatch, places_test_file
    ):
        """--write-memory reaches the admin dataset whose downloads it bounds."""
        from geoparquet_io.core import admin_datasets
        from geoparquet_io.core.partition import admin_hierarchical as ah

        class Stop(Exception):
            pass

        seen = []

        class FakeDataset:
            memory_limit = None

            def get_dataset_name(self):
                return "fake"

            def validate_levels(self, levels):
                seen.append(self.memory_limit)
                raise Stop

        monkeypatch.setattr(
            admin_datasets.AdminDatasetFactory, "create", lambda *a, **k: FakeDataset()
        )

        with pytest.raises(Stop):
            ah.partition_by_admin_hierarchical(
                places_test_file,
                str(tmp_path / "out"),
                dataset_name="gaul",
                levels=["country"],
                memory_limit="700MB",
            )
        assert seen == ["700MB"]

    def test_add_admin_divisions_hands_write_memory_to_the_dataset(
        self, monkeypatch, places_test_file
    ):
        """The same for `add admin-divisions`, before its first download."""
        from geoparquet_io.core.add import admin_divisions as ad

        class Stop(Exception):
            pass

        seen = []

        class FakeDataset:
            memory_limit = None

            def get_dataset_name(self):
                return "fake"

            def validate_levels(self, levels):
                seen.append(self.memory_limit)
                raise Stop

        from geoparquet_io.core import admin_datasets

        monkeypatch.setattr(
            admin_datasets.AdminDatasetFactory, "create", lambda *a, **k: FakeDataset()
        )

        with pytest.raises(Stop):
            ad._setup_dataset_and_columns(
                places_test_file, "gaul", None, ["country"], False, memory_limit="700MB"
            )
        assert seen == ["700MB"]

        from geoparquet_io.core.process.aggregate.by_admin import aggregate_by_admin
        from geoparquet_io.core.process.overview.rollup import get_admin_country_context

        seen.clear()
        with pytest.raises(Stop):
            aggregate_by_admin(places_test_file, "unused.parquet", memory_limit="700MB")
        assert seen == ["700MB"]
        seen.clear()
        con = memory_limits.open_bounded_connection(memory_limit="700MB")
        try:
            for limit in (None, "700MB"):
                seen.clear()
                with pytest.raises(Stop):
                    get_admin_country_context(con, memory_limit=limit)
                assert seen == [limit]
        finally:
            con.close()


@pytest.mark.parametrize("strategy", ["duckdb-kv", "streaming", "disk-rewrite", "plain-copy"])
def test_the_scan_of_the_written_file_takes_the_writes_limit(tmp_path, monkeypatch, strategy):
    """``--write-memory``, or a stricter limit the caller set, reaches the scan of the output."""
    from geoparquet_io.core import write_funnels

    limits = []
    scan = memory_limits.scoped_bounded_connection

    def recording(**kwargs):
        limits.append(kwargs["memory_limit"])
        return scan(**kwargs)

    monkeypatch.setattr(memory_limits, "scoped_bounded_connection", recording)
    monkeypatch.setattr(memory_limits, "memory_ceiling", lambda: 64 * 1024**3)
    plain_copy = strategy == "plain-copy"
    if plain_copy:
        monkeypatch.setattr(write_funnels, "_write_strategy_output", None)
    # No located row leaves the 2.0 footer statistics empty, so that write has to scan as well.
    column = {"encoding": "WKB", "geometry_types": ["Point"], "bbox": [0, 0, 0, 0], "epoch": 2020.0}
    geo = {"version": "2.0.0", "primary_column": "geometry", "columns": {"geometry": column}}
    geometry = "'POINT EMPTY'::GEOMETRY" if plain_copy else "ST_Point(i, i)"
    con = memory_limits.open_bounded_connection(memory_limit="1GiB")
    try:
        for memory_limit in ("517MB", None):
            write_parquet_with_metadata(
                con,
                f"SELECT i AS id, {geometry} AS geometry FROM range(10) t(i)",
                str(tmp_path / "out.parquet"),
                original_metadata={b"geo": json.dumps(geo).encode()} if plain_copy else None,
                geoparquet_version="2.0" if plain_copy else "1.1",
                write_strategy="duckdb-kv" if plain_copy else strategy,
                memory_limit=memory_limit,
            )
            assert limits
            assert {parse_size_string(x) for x in limits} == {
                parse_size_string(memory_limit or "1GiB")
            }
            limits.clear()
    finally:
        con.close()
