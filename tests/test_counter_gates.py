"""Count each matrix command's calls at two input sizes against counter_budget.toml.
Work inside DuckDB or Arrow is not counted; scripts/run_matrix.sh times it.
"""

import os
import sys
import tempfile
import tomllib
from collections import defaultdict
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq
import pytest

from geoparquet_io.core import duckdb_utils, memory_limits
from geoparquet_io.core import inspect as inspect_core
from scripts.profile_command import CallSpies, invoke
from scripts.profile_matrix.matrix import COMMANDS
from scripts.profile_matrix.workloads import generate_workload, serve_workload
from tests.conftest import clear_package_caches

# Each count starts a new database, which is slow on Windows, and no count depends on the OS.
pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the Linux legs run these gates")

BUDGET_FILE = Path(__file__).parent / "counter_budget.toml"
BUDGET = tomllib.loads(BUDGET_FILE.read_text())
COUNTERS = (
    "connections",
    "spatial_loads",
    "execute",
    "sql",
    "footer_reads",
    "parquet_writes",
    "arrow_read_all",
)
# Groups of similar cost, each far below the per-test time limit.
GROUPS = 6


def _split_row_groups(path, groups):
    """gpio writes a prepared input as one row group, which would hide growth per group."""
    import geoarrow.pyarrow  # noqa: F401 - keeps a native geometry column native

    table = pq.read_table(path)
    pq.write_table(table, path, row_group_size=-(-table.num_rows // groups))
    assert pq.read_metadata(path).num_row_groups == groups


def _count(spec, size, directory):
    """Run one matrix command on a fresh database, as a new ``gpio`` process would."""
    source = generate_workload(spec["workload"], directory / "inputs", size)
    output = directory / spec["id"] / size / "output"
    output.mkdir(parents=True)
    prepared = None
    if spec.get("prepare") or spec.get("kind") == "overview":
        prepared = invoke(spec, source, output, None, prepare=True)
        # The admin commands prepare a directory; only some of them rewrite the input in it.
        rewritten = prepared / "input.parquet" if prepared.is_dir() else prepared
        if rewritten.suffix == ".parquet" and rewritten.exists():
            _split_row_groups(rewritten, 1 if size == "small" else 2)
    if spec.get("prepared_input"):
        source = prepared
    clear_package_caches()
    duckdb_utils._reset_shared_database_for_tests()
    load = duckdb_utils._install_and_load_extension
    loads = []

    def counted_load(con, name):
        loads.append(name)
        return load(con, name)

    # AWS_REGION and the like add a statement per connection, and CI sets none of them.
    environment = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    with (
        serve_workload(source) as url,
        patch.dict(os.environ, environment, clear=True),
        # gpio sets a thread cap only on some hosts, so count as a 4-core, 16 GiB runner.
        patch.object(memory_limits, "_cgroup_limit", lambda *_args: None),
        patch.object(memory_limits, "_physical_ram", lambda: 16 * 1024**3),
        patch("os.cpu_count", lambda: 4),
        patch.object(duckdb_utils, "_install_and_load_extension", counted_load),
        CallSpies() as spies,
    ):
        invoke(spec, source, output, url, prepared=prepared)
    spies.counts["spatial_loads"] = loads.count("spatial")
    return {name: spies.counts[name] for name in COUNTERS}


def _measure(commands, directory):
    """The budget entry each command needs now, zeros left out."""
    entries = {}
    for spec in commands:
        small, double = (_count(spec, size, directory) for size in ("small", "double"))
        pairs = {name: (small[name], double[name]) for name in COUNTERS}
        entries[spec["id"]] = {
            name: a if a == b else [a, b] for name, (a, b) in pairs.items() if a or b
        }
    return entries


def _pair(entry, name):
    value = entry.get(name, 0)
    return value if isinstance(value, list) else [value, value]


def _report(measured, budget, exact=True):
    """Group equal changes, so one shared cause reads as one line; then the lines to paste."""
    changes, lines = defaultdict(list), []
    for command, entry in measured.items():
        changed = []
        for name in COUNTERS:
            old, new = _pair(budget.get(command, {}), name), _pair(entry, name)
            delta = tuple(b - a for a, b in zip(old, new, strict=True))
            if max(delta) > 0 or (exact and min(delta) < 0):
                changes[name, delta].append(command)
                changed.append(f"{name} = {entry.get(name, 0)}")
        if changed:
            lines += [f"[{command}]", *changed]
    summary = [
        f"{name} {small:+d} at small input, {double:+d} at double, in {len(commands)} of "
        f"{len(measured)} commands here: {', '.join(commands)}"
        for (name, (small, double)), commands in changes.items()
    ]
    return "\n".join([*summary, "", *lines]) if summary else ""


def _rewritten(text, measured):
    """The budget file with new numbers; comments stay."""
    for command, entry in measured.items():
        header = f"[{command}]\n"
        if header not in text:
            text += f"\n{header}"
        start = text.index(header) + len(header)
        end = text.find("\n[", start) if "\n[" in text[start:] else len(text)
        comments = [line for line in text[start:end].splitlines() if line.startswith("#")]
        values = [f"{name} = {value}" for name, value in entry.items()]
        text = text[:start] + "".join(f"{line}\n" for line in comments + values) + text[end:]
    return text


@pytest.fixture(autouse=True)
def _isolate_package_caches():
    """Replace conftest's fixture, whose snapshot of each new database would be counted."""
    yield
    duckdb_utils._reset_shared_database_for_tests()


@pytest.mark.parametrize("group", range(GROUPS))
def test_command_counts_match_the_budget(group, tmp_path):
    # DuckDB 2.0 needs fewer calls for some commands, so there only more is wrong.
    exact = not duckdb_utils.duckdb_capabilities().is_v2
    report = _report(_measure(COMMANDS[group::GROUPS], tmp_path), BUDGET, exact)
    assert not report, (
        f"{report}\n\nRemove extra work. If the change is meant, give the reason in the PR and run "
        "`uv run python -m tests.test_counter_gates` to write the numbers."
    )


def test_the_gate_reports_injected_work(tmp_path, monkeypatch):
    """An extra connection, and a footer read and statement per row group, are each named."""
    usable_columns = inspect_core.get_usable_columns

    def wasteful(parquet_file, con=None):
        with duckdb_utils.get_duckdb_connection(load_spatial=False) as extra:
            for _ in range(pq.read_metadata(parquet_file).num_row_groups):
                extra.query("SELECT 1").fetchall()
                pq.read_table(parquet_file)
        return usable_columns(parquet_file, con=con)

    monkeypatch.setattr(inspect_core, "get_usable_columns", wasteful)
    measured = _measure([spec for spec in COMMANDS if spec["id"] == "inspect-summary"], tmp_path)
    report = _report(measured, BUDGET, exact=False)
    assert "connections +1 at small input, +1 at double, in 1 of 1 commands" in report
    assert "sql +1 at small input, +2 at double" in report
    assert "footer_reads +2 at small input, +3 at double" in report
    assert "[inspect-summary]\nconnections = 2\n" in report
    assert "spatial_loads" not in report

    # One cause is one line, savings are reported, and an update keeps the comments.
    budget = {"a": {"execute": 5}, "b": {"execute": 9, "sql": 2}}
    measured = {"a": {"execute": 6}, "b": {"execute": 10, "sql": 1}}
    report = _report(measured, budget)
    assert report.startswith(
        "execute +1 at small input, +1 at double, in 2 of 2 commands here: a, b\n"
        "sql -1 at small input, -1 at double, in 1 of 2 commands here: b\n"
    )
    assert "sql" not in _report(measured, budget, exact=False)
    assert _report(budget, budget) == ""
    text = "# top\n\n[a]\n# why\nexecute = 5\n\n[b]\nexecute = 9\nsql = 2\n"
    assert tomllib.loads(_rewritten(text, measured)) == measured
    assert "[a]\n# why\nexecute = 6\n\n[b]" in _rewritten(text, measured)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as scratch:
        entries = _measure(COMMANDS, Path(scratch))
    print(_report(entries, BUDGET) or "No count changed.")
    BUDGET_FILE.write_text(_rewritten(BUDGET_FILE.read_text(), entries))
