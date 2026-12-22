"""
Pytest configuration and shared fixtures for geoparquet-io tests.

DuckDB Thread Limiting for Parallel Test Execution
--------------------------------------------------
Problem: DuckDB uses all CPU cores by default. With pytest-xdist running
multiple workers (e.g., -n 4), each worker creates multiple DuckDB connections,
leading to thread explosion: 4 workers × N connections × 16 threads = CPU saturation.

Solution: Monkeypatch duckdb.connect() BEFORE any modules import duckdb.
conftest.py is loaded before test collection, so we patch immediately at import.
With 4 workers and 2 threads per connection, max threads = 4 × 2 = 8.
"""

# ---------------------------------------------------------------------------
# CRITICAL: Patch duckdb.connect BEFORE any other imports
# This must happen before geoparquet_io modules are imported during collection
# ---------------------------------------------------------------------------
import duckdb

from tests.inplace_probe import fix_probe as fix_probe

_DUCKDB_TEST_THREADS = 2  # Threads per DuckDB connection during tests
_original_duckdb_connect = duckdb.connect


def _thread_limited_connect(*args, **kwargs):
    """Wrapper around duckdb.connect that limits threads for test performance."""
    config = kwargs.pop("config", {}) or {}
    if "threads" not in config:
        config["threads"] = _DUCKDB_TEST_THREADS
    return _original_duckdb_connect(*args, config=config, **kwargs)


# Apply the monkeypatch globally at import time - BEFORE other imports
duckdb.connect = _thread_limited_connect

# ---------------------------------------------------------------------------
# Now import everything else (they'll get the patched duckdb.connect)
# noqa: E402 - Intentionally importing after duckdb patch
# ---------------------------------------------------------------------------
import functools  # noqa: E402
import json  # noqa: E402
import logging  # noqa: E402
import os  # noqa: E402
import re  # noqa: E402
import shutil  # noqa: E402
import tempfile  # noqa: E402
import time  # noqa: E402
from contextlib import contextmanager  # noqa: E402
from pathlib import Path  # noqa: E402

import click  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pytest  # noqa: E402

# ---------------------------------------------------------------------------
# Click "no default declared" sentinel
# ---------------------------------------------------------------------------
# Click 8.2 added ``click.core.UNSET`` to distinguish "no default was declared"
# from an explicitly declared ``None``. On click 8.1 the two are
# indistinguishable and ``param.default`` is plain ``None``. Tests that
# introspect Click defaults share this shim instead of each carrying a copy.
try:
    from click.core import UNSET  # noqa: E402

    CLICK_HAS_UNSET = True
except ImportError:  # pragma: no cover - click < 8.2
    UNSET = object()
    CLICK_HAS_UNSET = False


# ---------------------------------------------------------------------------
# The package logger is process-global; a test must start from a known state
# ---------------------------------------------------------------------------
# ``--verbose`` raises the ``geoparquet_io`` logger to DEBUG as the flag is
# parsed (``cli.decorators.enable_verbose_logging``, #995), and
# ``core.logging_config.configure_verbose`` is deliberately one-way -- nothing
# lowers the level again. That is correct for a CLI, which runs one command per
# process, and it is why the fix for this belongs here rather than in the CLI.
#
# Under pytest one process runs hundreds of tests, so the first ``--verbose``
# invocation (or the first core call made with ``verbose=True``) turns DEBUG on
# for every later test on that xdist worker. Any test that asserts on the
# *absence* of debug output then fails depending on the schedule -- which is how
# ``test_cli_error_boundary.py`` started failing, with a traceback that
# ``ErrorBoundaryGroup.invoke`` logs at DEBUG with ``exc_info``. Windows was
# never special; ``-n auto`` just drew the losing order there first.
#
# Restoring a *snapshot* is not enough, and was itself a bug (#1016): a
# function-scoped fixture is set up only after every higher-scoped one, so a
# module-scoped fixture that runs ``--verbose`` -- ``test_add.py``'s
# ``bbox_optioned_run`` and ``_h3_optioned_invocation`` both do -- has already
# raised the level by the time the snapshot is taken. Restoring that snapshot
# then re-applies the poison after every later test, turning an intermittent
# leak into a permanent one for the rest of the worker.
#
# So this sets a *known* state instead of putting back whatever it found:
# every ``geoparquet_io`` logger goes back to what a freshly imported process
# has -- level ``NOTSET``, no handlers, ``propagate`` True -- before the test
# body runs and again after it. Nothing that happened earlier in the process
# can survive that, whether it came from a previous test, a higher-scoped
# fixture, or import time.
#
# The pieces are read off ``core/logging_config.py``: ``setup_cli_logging``
# assigns the level, clears ``handlers`` in place and installs its own, and sets
# ``propagate``; ``configure_verbose`` raises the level and may add a handler
# through ``_bootstrap_default_handler``. There is no module-level verbosity
# flag -- the logger's level *is* the state -- and every handler those install
# is created fresh, so dropping them cannot lose configuration that belongs to
# somebody else.
#
# ``NOTSET`` (rather than a fixed level) is what a fresh process has, and 13
# tests use a bare ``caplog.at_level(...)`` that sets the *root* level and
# relies on the package logger inheriting from it. That inheritance is also the
# one way a poisoned root could still enable DEBUG here, so the root level is
# clamped out of DEBUG too -- unless the run explicitly asked for a log level,
# which is a developer debugging and must be honoured.

PACKAGE_LOGGER_NAME = "geoparquet_io"


def _reset_package_loggers() -> None:
    """Return every ``geoparquet_io`` logger to its freshly-imported state."""
    prefix = PACKAGE_LOGGER_NAME + "."
    names = [
        name
        for name in list(logging.Logger.manager.loggerDict)
        if name == PACKAGE_LOGGER_NAME or name.startswith(prefix)
    ]
    # `geoparquet_io` itself may not be in loggerDict yet; getLogger creates it.
    for name in [PACKAGE_LOGGER_NAME, *names]:
        child = logging.getLogger(name)
        child.setLevel(logging.NOTSET)
        child.handlers[:] = []
        child.propagate = True


@contextmanager
def pristine_package_logging(*, guard_root: bool = True):
    """Run the body with gpio's loggers in a known-clean state, and leave it so.

    ``guard_root`` clamps the root logger out of DEBUG for the duration, so the
    package loggers -- which sit at ``NOTSET`` and inherit -- cannot be switched
    on by a root level somebody else left behind. The root's own level is put
    back afterwards; it belongs to pytest, not to us.
    """
    root = logging.getLogger()
    root_level = root.level
    _reset_package_loggers()
    if guard_root and root.getEffectiveLevel() < logging.WARNING:
        root.setLevel(logging.WARNING)
    try:
        yield
    finally:
        _reset_package_loggers()
        root.setLevel(root_level)


def _has_explicit_log_level(config) -> bool:
    """True when the run asked for a log level (``--log-level``/``log_cli_level``)."""
    for name in ("log_level", "log_cli_level"):
        try:
            if config.getoption(name, None) or config.getini(name):
                return True
        except (ValueError, KeyError):  # pragma: no cover - plugin not registered
            continue
    return False


@pytest.fixture(autouse=True)
def _isolate_package_logging(pytestconfig):
    """Give every test in the suite a known-clean ``geoparquet_io`` logger."""
    with pristine_package_logging(guard_root=not _has_explicit_log_level(pytestconfig)):
        yield


# ---------------------------------------------------------------------------
# The package's caches are process-global too, and three of them decide
# whether a warning exists
# ---------------------------------------------------------------------------
# The logger guard above is one half of #1016's test-order leakage. This is the
# other half. Three caches exist solely to make a warning fire once per process
# (``_emit_malformed_geo_warning``, ``_emit_null_crs_warning``,
# ``_emit_crs_disagreement_warning``); they are keyed on the file, so two tests
# that hand the same fixture to the same code path share an entry and whichever
# runs second sees no warning at all. The other three are performance caches
# keyed on a path or an enum; a test that writes a *different* file to a path an
# earlier test used would read the earlier answer back. Every one recomputes
# from its arguments, so clearing is free.
#
# The list is explicit. ``tests/test_cache_state_isolation.py`` walks the
# package and fails when it finds a ``cache_clear`` this tuple does not name, so
# a new cache is noticed the day it lands, and adding it here is the fix.
#
# Four more pieces of module-level state have a reset of their own but no
# ``cache_clear``, so the walk cannot see them; ``_reset_module_state`` names
# them.
#
# Scope: autouse fixtures in this file apply to ``tests/`` only. The
# ``docs/guide`` example lane runs each fenced example in a subprocess, so an
# in-process cache cannot leak between examples.
#
# Clearing happens on entry only. A warm cache cannot affect a test that already
# started cold, so entry is where the whole invariant lives.

from geoparquet_io.core import (  # noqa: E402
    convert,
    crs_utils,
    duckdb_utils,
    file_type,
    geo_metadata,
    http_retry,
    overture,
    wfs,
)
from geoparquet_io.core.write_strategies import WriteStrategyFactory  # noqa: E402

PACKAGE_CACHES = (
    crs_utils._canonical_projjson,
    crs_utils._emit_crs_disagreement_warning,
    crs_utils._emit_ignored_crs_id_warning,
    crs_utils._emit_empty_crs_warning,
    crs_utils._emit_null_crs_warning,
    crs_utils._emit_srid0_crs_warning,
    crs_utils._free_form_source,
    crs_utils._load_crs_cached,
    crs_utils._projjson_from_authority,
    duckdb_utils.duckdb_capabilities,
    file_type.detect_geoparquet_file_type,
    geo_metadata._emit_malformed_geo_warning,
    geo_metadata._note_undeclarable_bbox_column,
    WriteStrategyFactory.get_strategy,
    wfs._bbox_axes,
)


def _reset_module_state() -> None:
    """The process-global state with a reset but no ``cache_clear``."""
    http_retry.reset_http_client()
    convert.set_csv_max_line_size(None)
    duckdb_utils._clear_s3_cache()
    overture._cached_release = None


def clear_package_caches() -> None:
    """Cold-start the package: every cache in :data:`PACKAGE_CACHES`, then the rest."""
    for cache in PACKAGE_CACHES:
        cache.cache_clear()
    _reset_module_state()


def _shared_database_snapshot(root):
    """Capture test-owned catalog objects and the shared database settings."""
    catalog = set(
        root.execute("""
        SELECT 'TABLE', database_name, schema_name, table_name
          FROM duckdb_tables() WHERE NOT internal AND NOT temporary
        UNION ALL
        SELECT 'VIEW', database_name, schema_name, view_name
          FROM duckdb_views() WHERE NOT internal AND NOT temporary
        UNION ALL
        SELECT 'SEQUENCE', database_name, schema_name, sequence_name
          FROM duckdb_sequences() WHERE NOT temporary
        UNION ALL
        SELECT 'SCHEMA', database_name, schema_name, schema_name
          FROM duckdb_schemas() WHERE NOT internal AND database_name != 'temp'
    """).fetchall()
    )
    values = root.execute("""
        SELECT current_setting('memory_limit'), current_setting('threads'),
               current_setting('preserve_insertion_order')
    """).fetchall()[0]
    return catalog, dict(
        zip(("memory_limit", "threads", "preserve_insertion_order"), values, strict=True)
    )


#: The settings httpfs copies from the AWS_* variables when it loads. A test's keys must not
#: outlive it: a cursor of the shared database would sign a later test's anonymous read with them.
_HTTPFS_AWS_SETTINGS = ("s3_access_key_id", "s3_secret_access_key", "s3_session_token", "s3_region")


def _forget_aws_environment(root) -> None:
    """Reset the AWS settings httpfs copied into ``root``. Without httpfs there is nothing to reset."""
    # A RESET of an s3_* setting autoloads httpfs, and duckdb_extensions() reads the extension
    # folder that another worker can be installing into. So autoload is off, and an unknown setting
    # means httpfs is not loaded.
    autoload = root.execute("SELECT current_setting('autoload_known_extensions')").fetchall()[0][0]
    root.execute("SET GLOBAL autoload_known_extensions = false")
    try:
        for name in _HTTPFS_AWS_SETTINGS:
            root.execute(f"RESET GLOBAL {name}")
    except duckdb.CatalogException:
        pass
    finally:
        root.execute(f"SET GLOBAL autoload_known_extensions = {str(autoload).lower()}")


@contextmanager
def _isolate_shared_database():
    """Keep the root (and loaded spatial extension), but undo test-owned state."""
    from unittest.mock import patch

    root = duckdb_utils._shared_state().root
    catalog, settings = _shared_database_snapshot(root) if root is not None else (set(), {})
    created = {}
    open_database = duckdb_utils._open_isolated_database

    def remember_defaults(*args, **kwargs):
        con = open_database(*args, **kwargs)
        # Capture creation-time defaults before the caller can change settings.
        if duckdb_utils._shared_state().root is None:
            created[con] = _shared_database_snapshot(con)[1]
        return con

    with patch.object(duckdb_utils, "_open_isolated_database", remember_defaults):
        try:
            yield
        finally:
            current = duckdb_utils._shared_state().root
            if current is not None:
                before = catalog if current is root else set()
                after, current_settings = _shared_database_snapshot(current)
                order = {"VIEW": 0, "TABLE": 1, "SEQUENCE": 2, "SCHEMA": 3}
                for kind, database, schema, name in sorted(
                    after - before, key=lambda row: order[row[0]]
                ):
                    parts = (database, schema) if kind == "SCHEMA" else (database, schema, name)
                    identifier = ".".join(duckdb_utils.quote_identifier(part) for part in parts)
                    current.execute(f"DROP {kind} IF EXISTS {identifier} CASCADE")
                saved = settings if current is root else created[current]
                changed = {
                    key: value for key, value in saved.items() if current_settings[key] != value
                }
                if changed:
                    duckdb_utils.restore_duckdb_settings(current, changed)
                _forget_aws_environment(current)


@pytest.fixture(autouse=True)
def _isolate_package_caches(request, monkeypatch):
    """Give each test cold package caches; honor explicit database isolation."""
    clear_package_caches()
    if request.node.get_closest_marker("fresh_duckdb") is not None:
        factory = duckdb_utils.get_duckdb_connection
        monkeypatch.setattr(factory, "__kwdefaults__", {**factory.__kwdefaults__, "isolated": True})
    with _isolate_shared_database():
        yield


def walk_cli_commands(cmd, path: tuple[str, ...] = ()):
    """Yield ``(path, command)`` for every leaf command in a Click tree.

    Shared by the two CLI/API parity modules
    (``test_cli_api_default_parity.py`` and
    ``test_cli_api_call_parity_scaffold.py``), which both derive their coverage
    from the live command tree rather than a hand-maintained list of names.
    """
    if isinstance(cmd, click.Group):
        for sub_name, sub in cmd.commands.items():
            yield from walk_cli_commands(sub, (*path, sub_name))
    else:
        yield path, cmd


# Test data directory
TEST_DATA_DIR = Path(__file__).parent / "data"
PLACES_TEST_FILE = TEST_DATA_DIR / "places_test.parquet"
BUILDINGS_TEST_FILE = TEST_DATA_DIR / "buildings_test.parquet"
CANONICAL_PLACES_FILE = TEST_DATA_DIR / "canonical" / "places.parquet"
COUNTRY_PARTITION_DIR = TEST_DATA_DIR / "country_partition"


#: A pid no real process holds in the tests below. Windows pids are multiples
#: of 4 and Linux caps them at 2**22, so this odd value above both is never live.
DEAD_SPILL_PID = 999_999_999


@pytest.fixture
def dead_pid(monkeypatch):
    """A pid whose spill directories the sweep must treat as orphaned.

    Spawning a child and keeping its pid after it exits is not enough on
    Windows: the OS hands freed pids out again almost at once, and with xdist
    workers spawning processes the "dead" pid can belong to a new process by
    the time the sweep runs. The sweep then reads it as alive, which is the
    conservative answer the production code wants, and the test flakes.

    So the owner check is pinned for this one fake pid only. Every other pid,
    ``os.getpid()`` included, still goes through the real psutil check.
    """
    from geoparquet_io.core import duckdb_utils, file_utils

    real_check = file_utils._process_is_alive

    def process_is_alive(pid: int) -> bool:
        return pid != DEAD_SPILL_PID and real_check(pid)

    monkeypatch.setattr(duckdb_utils, "_process_is_alive", process_is_alive)
    monkeypatch.setattr(file_utils, "_process_is_alive", process_is_alive)
    return DEAD_SPILL_PID


@pytest.fixture
def test_data_dir():
    """Return the path to the test data directory."""
    return TEST_DATA_DIR


@pytest.fixture
def places_test_file():
    """Return the path to the places test parquet file."""
    return str(PLACES_TEST_FILE)


@pytest.fixture
def places_with_covering_file():
    """A places file that already has a bbox column *and* covering metadata.

    The counterpart to ``places_v11_file``: this one is "optimal" for
    ``check_bbox_structure``, so it exercises the branch where nothing at all
    needs recomputing. ``places_test.parquet`` declares 1.0.0 and carries no
    covering key, which is the "suboptimal" branch instead.
    """
    return str(CANONICAL_PLACES_FILE)


@pytest.fixture
def places_v11_file(tmp_path):
    """A real GeoParquet 1.1 copy of the places file: bbox column, no covering key.

    ``places_test.parquet`` declares 1.0.0, which cannot carry the 1.1-only
    ``covering`` key (gpio #686). Tests that exercise *adding* a covering need a
    1.1 input.

    Written through DuckDB's KV_METADATA rather than pyarrow: ``write_table``
    with ``store_schema=False`` drops the whole schema-metadata block (geo key
    included, leaving plain Parquet that silently exercises the synthetic-metadata
    fallback), while the default ``store_schema=True`` adds an ``ARROW:schema``
    key that ``add bbox-metadata``'s unquoted KV_METADATA clause cannot survive.
    The connection deliberately does not load the spatial extension, so the WKB
    geometry column is copied as BLOB instead of being auto-converted to a native
    GEOMETRY type.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection
    from geoparquet_io.core.geo_metadata import read_raw_geo

    path = tmp_path / "places_v11.parquet"

    source_meta = pq.read_metadata(str(PLACES_TEST_FILE)).metadata
    geo = json.loads(source_meta[b"geo"].decode("utf-8"))
    geo["version"] = "1.1.0"
    geo["columns"][geo["primary_column"]].pop("covering", None)
    geo_json = json.dumps(geo).replace("'", "''")

    con = get_duckdb_connection(load_spatial=False)
    con.execute(f"""
        COPY (SELECT * FROM '{PLACES_TEST_FILE.as_posix()}')
        TO '{path.as_posix()}'
        (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE', KV_METADATA {{geo: '{geo_json}'}})
    """)
    con.close()

    # Non-vacuity: this must be a real 1.1 GeoParquet file with a bbox column and
    # no covering, not plain Parquet that quietly takes a fallback path.
    written = pq.read_metadata(str(path)).metadata
    written_geo = read_raw_geo(written).value
    assert written_geo, "places_v11_file lost its geo metadata"
    assert written_geo["version"].startswith("1.1"), written_geo["version"]
    primary = written_geo["primary_column"]
    assert "covering" not in written_geo["columns"][primary]
    assert "bbox" in pq.ParquetFile(str(path)).schema_arrow.names
    return str(path)


@pytest.fixture
def buildings_test_file():
    """Return the path to the buildings test parquet file."""
    return str(BUILDINGS_TEST_FILE)


@pytest.fixture
def temp_output_dir():
    """Create a temporary directory for test outputs."""
    temp_dir = tempfile.mkdtemp()
    yield temp_dir
    # Cleanup after test
    shutil.rmtree(temp_dir, ignore_errors=True)


@pytest.fixture
def temp_output_file(temp_output_dir):
    """Create a temporary output file path."""
    return os.path.join(temp_output_dir, "output.parquet")


def _write_with_crs_state(source_file, dest_file, crs_state):
    """Write a copy of source_file with the geometry column's crs key adjusted.

    crs_state: "null" sets crs to None (explicit unknown CRS); "absent" removes
    the crs key entirely (defaults to OGC:CRS84 per the GeoParquet spec);
    "default" writes an explicit EPSG:4326, the redundant spelling of that same
    default that gpio normalizes away on write.
    """
    table = pq.read_table(source_file)
    metadata = dict(table.schema.metadata or {})
    geo = json.loads(metadata[b"geo"].decode("utf-8"))
    primary = geo.get("primary_column", "geometry")
    col_meta = geo["columns"][primary]
    if crs_state == "null":
        col_meta["crs"] = None
    elif crs_state == "absent":
        col_meta.pop("crs", None)
    elif crs_state == "default":
        col_meta["crs"] = {"id": {"authority": "EPSG", "code": 4326}}
    metadata[b"geo"] = json.dumps(geo).encode("utf-8")
    table = table.replace_schema_metadata(metadata)
    pq.write_table(table, dest_file)
    return dest_file


@pytest.fixture
def null_crs_parquet(tmp_path):
    """A GeoParquet file with an explicit ``"crs": null`` (unknown CRS)."""
    return _write_with_crs_state(
        str(BUILDINGS_TEST_FILE), str(tmp_path / "null_crs.parquet"), "null"
    )


@pytest.fixture
def absent_crs_parquet(tmp_path):
    """A GeoParquet file with the crs key omitted (defaults to OGC:CRS84)."""
    return _write_with_crs_state(
        str(BUILDINGS_TEST_FILE), str(tmp_path / "absent_crs.parquet"), "absent"
    )


@pytest.fixture
def default_crs_parquet(tmp_path):
    """A GeoParquet file declaring an explicit EPSG:4326 (the default, spelled out)."""
    return _write_with_crs_state(
        str(BUILDINGS_TEST_FILE), str(tmp_path / "default_crs.parquet"), "default"
    )


@contextmanager
def duckdb_connection():
    """
    Context manager for DuckDB connections that ensures proper cleanup.

    Useful for tests to avoid Windows file locking issues.
    """
    con = duckdb.connect()
    try:
        con.execute("INSTALL spatial;")
        con.execute("LOAD spatial;")
        yield con
    finally:
        con.close()


# Windows-safe cleanup helpers


def safe_unlink(file_path, retries=5, delay=0.1):
    """
    Safely unlink a file with retries for Windows compatibility.

    On Windows, file handles may not be released immediately, causing
    PermissionError. This function retries the unlink operation.

    Args:
        file_path: Path to the file (str or Path)
        retries: Number of retry attempts
        delay: Delay between retries in seconds
    """
    path = Path(file_path) if not isinstance(file_path, Path) else file_path
    if not path.exists():
        return

    for attempt in range(retries):
        try:
            path.unlink()
            return
        except (PermissionError, FileNotFoundError):
            if attempt < retries - 1:
                time.sleep(delay)
            # Ignore final failure - cleanup is best effort


def safe_rmtree(dir_path, retries=5, delay=0.1):
    """
    Safely remove a directory tree with retries for Windows compatibility.

    On Windows, file handles may not be released immediately, causing
    PermissionError or OSError. This function retries the rmtree operation.

    Args:
        dir_path: Path to the directory (str or Path)
        retries: Number of retry attempts
        delay: Delay between retries in seconds
    """
    path = Path(dir_path) if not isinstance(dir_path, Path) else dir_path
    if not path.exists():
        return

    for attempt in range(retries):
        try:
            shutil.rmtree(path)
            return
        except (PermissionError, OSError):
            if attempt < retries - 1:
                time.sleep(delay)
            # Ignore final failure - cleanup is best effort


# Helper functions for GeoParquet version testing


def get_geoparquet_version(parquet_file):
    """
    Extract GeoParquet version from file metadata.

    Args:
        parquet_file: Path to the parquet file

    Returns:
        str: GeoParquet version string (e.g., "1.0.0", "1.1.0", "2.0.0") or None
    """
    pf = pq.ParquetFile(parquet_file)
    metadata = pf.schema_arrow.metadata
    if metadata and b"geo" in metadata:
        geo_meta = json.loads(metadata[b"geo"].decode("utf-8"))
        return geo_meta.get("version")
    return None


def has_native_geo_types(parquet_file):
    """
    Check if file uses Parquet GEOMETRY/GEOGRAPHY logical types.

    Args:
        parquet_file: Path to the parquet file

    Returns:
        bool: True if file has native Parquet geo types
    """
    pf = pq.ParquetFile(parquet_file)
    schema_str = str(pf.metadata.schema)
    return "Geometry" in schema_str or "Geography" in schema_str


def has_geoparquet_metadata(parquet_file):
    """
    Check if file has 'geo' metadata key (GeoParquet metadata).

    Args:
        parquet_file: Path to the parquet file

    Returns:
        bool: True if file has GeoParquet metadata
    """
    pf = pq.ParquetFile(parquet_file)
    metadata = pf.schema_arrow.metadata
    return metadata is not None and b"geo" in metadata


def fast_path_query(*columns: str) -> dict:
    """``con=``/``query=`` for the 2.0 fast-path decision over an output of ``columns``.

    The decision composes the carried block against the output's schema (the
    covering gates ask it which columns exist), so a unit test of the decision
    names the output it describes: ``geometry`` plus each of ``columns`` --
    ``bbox`` as a spec-order bbox struct, anything else as a string.
    """
    con = duckdb.connect()
    select = ["NULL::BLOB AS geometry"]
    for name in columns:
        if name == "bbox":
            select.append(
                "{'xmin': 0.0, 'ymin': 0.0, 'xmax': 1.0, 'ymax': 1.0}::STRUCT(xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, ymax DOUBLE) AS bbox"
            )
        else:
            select.append(f'NULL::VARCHAR AS "{name}"')
    return {"con": con, "query": "SELECT " + ", ".join(select)}


def get_geo_metadata(parquet_file):
    """
    Get the full GeoParquet metadata from a file.

    Args:
        parquet_file: Path to the parquet file

    Returns:
        dict: GeoParquet metadata or None
    """
    pf = pq.ParquetFile(parquet_file)
    metadata = pf.schema_arrow.metadata
    if metadata and b"geo" in metadata:
        return json.loads(metadata[b"geo"].decode("utf-8"))
    return None


# Test data file fixtures
@pytest.fixture
def fields_v2_file(test_data_dir):
    """Return path to the GeoParquet 2.0 test file (CRS84, ZSTD)."""
    return str(test_data_dir / "fields_gpq2_crs84_zstd.parquet")


@pytest.fixture
def fields_geom_type_only_file(test_data_dir):
    """Return path to the Parquet Geo Only test file (CRS84, with bbox, SNAPPY)."""
    return str(test_data_dir / "fields_pgo_crs84_bbox_snappy.parquet")


@pytest.fixture
def fields_geom_type_only_5070_file(test_data_dir):
    """Return path to the Parquet Geo Only test file (EPSG:5070, SNAPPY)."""
    return str(test_data_dir / "fields_pgo_5070_snappy.parquet")


@pytest.fixture(scope="session")
def projected_conus(tmp_path_factory):
    """A clean native-geo-only EPSG:5070 file: 200 polygons spread over CONUS.

    Three things at once, which no committed fixture is:

    * **Native geo with no ``geo`` key**, the input class the write facade has to
      answer the version *and* the CRS question about from the schema alone.
    * **Not CRS84.** A file in the default CRS cannot tell a path that keeps the
      CRS from one that loses it, because an absent ``crs`` already means CRS84.
    * **Really inside EPSG:5070's area of use.** ``fields_pgo_5070_snappy.parquet``
      is labelled 5070 but its coordinates are over Europe, so ``check spec``
      scores it ``✗ coordinates outside valid range for CRS`` whatever the
      command under test did -- and "clean" has to mean *zero* failures, or the
      assertion stops being able to see a new failure appear (#993).
    """
    import geoarrow.pyarrow as ga

    from tests.native_geo_probes import conus_wkb, projjson, write_native_geo_only

    rows = conus_wkb("ST_Transform(cell, 'EPSG:4326', 'EPSG:5070', always_xy := true)")
    return write_native_geo_only(
        tmp_path_factory.mktemp("projected_conus") / "pgo.parquet",
        rows,
        {"geometry": (2, ga.wkb().with_crs(projjson(5070)))},
    )


@pytest.fixture
def austria_bbox_covering_file(test_data_dir):
    """Return path to the austria_bbox_covering.parquet test file.

    This file has a non-standard bbox column name ('geometry_bbox')
    that is properly registered in the GeoParquet covering metadata.
    """
    return str(test_data_dir / "austria_bbox_covering.parquet")


@pytest.fixture
def geojson_input(test_data_dir):
    """Return path to the buildings_test.geojson test file."""
    return str(test_data_dir / "buildings_test.geojson")


@pytest.fixture
def gpkg_buildings(test_data_dir):
    """Return path to the buildings_test.gpkg test file."""
    return str(test_data_dir / "buildings_test.gpkg")


@pytest.fixture
def buildings_gpkg_6933(test_data_dir):
    """Return path to the buildings_test_6933.gpkg test file (EPSG:6933)."""
    return str(test_data_dir / "buildings_test_6933.gpkg")


@pytest.fixture
def shapefile_buildings(test_data_dir):
    """Return path to the buildings_test.shp test file."""
    return str(test_data_dir / "buildings_test.shp")


@pytest.fixture
def csv_points_wkt(test_data_dir):
    """Return path to the points_wkt.csv test file."""
    return str(test_data_dir / "points_wkt.csv")


@pytest.fixture
def fields_5070_file(test_data_dir):
    """Return path to the Parquet Geo Only test file (EPSG:5070, SNAPPY)."""
    return str(test_data_dir / "fields_pgo_5070_snappy.parquet")


@pytest.fixture
def unsorted_test_file(test_data_dir):
    """Return path to unsorted.parquet: 1,445 points in id order, 15 row groups.

    Genuinely unsorted -- ``check spatial`` reports ratio 1.0 on it. The row
    groups are what make that visible: a single-row-group file has no pairs to
    compare, so the check calls it well ordered whatever the rows contain
    (#940). Regenerate with tests/data/generate_test_fixtures.py.

    Not a general-purpose "one bad property" fixture: 15 groups of ~96 rows is
    far below the row-count band, so this file now also reads ``poor`` from
    ``check row-group`` and scores 0/5 from ``check optimization`` (it was
    ``optimal`` and 2/5 as a single group). Reach for it when you want bad
    spatial order; reach for something else when you want a file that is
    otherwise healthy.
    """
    return str(test_data_dir / "unsorted.parquet")


@pytest.fixture
def country_partition_dir():
    """Return path to the country partition test directory.

    This directory contains 4 parquet files representing a flat partition:
    - El_Salvador.parquet
    - Guatemala.parquet
    - Honduras.parquet
    - Nicaragua.parquet

    All files have the same schema and GeoParquet 1.1.0 metadata.
    Total: ~5000 rows across 4 files.
    """
    return str(COUNTRY_PARTITION_DIR)


# Helper functions for CLI output parsing


# CRS reference format test files
@pytest.fixture
def crs_projjson_file(test_data_dir):
    """Return path to parquet file with projjson: CRS reference format.

    This file has a GEOMETRY column with CRS specified as 'projjson:projjson_epsg_5070',
    referencing a PROJJSON stored in file-level metadata.
    """
    return str(test_data_dir / "crs-projjson.parquet")


@pytest.fixture
def crs_srid_file(test_data_dir):
    """Return path to parquet file with srid: CRS format.

    This file has a GEOMETRY column with CRS specified as 'srid:5070',
    indicating EPSG:5070.
    """
    return str(test_data_dir / "crs-srid.parquet")


# ---------------------------------------------------------------------------
# Graceful skip when an optional DuckDB community extension is unavailable
# ---------------------------------------------------------------------------
# Community extensions (e.g. 'geography' for S2 support) are built per DuckDB
# release. When a DuckDB version ships before an extension has been rebuilt for
# it, `INSTALL ... FROM community` returns HTTP 404 and gpio raises
# ExtensionUnavailableError -- the correct production behaviour, which we keep.
#
# We pin DuckDB (pyproject) to a version that publishes 'geography', so in CI
# the S2 tests run for real. This hook is a defensive safety net: if a test
# environment ever ends up on a DuckDB whose optional extension is genuinely
# unpublished, the affected tests SKIP instead of hard-failing and reddening
# the whole matrix.
#
# Tests that deliberately assert ExtensionUnavailableError catch it themselves
# (via pytest.raises), so the exception never escapes to this hook -- only
# feature tests that hit an unavailable extension are converted to skips.
#
# IMPORTANT: only the *unpublished / 404* case is skip-worthy. gpio raises
# ExtensionUnavailableError for ANY INSTALL/LOAD failure (it always says the
# extension "may not be published"), so the type alone is not the signal -- a
# genuine LOAD failure, a corrupt extension, or a permission/IO error must
# still FAIL the test. We narrow on the underlying DuckDB download-failure
# signature, which the unpublished case carries as a chained HTTP 404
# ("Failed to download extension ... (HTTP 404)"). gpio wraps the original
# error via `raise ... from e` and also folds its text into the message, so we
# scan both the message and the __cause__/__context__ chain for that signature.


def _is_unpublished_extension_error(exc) -> bool:
    """True only if `exc` is an ExtensionUnavailableError caused by a 404/download.

    The signature match itself lives in core (`is_unpublished_extension_error`),
    so the test hook and the user-facing error message cannot drift apart.
    """
    from geoparquet_io.core.exceptions import (
        ExtensionUnavailableError,
        is_unpublished_extension_error,
    )

    return isinstance(exc, ExtensionUnavailableError) and is_unpublished_extension_error(exc)


#: What ExtensionUnavailableError says only once it has classified the failure
#: as unpublished, and the extension it names. A test that drives a command
#: through Click, or through a wrapper such as PartitionError, sees this text
#: in its assertion message or a wrapping exception, not the exception itself.
_UNPUBLISHED_TEXT = re.compile(
    r"community extension '([^']+)'.*?is not published for this one", re.DOTALL
)


def _unavailable_extension_named_in(exc) -> str | None:
    """The extension an unpublished failure anywhere in ``exc``'s chain names.

    Text alone is not trusted: the name is returned only when the session
    probe confirms the extension really is unavailable here, so a test that
    builds the message on purpose still fails on its own merits.
    """
    seen: set[int] = set()
    cur = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if _is_unpublished_extension_error(cur):
            return cur.name
        match = _UNPUBLISHED_TEXT.search(str(cur))
        if match and not _community_extension_available(match.group(1)):
            return match.group(1)
        cur = cur.__cause__ or cur.__context__
    return None


def _skip_unpublished_extension_failure(outcome) -> None:
    excinfo = outcome.excinfo
    if excinfo is None:
        return
    name = _unavailable_extension_named_in(excinfo[1])
    if name is not None:
        outcome.force_exception(
            pytest.skip.Exception(
                f"Optional DuckDB community extension '{name}' is not available for "
                f"DuckDB {duckdb.__version__} in this environment (community "
                f"extensions are built per DuckDB release)."
            )
        )


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item):
    """Convert an unpublished-extension failure into a clean skip.

    Any other DuckDB error in the extension-loading path propagates unchanged
    and fails the test.
    """
    outcome = yield
    _skip_unpublished_extension_failure(outcome)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_setup(item):
    """The same, for a fixture that builds its input with an unpublished extension."""
    outcome = yield
    _skip_unpublished_extension_failure(outcome)


# ---------------------------------------------------------------------------
# Explicit skip for tests that drive an optional extension through the CLI
# ---------------------------------------------------------------------------
# The hook above only sees exceptions that propagate out of the test. Tests that
# invoke `gpio add s2` / `gpio partition s2` through Click get a non-zero exit
# code instead -- Click has already turned the ExtensionUnavailableError into
# output -- so they must ask before asserting success (#737).


#: DuckDB's texts when an extension could not be *downloaded* at all (offline,
#: proxy): the registry never answered, so whether the extension is published
#: is unknown here. For the availability probe that is still "this environment
#: cannot run the extension", so the honest outcome is a skip -- unlike the
#: user-facing classification, which must NOT call an offline error
#: "unpublished" (#778). The unpublished 404 carries the first phrase too, but
#: is classified first by `is_unpublished_extension_error`. a5 on DuckDB 2.0
#: downloads from the Query.Farm repository (#1347), the others from the
#: community registry; a failed download reads "Failed to download extension"
#: either way. A *cold* offline start on 2.0 fails earlier: with no persisted
#: query_farm registration, CREATE EXTENSION REPOSITORY cannot fetch the
#: repository's metadata file, and that error ("Failed to read the metadata
#: file of the extension repository ... Could not resolve hostname") never
#: mentions a download.
_DOWNLOAD_FAILURE_SIGNATURES = (
    "failed to download extension",
    "failed to read the metadata file of the extension repository",
)


def _extension_download_failed(exc) -> bool:
    """True when ``exc``'s chain carries DuckDB's extension-download failure."""
    seen: set[int] = set()
    cur = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        blob = str(cur).lower()
        if any(signature in blob for signature in _DOWNLOAD_FAILURE_SIGNATURES):
            return True
        cur = cur.__cause__ or cur.__context__
    return False


@functools.cache
def _community_extension_available(name: str) -> bool:
    """Probe once per session whether `name` can be installed and loaded.

    Unavailable means the registry answered 404 (unpublished for this DuckDB)
    or the download never completed (offline); either way the extension cannot
    run here and its tests skip. Any other failure -- a corrupt extension, a
    permission error -- is re-raised so a genuinely broken environment still
    fails loudly.
    """
    from geoparquet_io.core.duckdb_utils import require_community_extension
    from geoparquet_io.core.exceptions import ExtensionUnavailableError

    try:
        require_community_extension(name)
    except ExtensionUnavailableError as exc:
        if _is_unpublished_extension_error(exc) or _extension_download_failed(exc):
            return False
        raise
    return True


def skip_if_geography_unavailable() -> None:
    """Skip an S2 test when 'geography' is not published for the running DuckDB."""
    if not _community_extension_available("geography"):
        pytest.skip(
            f"DuckDB community extension 'geography' (S2) is not available for "
            f"DuckDB {duckdb.__version__} (not published for it, or not "
            f"downloadable from here)"
        )


#: The DuckDB community extension each grid command loads.
_GRID_EXTENSIONS = {"a5": "a5", "h3": "h3", "s2": "geography"}


def skip_if_grid_unavailable(grid: str) -> None:
    """Skip a CLI test of grid command ``grid`` when its extension is unavailable.

    A no-op for grids that need no community extension (quadkey, kdtree). On
    DuckDB 2.0, for example, 'geography' is not yet built, while h3 is
    published for both and a5 auto-installs from the Query.Farm repository
    (#1347) whenever that registry is reachable.
    """
    extension = _GRID_EXTENSIONS.get(grid)
    if extension is not None and not _community_extension_available(extension):
        pytest.skip(
            f"DuckDB extension '{extension}' ({grid}) is not available for "
            f"DuckDB {duckdb.__version__} (not published for it, or not "
            f"downloadable from here)"
        )


def skip_if_geography_available() -> None:
    """Skip a test that pins S2's *unavailability* once 'geography' is published.

    The mirror of `skip_if_geography_unavailable`. A test asserting that S2
    raises `ExtensionUnavailableError` (#737) is pinning a temporary state: the
    day the extension is republished for gpio's DuckDB floor, the call starts
    succeeding and the assertion becomes wrong rather than broken. Skipping is
    the honest outcome -- the feature tests take over from there.
    """
    if _community_extension_available("geography"):
        pytest.skip(
            f"DuckDB community extension 'geography' (S2) is published for "
            f"DuckDB {duckdb.__version__}, so S2 no longer raises"
        )


@pytest.fixture
def remote_parts(monkeypatch):
    """Two copies of a bbox-less 1.0 file behind a loopback S3 endpoint, as
    ``s3://bkt/parts/``, with that endpoint as the ambient S3 config."""
    from geoparquet_io.core.duckdb_utils import s3_config_scope
    from tests._fake_s3 import fake_s3

    data = (Path(__file__).parent / "data" / "buildings_test.parquet").read_bytes()
    for name, value in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    with (
        fake_s3({"bkt/parts/a.parquet": data, "bkt/parts/b.parquet": data}) as served,
        s3_config_scope({"s3_endpoint": served[0], "s3_use_ssl": False}),
    ):
        yield served


@pytest.fixture
def isolated_aws(monkeypatch, tmp_path):
    """Keep offline credential tests independent of the developer's AWS setup."""
    import os

    for name in list(os.environ):
        if name.startswith("AWS_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    return tmp_path
