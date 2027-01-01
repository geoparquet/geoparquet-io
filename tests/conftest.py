"""Pytest configuration and shared fixtures for geoparquet-io tests.

Caps DuckDB threads per connection, so parallel xdist workers do not oversubscribe the CPU.
"""

# CRITICAL: patch duckdb.connect before any geoparquet_io module is imported.
import duckdb

from tests import egress_guard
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
import random  # noqa: E402
import re  # noqa: E402
import shutil  # noqa: E402
import tempfile  # noqa: E402
import time  # noqa: E402
from contextlib import contextmanager  # noqa: E402
from pathlib import Path  # noqa: E402

import click  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pytest  # noqa: E402

# Click 8.2's ``UNSET`` marks "no default declared"; on click 8.1 ``param.default`` is plain
# ``None``. Tests that introspect Click defaults share this shim.
try:
    from click.core import UNSET  # noqa: E402

    CLICK_HAS_UNSET = True
except ImportError:  # pragma: no cover - click < 8.2
    UNSET = object()
    CLICK_HAS_UNSET = False


egress_guard.install()


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_protocol(item):
    """Keep a test, and the fixtures it builds, off the internet.

    ``slow`` is exempt too: one of its docs checks runs skipped fences, and some of those reach out.
    """
    if item.get_closest_marker("network") or item.get_closest_marker("slow"):
        return (yield)
    with egress_guard.armed():
        return (yield)


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_teardown(item):
    """Fail the test that tried to leave the machine, even if it swallowed the refusal."""
    try:
        return (yield)
    finally:
        if attempts := egress_guard.drain():
            pytest.fail("the test reached for the internet:\n  " + "\n  ".join(attempts))


# ``--verbose`` raises the process-global package logger one-way, so each test starts from a known
# state. A restored snapshot is not enough: higher-scoped fixtures run before it is taken.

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

    ``guard_root`` clamps the root logger out of DEBUG, because the package loggers inherit from it.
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


# The nightly run sets this to a seed, to find tests that pass only after another test. Every xdist
# worker inherits it, so all of them collect the same order.
SHUFFLE_VARIABLE = "GPIO_TEST_SHUFFLE_SEED"


def pytest_report_header():
    """Print the seed, so that a failing order can be repeated."""
    if seed := os.environ.get(SHUFFLE_VARIABLE):
        return f"random test order: repeat with {SHUFFLE_VARIABLE}={seed}"
    return None


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(items):
    """Shuffle the tests when a seed is set."""
    if seed := os.environ.get(SHUFFLE_VARIABLE):
        random.Random(seed).shuffle(items)


# Process-global caches, cleared before each test: some make a warning fire once per process.
# ``tests/test_cache_state_isolation.py`` fails on a ``cache_clear`` this tuple does not name.

from geoparquet_io.core import (  # noqa: E402
    compression,
    convert,
    crs_utils,
    date_line,
    deprecation,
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
    crs_utils._emit_bare_type_warning,
    crs_utils._emit_null_crs_warning,
    crs_utils._emit_srid0_crs_warning,
    crs_utils._emit_rebuilt_crs_warning,
    crs_utils._free_form_source,
    crs_utils._load_crs_cached,
    crs_utils._projjson_from_authority,
    date_line.pole_points,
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
    compression._WARNED_COPY_LEVELS.clear()
    deprecation._warned.clear()
    duckdb_utils._clear_s3_cache()
    vars(overture).update(_cached_release=None, _outage=None)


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


def _forget_aws_environment(root) -> None:
    """Reset the AWS settings httpfs copied into ``root``, or they sign a later test's anonymous read."""
    if duckdb_utils._httpfs_loaded(root):  # a RESET would load it
        for name in duckdb_utils._AWS_ENV_SETTINGS:
            root.execute(f"RESET GLOBAL {name}")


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
    """Yield ``(path, command)`` for every leaf command in a Click tree."""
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

    The owner check is pinned for this pid only, because Windows reuses freed pids almost at once.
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
    """A file with a bbox column and covering metadata: "optimal" for ``check_bbox_structure``."""
    return str(CANONICAL_PLACES_FILE)


@pytest.fixture
def places_v11_file(tmp_path):
    """A real GeoParquet 1.1 copy of the places file: bbox column, no covering key.

    DuckDB would read the WKB as GEOMETRY and write the 2.0-only native type, so that is off.
    """
    from geoparquet_io.core.duckdb_utils import (
        disable_geoparquet_conversion,
        get_duckdb_connection,
        sql_path,
    )
    from geoparquet_io.core.geo_metadata import read_raw_geo
    from tests.native_geo_probes import logical_geo_types

    path = tmp_path / "places_v11.parquet"

    source_meta = pq.read_metadata(str(PLACES_TEST_FILE)).metadata
    geo = json.loads(source_meta[b"geo"].decode("utf-8"))
    geo["version"] = "1.1.0"
    geo["columns"][geo["primary_column"]].pop("covering", None)
    geo_json = json.dumps(geo).replace("'", "''")

    con = get_duckdb_connection(load_spatial=False)
    disable_geoparquet_conversion(con)
    con.execute(f"""
        COPY (SELECT * FROM {sql_path(PLACES_TEST_FILE)})
        TO {sql_path(path)}
        (FORMAT PARQUET, GEOPARQUET_VERSION 'NONE', KV_METADATA {{geo: '{geo_json}'}})
    """)
    con.close()

    # Non-vacuity: this must be a real 1.1 GeoParquet file with a bbox column and
    # no covering, not plain Parquet that quietly takes a fallback path.
    written = pq.read_metadata(str(path)).metadata
    written_geo = read_raw_geo(written).value
    assert written_geo, "places_v11_file lost its geo metadata"
    assert written_geo["version"].startswith("1.1"), written_geo["version"]
    assert logical_geo_types(path) == {}, "places_v11_file has a 2.0-only native geometry type"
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

    crs_state: "null" sets crs to None, "absent" removes the key, "default" writes EPSG:4326.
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
    """Unlink a file, retrying every ``delay`` seconds because Windows may release handles late."""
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
    """Remove a directory tree, retrying because Windows may release handles late."""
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
    """The file's GeoParquet version string (e.g. "1.1.0"), or None."""
    pf = pq.ParquetFile(parquet_file)
    metadata = pf.schema_arrow.metadata
    if metadata and b"geo" in metadata:
        geo_meta = json.loads(metadata[b"geo"].decode("utf-8"))
        return geo_meta.get("version")
    return None


def has_native_geo_types(parquet_file):
    """Whether the file uses Parquet GEOMETRY/GEOGRAPHY logical types."""
    pf = pq.ParquetFile(parquet_file)
    schema_str = str(pf.metadata.schema)
    return "Geometry" in schema_str or "Geography" in schema_str


def has_geoparquet_metadata(parquet_file):
    """Whether the file has a 'geo' metadata key."""
    pf = pq.ParquetFile(parquet_file)
    metadata = pf.schema_arrow.metadata
    return metadata is not None and b"geo" in metadata


def fast_path_query(*columns: str) -> dict:
    """``con=``/``query=`` for the 2.0 fast-path decision over ``geometry`` plus ``columns``.

    ``bbox`` becomes a spec-order bbox struct, anything else a string.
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
    """The file's full GeoParquet metadata dict, or None."""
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
    """A clean native-geo-only EPSG:5070 file: 200 polygons spread over CONUS, with no ``geo`` key.

    The coordinates lie inside the CRS's area of use, so ``check spec`` reports zero failures.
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
    """A file whose bbox column has a non-standard name ('geometry_bbox') in its covering."""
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
    """Path to unsorted.parquet: 1,445 points in id order, 15 row groups.

    It also reads ``poor`` from ``check row-group``, so do not use it as an otherwise healthy file.
    """
    return str(test_data_dir / "unsorted.parquet")


@pytest.fixture
def country_partition_dir():
    """Path to a flat partition of 4 country files, ~5000 rows, one schema, GeoParquet 1.1.0."""
    return str(COUNTRY_PARTITION_DIR)


# Helper functions for CLI output parsing


# CRS reference format test files
@pytest.fixture
def crs_projjson_file(test_data_dir):
    """A file whose CRS is 'projjson:projjson_epsg_5070', a key in the file-level metadata."""
    return str(test_data_dir / "crs-projjson.parquet")


@pytest.fixture
def crs_srid_file(test_data_dir):
    """Path to a file whose GEOMETRY column has the CRS 'srid:5070' (EPSG:5070)."""
    return str(test_data_dir / "crs-srid.parquet")


# Only an unpublished (HTTP 404) extension is skip-worthy. ExtensionUnavailableError covers every
# INSTALL/LOAD failure, so scan the message and the exception chain for the download signature.


def _is_unpublished_extension_error(exc) -> bool:
    """True only if `exc` is an ExtensionUnavailableError caused by a 404/download."""
    from geoparquet_io.core.exceptions import (
        ExtensionUnavailableError,
        is_unpublished_extension_error,
    )

    return isinstance(exc, ExtensionUnavailableError) and is_unpublished_extension_error(exc)


#: What ExtensionUnavailableError says once the failure is classified as unpublished. A Click test
#: sees this text in its assertion message, not the exception itself.
_UNPUBLISHED_TEXT = re.compile(
    r"community extension '([^']+)'.*?is not published for this one", re.DOTALL
)


def _unavailable_extension_named_in(exc) -> str | None:
    """The extension an unpublished failure anywhere in ``exc``'s chain names.

    Returned only when the session probe confirms the extension is unavailable here.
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
    """Convert an unpublished-extension failure into a skip; any other error fails the test."""
    outcome = yield
    _skip_unpublished_extension_failure(outcome)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_setup(item):
    """The same, for a fixture that builds its input with an unpublished extension."""
    outcome = yield
    _skip_unpublished_extension_failure(outcome)


# The hook only sees exceptions that leave the test. Click turns them into an exit code, so
# tests that drive an extension through the CLI must ask before they assert success.


#: DuckDB's texts when an extension could not be downloaded (offline, proxy). The probe treats
#: these as unavailable; the user-facing classification must not call them "unpublished".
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

    False for a 404 or a download that never completed; any other failure is re-raised.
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

    A no-op for grids that need no community extension (quadkey, kdtree).
    """
    extension = _GRID_EXTENSIONS.get(grid)
    if extension is not None and not _community_extension_available(extension):
        pytest.skip(
            f"DuckDB extension '{extension}' ({grid}) is not available for "
            f"DuckDB {duckdb.__version__} (not published for it, or not "
            f"downloadable from here)"
        )


def skip_if_geography_available() -> None:
    """Skip a test that pins S2's unavailability when 'geography' is published for this DuckDB."""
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
