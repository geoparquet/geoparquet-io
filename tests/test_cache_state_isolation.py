"""Every test must start from a cold ``geoparquet_io`` cache.
``PACKAGE_CACHES`` in ``tests/conftest.py`` is complete, and beats a wider fixture's poisoning.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import pkgutil
from collections.abc import Iterator
from pathlib import Path

import pytest

import geoparquet_io
from geoparquet_io.core import (
    compression,
    convert,
    crs_utils,
    deprecation,
    duckdb_utils,
    geo_metadata,
    http_retry,
    overture,
)
from geoparquet_io.core.file_type import detect_geoparquet_file_type
from geoparquet_io.core.write_strategies import WriteStrategy, WriteStrategyFactory
from tests.conftest import PACKAGE_CACHES, TEST_DATA_DIR, clear_package_caches


def _cache_qualnames(module) -> Iterator[str]:
    """Yield the qualified name of every ``cache_clear``-bearing callable defined in ``module``.
    Class members use :func:`inspect.getattr_static`, because a plain ``getattr`` runs properties.
    """
    for attr, obj in vars(module).items():
        if getattr(obj, "__module__", None) != module.__name__:
            continue
        if inspect.isclass(obj):
            for member_name in vars(obj):
                member = inspect.getattr_static(obj, member_name)
                member = getattr(member, "__func__", member)
                if callable(member) and hasattr(member, "cache_clear"):
                    yield f"{module.__name__}.{obj.__qualname__}.{member_name}"
        elif callable(obj) and hasattr(obj, "cache_clear"):
            yield f"{module.__name__}.{getattr(obj, '__qualname__', attr)}"


def _walk_package_caches() -> set[str]:
    """Every cached callable in ``geoparquet_io``, found by importing the package.
    Caches on a class nested inside another class are not walked.
    """
    modules = [geoparquet_io]
    for info in pkgutil.walk_packages(
        geoparquet_io.__path__, prefix="geoparquet_io.", onerror=lambda name: None
    ):
        try:
            modules.append(importlib.import_module(info.name))
        except ImportError:  # an optional dependency's module holds no live cache
            continue
    return {name for module in modules for name in _cache_qualnames(module)}


def _pinned_qualnames() -> set[str]:
    return {f"{cache.__module__}.{cache.__qualname__}" for cache in PACKAGE_CACHES}


def test_every_cache_in_the_package_is_in_the_tuple_conftest_clears():
    found, pinned = _walk_package_caches(), _pinned_qualnames()
    assert found == pinned, (
        f"tests/conftest.py PACKAGE_CACHES is out of date.\n"
        f"  in the package but not cleared per test: {sorted(found - pinned) or '-'}\n"
        f"  cleared per test but gone from the package: {sorted(pinned - found) or '-'}\n"
        "Add (or remove) the entry there; per-test clearing is correct for any cache "
        "that recomputes from its arguments."
    )


def test_the_walk_sees_the_classmethod_cache_and_the_re_export_once():
    """The walk finds a ``classmethod(lru_cache(...))`` and counts a re-exported cache only once."""
    from geoparquet_io.core import parquet_writer

    found = _walk_package_caches()
    assert "geoparquet_io.core.write_strategies.WriteStrategyFactory.get_strategy" in found
    assert parquet_writer.detect_geoparquet_file_type is detect_geoparquet_file_type
    assert [n for n in found if n.endswith(".detect_geoparquet_file_type")] == [
        "geoparquet_io.core.file_type.detect_geoparquet_file_type"
    ]


#: Module-level state that ``tests/conftest.py`` empties before every test.
RESET_STATE = {
    "core.compression._WARNED_COPY_LEVELS",
    "core.convert._csv_max_line_size_override",
    "core.deprecation._warned",
    "core.duckdb_utils._s3_buckets_needing_auth",
    "core.file_type._file_type_cache",
    "core.http_retry._shared_http_client",
    "core.overture._cached_release",
    "core.overture._outage",
}

#: Module-level state that outlives a test, and why no test can see what another left there.
KEPT_STATE = {
    "core.duckdb_utils._active_s3_config": "a ContextVar that s3_config_scope always puts back",
    "core.duckdb_utils._inherited_databases": "written only in a forked child",
    "core.duckdb_utils._profile_connection_ids": "only makes file names unique",
    "core.duckdb_utils._s3_cache_lock": "a lock, replaced only in a forked child",
    "core.duckdb_utils._shared_cursors": "weak keys: an entry goes with its connection",
    "core.duckdb_utils._shared_database": "one per process by design; conftest restores its contents",
    "core.duckdb_utils._spill_locks": "markers of spill directories that this process still owns",
    "core.duckdb_utils._spill_locks_guard": "a lock, replaced only in a forked child",
    "core.duckdb_utils._wkb_queries": "SQL texts by their hash, so an entry never changes",
    "core.crs_utils._instance": "a sentinel that is always the same object",
    "core.logging_config.logger": "restored by _isolate_package_logging in conftest",
    "core.write_strategies._initialized": "says that _strategy_classes is filled",
    "core.write_strategies._strategy_classes": "a constant table, filled on first use",
}

_MUTATORS = {"add", "append", "clear", "discard", "extend", "insert", "pop", "popitem"}
_MUTATORS |= {"remove", "set", "setdefault", "update"}
_CONTAINERS = {"Counter", "OrderedDict", "WeakKeyDictionary", "WeakSet", "WeakValueDictionary"}
_CONTAINERS |= {"count", "defaultdict", "deque", "dict", "list", "set"}


def _import_time_assignments(node: ast.AST, in_class: bool = False) -> Iterator[tuple]:
    """Each ``(name, value, in_class)`` bound outside a function."""
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.Assign, ast.AnnAssign)) and child.value is not None:
            for target in child.targets if isinstance(child, ast.Assign) else [child.target]:
                if isinstance(target, ast.Name):
                    yield target.id, child.value, in_class
        elif not isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.expr)):
            yield from _import_time_assignments(child, in_class or isinstance(child, ast.ClassDef))


def _starts_empty(value: ast.expr) -> bool:
    if isinstance(value, ast.Call):
        name = getattr(value.func, "attr", getattr(value.func, "id", None))
        return name in _CONTAINERS and (not value.args or name in {"count", "defaultdict", "deque"})
    return isinstance(value, (ast.Dict, ast.List)) and ast.unparse(value) in ("{}", "[]")


def _mutable_state(source: str) -> set[str]:
    """The module globals and class attributes that are written to later or start empty.
    Not seen: a write from another module, by ``type(self)``, an alias or an instance's own method.
    """
    tree = ast.parse(source)
    nodes = list(ast.walk(tree))
    declared = {name for node in nodes if isinstance(node, ast.Global) for name in node.names}
    written = set()
    owners = {"cls", *(node.name for node in nodes if isinstance(node, ast.ClassDef))}
    functions = (
        node for node in nodes if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    )
    later = {id(node) for function in functions for node in ast.walk(function)}
    rebound = set()
    for node in nodes:
        if not isinstance(node, (ast.Attribute, ast.Subscript)):
            continue
        stored = not isinstance(node.ctx, ast.Load)
        attribute = isinstance(node, ast.Attribute)
        # ``x[1] = 2`` and ``x.add(1)`` write to x; ``cls.x = 1`` binds the attribute itself.
        target = node if attribute and stored else node.value
        if not (stored or (attribute and node.attr in _MUTATORS)):
            continue
        if isinstance(target, ast.Name):
            written.add(target.id)
        elif isinstance(target, ast.Attribute) and getattr(target.value, "id", None) in owners:
            rebound.add(target.attr)
        elif id(node) in later and isinstance(getattr(target, "value", None), ast.Name):
            written.add(target.value.id)
    return declared | {
        name
        for name, value, in_class in _import_time_assignments(tree)
        if name != "__all__"
        and (_starts_empty(value) or name in (rebound if in_class else written))
    }


def test_every_mutable_global_in_the_package_is_reset_or_explained():
    root = Path(geoparquet_io.__file__).parent
    found = {
        ".".join((*path.relative_to(root).with_suffix("").parts, name)).replace(".__init__", "")
        for path in root.rglob("*.py")
        for name in _mutable_state(path.read_text(encoding="utf-8"))
    }
    listed = RESET_STATE | KEPT_STATE.keys()
    assert found == listed, (
        f"new, so one test can see what another left in it: {sorted(found - listed) or '-'}\n"
        f"listed here but gone from the package: {sorted(listed - found) or '-'}\n"
        "Empty it in _reset_module_state (tests/conftest.py) and name it in RESET_STATE, or say "
        "in KEPT_STATE why it is safe to keep."
    )


@pytest.mark.parametrize(
    ("source", "found"),
    [
        ("_cache = {}", {"_cache"}),
        ("_cache: dict[str, int] = dict()", {"_cache"}),
        ("_cache = collections.defaultdict(list)", {"_cache"}),
        ("class Reader:\n    _cache = []", {"_cache"}),
        ("class Reader:\n    _last = None\n    def f(cls):\n        cls._last = 1", {"_last"}),
        ("class Reader:\n    _last = None\nReader._last = 1", {"_last"}),
        ("_state = Box(1)\ndef f():\n    _state.last = 1", {"_state"}),
        ("_short = Repr()\n_short.maxstring = 80", set()),
        ("class Reader:\n    _seen = {1}\n    def f(cls):\n        cls._seen.add(2)", {"_seen"}),
        ("_last, _n = None, 0\ndef f():\n    global _last\n    _last = 1", {"_last"}),
        ("_seen = {'a'}\ndef f(x):\n    _seen.add(x)", {"_seen"}),
        ("_rows = {'a': 1}\ndef f(x):\n    _rows[x] = 2", {"_rows"}),
        ("UNITS = {'KB': 1024}\ndef f(x):\n    return UNITS[x]", set()),
        ("def f():\n    rows = []\n    rows.append(1)", set()),
    ],
)
def test_an_injected_cache_is_seen_and_a_constant_is_not(source, found):
    assert _mutable_state(source) == found


POISON_SOURCE = "tests/data/poisoned-by-a-higher-scoped-fixture.parquet"


def _warm_every_cache() -> None:
    """Warm the caches through their public callers, so the keys are the real ones."""
    geo_metadata.carried_column_name(123, source=POISON_SOURCE)
    crs_utils.warn_null_crs_once(POISON_SOURCE)
    crs_utils._emit_crs_disagreement_warning(POISON_SOURCE, "EPSG:4326", "EPSG:3857")
    crs_utils._projjson_from_authority("EPSG", "4326")
    detect_geoparquet_file_type(str(TEST_DATA_DIR / "buildings_test.parquet"))
    WriteStrategyFactory.get_strategy(WriteStrategy.ARROW_MEMORY)
    # ...and the module-level state that has a reset but no cache_clear.
    http_retry.get_shared_http_client()
    convert.set_csv_max_line_size(12_345)
    duckdb_utils._s3_buckets_needing_auth.add("poisoned-bucket")
    compression._WARNED_COPY_LEVELS.add(("GZIP", 9))
    deprecation._warned.add(("old", "new"))
    vars(overture).update(_cached_release="2099-01-01.0", _outage="poisoned")


def _entries(cache) -> int:
    info = getattr(cache, "cache_info", None)
    if info is not None:
        return info().currsize
    from geoparquet_io.core import file_type  # the hand-rolled dict cache

    return len(file_type._file_type_cache)


def _warm_module_state() -> set[str]:
    """The names in ``RESET_STATE`` that hold something; a cold one is None or empty."""
    warm = set()
    for qualname in RESET_STATE:
        module, _, name = qualname.rpartition(".")
        if getattr(importlib.import_module(f"geoparquet_io.{module}"), name):
            warm.add(qualname)
    return warm


@pytest.fixture(scope="class")
def _poisoned_worker():
    """Pre-warm every cache from a scope wider than ``function``, so before the autouse guard runs.
    The class must hold exactly one test: a second would see an already emptied cache.
    """
    _warm_every_cache()
    assert _warm_module_state() == RESET_STATE, "warm the new one in _warm_every_cache"
    yield
    clear_package_caches()


@pytest.mark.usefixtures("_poisoned_worker")
class TestAPoisonedWorkerStillWarns:
    def test_every_cache_is_cold_and_all_three_warnings_fire_again(self, caplog):
        """The malformed-key warning and both CRS warnings fire again on a file already hit."""
        for cache in PACKAGE_CACHES:
            assert _entries(cache) == 0, f"{cache.__qualname__} was warm at test start"
        assert _warm_module_state() == set()

        with caplog.at_level("WARNING", logger="geoparquet_io"):
            assert geo_metadata.carried_column_name(123, source=POISON_SOURCE) is None
            crs_utils.warn_null_crs_once(POISON_SOURCE)
            crs_utils._emit_crs_disagreement_warning(POISON_SOURCE, "EPSG:4326", "EPSG:3857")

        assert "Ignoring malformed 'geo' metadata" in caplog.text
        assert POISON_SOURCE in caplog.text
        assert "explicit null CRS" in caplog.text
        assert "the geo metadata says the CRS is" in caplog.text
