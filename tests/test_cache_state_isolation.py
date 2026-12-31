"""Every test must start from a cold ``geoparquet_io`` cache.
``PACKAGE_CACHES`` in ``tests/conftest.py`` is complete, and beats a wider fixture's poisoning.
"""

from __future__ import annotations

import importlib
import inspect
import pkgutil
from collections.abc import Iterator

import pytest

import geoparquet_io
from geoparquet_io.core import convert, crs_utils, duckdb_utils, geo_metadata, http_retry, overture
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
    overture._cached_release = "2099-01-01.0"
    overture._outage = "poisoned"


def _entries(cache) -> int:
    info = getattr(cache, "cache_info", None)
    if info is not None:
        return info().currsize
    from geoparquet_io.core import file_type  # the hand-rolled dict cache

    return len(file_type._file_type_cache)


def _module_state_is_cold() -> bool:
    return (
        http_retry._shared_http_client is None
        and convert._csv_max_line_size_override is None
        and not duckdb_utils._s3_buckets_needing_auth
        and overture._cached_release is None
        and overture._outage is None
    )


@pytest.fixture(scope="class")
def _poisoned_worker():
    """Pre-warm every cache from a scope wider than ``function``, so before the autouse guard runs.
    The class must hold exactly one test: a second would see an already emptied cache.
    """
    _warm_every_cache()
    yield
    clear_package_caches()


@pytest.mark.usefixtures("_poisoned_worker")
class TestAPoisonedWorkerStillWarns:
    def test_every_cache_is_cold_and_all_three_warnings_fire_again(self, caplog):
        """The malformed-key warning and both CRS warnings fire again on a file already hit."""
        for cache in PACKAGE_CACHES:
            assert _entries(cache) == 0, f"{cache.__qualname__} was warm at test start"
        assert _module_state_is_cold()

        with caplog.at_level("WARNING", logger="geoparquet_io"):
            assert geo_metadata.carried_column_name(123, source=POISON_SOURCE) is None
            crs_utils.warn_null_crs_once(POISON_SOURCE)
            crs_utils._emit_crs_disagreement_warning(POISON_SOURCE, "EPSG:4326", "EPSG:3857")

        assert "Ignoring malformed 'geo' metadata" in caplog.text
        assert POISON_SOURCE in caplog.text
        assert "explicit null CRS" in caplog.text
        assert "the geo metadata says the CRS is" in caplog.text
