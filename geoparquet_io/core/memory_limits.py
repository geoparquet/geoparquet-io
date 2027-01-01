"""DuckDB memory limits: the process's memory ceiling and the default drawn from it."""

from __future__ import annotations

import os
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    import duckdb

from geoparquet_io.core.duckdb_utils import (
    _apply_memory_limit,
    _current_setting,
    get_duckdb_connection,
    pin_duckdb_settings,
    restore_duckdb_settings,
)
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.sizing import (
    BYTES_PER_MIB,
    displayed_size_max,
    format_memory_limit,
    normalize_size_string,
    parse_size_string,
)

_settings_lock = threading.RLock()


def validate_memory_limit(value: str) -> str:
    """Normalize a DuckDB memory limit such as "512MB" or "4.5 GB"; a bare number is MB.
    It is interpolated into SQL, so anything that is not a plain size raises ValueError.
    """
    try:
        normalized = normalize_size_string(str(value))
    except ValueError:
        normalized = None
    if normalized is None or not parse_size_string(normalized):
        raise ValueError(
            f"Invalid memory_limit {value!r}; expected a size like "
            f"'512MB', '2GB', '4.5GB', or '1GiB'."
        )
    return normalized


#: Where the process's own cgroup is named, and where the hierarchy is mounted.
#: Module attributes so tests can point them at a fake tree.
_PROC_SELF_CGROUP = "/proc/self/cgroup"
_CGROUP_ROOT = "/sys/fs/cgroup"

# A cgroup v1 limit at or above this is the kernel's "no limit" sentinel.
_V1_UNLIMITED = 2**60


def _read_cgroup_int(path: str) -> int | None:
    """An integer cgroup file, or None when it is absent or not a number ("max" in v2)."""
    try:
        with open(path) as f:
            text = f.read().strip()
    except OSError:
        return None
    return int(text) if text.isdigit() else None


def _cgroup_limit_files(proc_self_cgroup: str, cgroup_root: str) -> list[str]:
    """Every cgroup limit file that can cap this process, from its own cgroup up to the root.
    Slurm caps the *job* directory, so the root alone would say "no limit".
    """
    v2_path, v1_path = "/", "/"
    try:
        with open(proc_self_cgroup) as f:
            for line in f:
                parts = line.strip().split(":", 2)
                if len(parts) != 3:
                    continue
                if parts[0] == "0" and parts[1] == "":
                    v2_path = parts[2]
                elif "memory" in parts[1].split(","):
                    v1_path = parts[2]
    except OSError:
        pass

    def ancestors(path: str) -> list[str]:
        segments = [s for s in path.split("/") if s]
        return ["/".join(segments[:i]) for i in range(len(segments), -1, -1)]

    files = [os.path.join(cgroup_root, rel, "memory.max") for rel in ancestors(v2_path)]
    files += [
        os.path.join(cgroup_root, "memory", rel, "memory.limit_in_bytes")
        for rel in ancestors(v1_path)
    ]
    return files


def _cgroup_limit(proc_self_cgroup: str, cgroup_root: str) -> int | None:
    """The tightest cgroup memory cap on this process, or None when nothing caps it."""
    limits = [
        limit
        for path in _cgroup_limit_files(proc_self_cgroup, cgroup_root)
        if (limit := _read_cgroup_int(path)) is not None and limit < _V1_UNLIMITED
    ]
    return min(limits, default=None)


def _physical_ram() -> int | None:
    """Physical RAM in bytes, or None where psutil is not installed."""
    try:
        import psutil
    except ImportError:
        debug("psutil unavailable; memory ceiling from the cgroup cap alone")
        return None
    return int(psutil.virtual_memory().total)


def memory_ceiling() -> int | None:
    """Bytes this process may use in total: its cgroup cap or physical RAM, the lower.
    None when neither is known, and DuckDB keeps its own default.
    """
    candidates = [_cgroup_limit(_PROC_SELF_CGROUP, _CGROUP_ROOT), _physical_ram()]
    return min((v for v in candidates if v), default=None)


#: Share of the memory ceiling a write gives DuckDB by default. DuckDB's limit covers only its
#: buffer manager, so peak RSS runs well past it and its own 80% would get the process killed.
DEFAULT_MEMORY_FRACTION = 0.5


def default_memory_limit() -> str | None:
    """DuckDB memory limit for a write that names none; None if the ceiling is unknown."""
    ceiling = memory_ceiling()
    if ceiling is None:
        return None
    return format_memory_limit(int(ceiling * DEFAULT_MEMORY_FRACTION))


#: Memory each DuckDB thread needs for a large sort to spill rather than fail. With much
#: less, DuckDB raises OutOfMemoryException even with a temp_directory set.
_BYTES_PER_THREAD = 512 * BYTES_PER_MIB
# Ordered snapshots and replay retain buffers; use DuckDB’s upper tuning budget.
# https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads.html
_MATERIALIZED_BYTES_PER_THREAD = 4 * 1024**3
# Full ordered Arrow materialization retains more buffers than batched replay;
# measured on 1M polygons and Connecticut, including DuckDB 2's larger read peak.
_EAGER_BYTES_PER_THREAD = 16 * 1024**3


def _thread_cap(limit_bytes: int, per_thread: int = _BYTES_PER_THREAD) -> int:
    """The most threads a memory limit supports, each keeping ``per_thread``."""
    return max(1, limit_bytes // per_thread)


def _connection_limit(
    memory_limit: str | None, per_thread: int = _BYTES_PER_THREAD
) -> tuple[str | None, int | None]:
    """The ``memory_limit`` and thread cap a freshly opened connection should carry.
    ``(None, None)`` leaves DuckDB alone when no ceiling is known.
    """
    limit = validate_memory_limit(memory_limit) if memory_limit else default_memory_limit()
    if limit is None:
        return None, None
    limit_bytes = parse_size_string(limit)
    if not limit_bytes:  # pragma: no cover - validate_memory_limit accepts only sizes
        return limit, None
    threads = _thread_cap(limit_bytes, per_thread)
    return limit, threads if threads < (os.cpu_count() or 1) else None


def open_bounded_connection(
    *,
    memory_limit: str | None = None,
    load_spatial: bool = True,
    load_httpfs: bool | None = None,
    verbose: bool = False,
    preserve_insertion_order: bool = False,
    per_thread: int = _BYTES_PER_THREAD,
    temp_directory: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection for one analysis query, opened inside a memory limit.
    Bounds DuckDB's buffers, not RSS. File reads need ``preserve_insertion_order=True``.
    """
    limit, threads = _connection_limit(memory_limit, per_thread)
    con: duckdb.DuckDBPyConnection = get_duckdb_connection(
        load_spatial=load_spatial,
        load_httpfs=load_httpfs,
        threads=threads,
        memory_limit=limit,
        isolated=True,
        temp_directory=temp_directory,
    )
    try:
        con.execute(f"SET preserve_insertion_order = {str(preserve_insertion_order).lower()}")
    except BaseException:
        con.close()
        raise
    if verbose and limit:
        debug(f"DuckDB memory limit: {limit}")
    if verbose and threads:
        debug(f"DuckDB threads: {threads} (for the memory limit)")
    return con


@contextmanager
def scoped_bounded_connection(
    *,
    memory_limit: str | None = None,
    load_spatial: bool = True,
    load_httpfs: bool | None = None,
    verbose: bool = False,
    preserve_insertion_order: bool = False,
    per_thread: int = _BYTES_PER_THREAD,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Bound a sequential read on the process database, restoring settings on exit.
    Other readers can observe the active limit; it covers DuckDB buffers, not result RSS.
    """
    with get_duckdb_connection(load_spatial=load_spatial, load_httpfs=load_httpfs) as con:
        with scoped_write_memory_limit(
            con,
            memory_limit,
            verbose,
            pinned={"preserve_insertion_order": preserve_insertion_order},
            per_thread=per_thread,
        ):
            yield con


def _resolve_limit(con: duckdb.DuckDBPyConnection, memory_limit: str | None) -> str | None:
    """The limit to SET for one write, or None to keep a stricter one the caller set.
    ``current_setting`` truncates to one decimal, so compare against ``displayed_size_max``.
    """
    if memory_limit:
        return validate_memory_limit(memory_limit)
    default = default_memory_limit()
    if default is None:
        return None
    display = str(_current_setting(con, "memory_limit"))
    session = parse_size_string(displayed_size_max(display) or display)
    default_bytes = parse_size_string(default)
    if session is not None and default_bytes is not None and session < default_bytes:
        return None
    return validate_memory_limit(default)


def scan_memory_limit(con: duckdb.DuckDBPyConnection, memory_limit: str | None) -> str | None:
    """The limit a write on *con* runs under, for a scan of its output on another connection."""
    with _settings_lock:  # else a write on another thread shows its own limit here
        return _resolve_limit(con, memory_limit) or str(_current_setting(con, "memory_limit"))


@contextmanager
def scoped_write_memory_limit(
    con: duckdb.DuckDBPyConnection,
    memory_limit: str | None,
    verbose: bool,
    pinned: dict[str, int | bool] | None = None,
    *,
    per_thread: int = _BYTES_PER_THREAD,
) -> Iterator[None]:
    """Bound one DuckDB write by a memory limit, then restore the session's settings.
    ``pinned`` settings are applied after the limit and replace the thread cap for ``threads``.
    """
    with _settings_lock:
        pinned = dict(pinned or {})
        keys = dict.fromkeys(("memory_limit", "threads", *pinned))
        saved = {key: _current_setting(con, key) for key in keys}
        try:
            _apply_memory_limit(con, _resolve_limit(con, memory_limit), None, verbose)
            if "threads" not in pinned:
                # The cap follows the limit now in force -- the one just SET, or a
                # stricter one the caller had -- as DuckDB reports it.
                limit_bytes = parse_size_string(str(_current_setting(con, "memory_limit")))
                _apply_memory_limit(
                    con, None, _thread_cap(cast(int, limit_bytes), per_thread), verbose
                )
            with pin_duckdb_settings(con, pinned):
                yield
        finally:
            restore_duckdb_settings(con, saved, verbose)
