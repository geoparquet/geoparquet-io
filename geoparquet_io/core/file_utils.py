"""File path utilities for GeoParquet files."""

import contextlib
import fnmatch
import functools
import glob as glob_module
import os
import re
import shutil
import stat
import tempfile
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path, PurePath
from typing import BinaryIO
from urllib.parse import urlsplit

from geoparquet_io.core.exceptions import (
    FileNotFoundGeoParquetError,
    GeoParquetError,
    InvalidParameterError,
)
from geoparquet_io.core.logging_config import debug, warn
from geoparquet_io.core.remote import (
    canonical_store_url,
    is_account_first_azure_url,
    is_azure_url,
    is_http_url,
    is_remote_url,
    needs_httpfs,
    protocol_label,
)

_STAGE_PREFIX = ".gpio-stage-"


def _unlisted(name: str) -> str:
    """The staged name of ``name``: a killed write leaves it, and ``*.parquet`` must not match."""
    return f"{name}.partial" if name.endswith(".parquet") else name


def _has_glob_characters(text: str) -> bool:
    """Whether *text* holds a character a glob reads as magic: ``*``, ``?``, ``[``."""
    return any(c in text for c in ("*", "?", "["))


def has_glob_pattern(path: str) -> bool:
    """Whether *path* is a glob pattern rather than the name of one file.

    An existing local file is never a glob, even with ``[`` in its name. URLs are judged by text.
    """
    if not _has_glob_characters(path):
        return False
    return is_remote_url(path) or not os.path.isfile(path)


def http_url_path(path: str) -> str:
    """The part of *path* that names the object: an http(s) URL's path, any other *path* whole.

    An object-store URL stays whole because DuckDB reads ``?`` in it as a glob wildcard.
    """
    if not is_http_url(path):
        return path
    try:
        return urlsplit(path).path
    except ValueError:
        return path


def is_partition_path(path: str) -> bool:
    if not is_remote_url(path):
        return has_glob_pattern(path) or os.path.isdir(path)
    # A scheme or bucket segment never holds '=', so every segment can be scanned.
    name = http_url_path(path)
    return _has_glob_characters(name) or any(
        "=" in part and not part.endswith(".parquet") for part in name.split("/")
    )


def resolve_partition_path(path: str, hive_partitioning: bool | None = None) -> tuple[str, dict]:
    options = {}
    resolved = path

    if not is_remote_url(path) and os.path.isdir(path):
        try:
            items = os.listdir(path)
            subdirs = [d for d in items if os.path.isdir(os.path.join(path, d))]
            has_parquet_files = any(
                f.endswith(".parquet") for f in items if not os.path.isdir(os.path.join(path, f))
            )
            has_hive_subdirs = any("=" in d for d in subdirs)

            if has_hive_subdirs:
                resolved = os.path.join(path, "**", "*.parquet")
                options["hive_partitioning"] = True
            elif subdirs and not has_parquet_files:
                resolved = os.path.join(path, "**", "*.parquet")
            elif has_parquet_files:
                resolved = os.path.join(path, "*.parquet")
            else:
                resolved = os.path.join(path, "**", "*.parquet")
        except OSError:
            resolved = os.path.join(path, "**", "*.parquet")

    if hive_partitioning is None:
        path_parts = resolved.replace("\\", "/").split("/")
        dir_parts = [p for p in path_parts[:-1] if p and p not in ("**", "*")]
        has_hive_dirs = any("=" in part for part in dir_parts)
        if has_hive_dirs:
            options["hive_partitioning"] = True
    elif hive_partitioning is not None:
        options["hive_partitioning"] = hive_partitioning

    return resolved, options


def _remote_glob_matches(pattern: str) -> list[str]:
    """Every object a remote glob matches, sorted, without dot-named objects.

    Never hand DuckDB the whole pattern for a "first file" read: it reads every matched footer.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection_for_s3

    con = get_duckdb_connection_for_s3(pattern, load_spatial=False)
    try:
        rows = con.execute("SELECT file FROM glob(?) ORDER BY file", [pattern]).fetchall()
    finally:
        con.close()
    return [row[0] for row in rows if not row[0].rsplit("/", 1)[-1].startswith(".")]


def glob_matches(pattern: str) -> list[str]:
    """Every path a glob *pattern* matches, sorted, whatever its suffix.

    An HTTP(S) URL cannot be listed and comes back as given.
    """
    if is_remote_url(pattern):
        return _remote_glob_matches(pattern) if needs_httpfs(pattern) else [pattern]
    return sorted(glob_module.glob(pattern, recursive=True))


def _parquet_glob_matches(pattern: str) -> list[str]:
    return [m for m in glob_matches(pattern) if m.endswith(".parquet")]


def get_first_parquet_file(partition_path: str) -> str | None:
    """The first ``.parquet`` file of a directory or glob, local or in an object store.

    An HTTP(S) URL cannot be listed and is returned as given, as is any other single path.
    """
    if is_remote_url(partition_path):
        if has_glob_pattern(partition_path) and needs_httpfs(partition_path):
            return next(iter(_parquet_glob_matches(partition_path)), None)
        return partition_path

    if os.path.isdir(partition_path):
        return next(iter(get_all_parquet_files(partition_path)), None)

    if has_glob_pattern(partition_path):
        return next(iter(_parquet_glob_matches(partition_path)), None)

    return partition_path


def get_all_parquet_files(partition_path: str, *, recursive: bool = True) -> list[str]:
    """Every ``.parquet`` file under a directory or matched by a glob, sorted.

    Skips dotfiles and dot-directories. A remote URL that is not a glob is returned as given.
    """
    if is_remote_url(partition_path):
        if has_glob_pattern(partition_path) and needs_httpfs(partition_path):
            return _parquet_glob_matches(partition_path)
        return [partition_path]

    if os.path.isdir(partition_path):
        # Skip dotfiles and dot-directories: macOS `._x.parquet` sidecars and an orphaned
        # `.gpio-stage-*` staging directory are not data.
        parquet_files = []
        for root, dirs, files in os.walk(partition_path):
            dirs[:] = [d for d in dirs if not d.startswith(".")] if recursive else []
            for f in files:
                if f.endswith(".parquet") and not f.startswith("."):
                    parquet_files.append(os.path.join(root, f))
        return sorted(parquet_files)

    if has_glob_pattern(partition_path):
        return _parquet_glob_matches(partition_path)

    return [partition_path] if os.path.exists(partition_path) else []


def validate_output_path(output_path, verbose=False):
    if is_remote_url(output_path):
        return

    output_dir = os.path.dirname(output_path) or "."
    if not os.path.exists(output_dir):
        raise FileNotFoundGeoParquetError(output_dir, "output directory")
    if not os.access(output_dir, os.W_OK):
        raise GeoParquetError(f"No write permission for: {output_dir}")


def validate_parquet_extension(output_file: str, any_extension: bool = False) -> None:
    if output_file is None or output_file == "-":
        return

    if any_extension:
        return

    if is_remote_url(output_file):
        path_part = output_file.split("://", 1)[1]
        filename = path_part.split("/")[-1] if "/" in path_part else path_part
    else:
        filename = os.path.basename(output_file)

    _, ext = os.path.splitext(filename)
    if ext.lower() != ".parquet":
        raise InvalidParameterError(
            "output_file",
            f"'{output_file}' does not have .parquet extension. "
            f"Use --any-extension to allow non-standard extensions.",
        )


def _match_path_segments(pattern: tuple[str, ...], path: tuple[str, ...]) -> bool:
    """True when ``path``'s segments satisfy glob ``pattern``'s segments.

    Not :func:`fnmatch.fnmatch`, whose ``*`` spans separators. Only ``**`` may, as in DuckDB.
    """
    if not pattern:
        return not path
    head, rest = pattern[0], pattern[1:]
    if head == "**":
        return any(_match_path_segments(rest, path[i:]) for i in range(len(path) + 1))
    if not path or not fnmatch.fnmatchcase(path[0], head):
        return False
    return _match_path_segments(rest, path[1:])


def _absolute_glob_segments(pattern: str) -> tuple[str, ...]:
    """Absolute segments of a glob, its magic-free prefix symlink-resolved.

    Resolving the whole pattern would treat ``*`` as a literal directory name.
    """
    parts = PurePath(pattern).parts
    first_magic = next((i for i, p in enumerate(parts) if _has_glob_characters(p)), len(parts))
    return (*Path(*parts[:first_magic]).resolve().parts, *parts[first_magic:])


def _output_is_read_as_input(input_path: str, output_path: str) -> bool:
    """Would a multi-file read of ``input_path`` pick ``output_path`` up?"""
    output = Path(output_path).resolve()
    if os.path.isdir(input_path):
        return Path(input_path).resolve() in output.parents
    return _match_path_segments(_absolute_glob_segments(input_path), output.parts)


def guard_output_not_read_as_input(input_path: str | None, output_path: str | None) -> None:
    """Refuse an output inside a directory or glob input, even if it does not exist yet.

    The next run would read it back as input and silently count its rows twice.
    """

    if not input_path or not output_path or "-" in (input_path, output_path):
        return
    if is_remote_url(input_path) or is_remote_url(output_path):
        return
    if not is_partition_path(input_path) or not _output_is_read_as_input(input_path, output_path):
        return

    where = "inside the input directory" if os.path.isdir(input_path) else "matched by the input"
    raise GeoParquetError(
        f"Output '{output_path}' is {where} '{input_path}'.\n\n"
        "Writing it there would add it to the dataset, so the next run would "
        "read it back as input and count every row twice.\n\n"
        "Write the output somewhere else, outside the input dataset."
    )


def is_same_file_path(first: str | None, second: str | None) -> bool:
    """Whether two paths name one file, through relative spellings and symlinks.

    Never compare raw strings for this. Remote URLs compare under ``canonical_store_url``.
    """
    if not first or not second:
        return False
    if first == second:
        return True

    if is_remote_url(first) or is_remote_url(second):
        return canonical_store_url(first) == canonical_store_url(second)
    try:
        if os.path.exists(first) and os.path.exists(second):
            # Compare inodes once both exist: this also catches a case-only alias on macOS/Windows
            # and a hard link, which ``resolve()`` reads as two files.
            return os.path.samefile(first, second)
        return Path(first).resolve() == Path(second).resolve()
    except (OSError, ValueError):
        # ValueError is a malformed Windows drive or an embedded NUL. When unsure answer no: the
        # not-in-place branch is the safe one.
        return False


def output_is_kept(output_path: str, overwrite: bool) -> bool:
    """Whether a re-run leaves an existing output in place instead of writing it.

    For per-partition files, which are skipped, not refused, unless *overwrite* is set.
    """
    return not overwrite and os.path.exists(output_path)


def output_exists_error(output_path: str, flag: str = "--overwrite") -> GeoParquetError:
    """The one refusal for an existing output, naming the switch that replaces it."""
    return GeoParquetError(f"Output file already exists: {output_path}\nUse {flag} to replace it.")


def remote_in_place_error(flag: str = "--overwrite") -> GeoParquetError:
    """The refusal to rewrite a remote input in place without the switch."""
    return GeoParquetError(
        f"Cannot modify remote file without {flag} flag. "
        f"Use {flag} to confirm overwriting the remote file, "
        "or write to a different output path."
    )


def handle_output_overwrite(
    output_path: str | None,
    overwrite: bool,
    input_path: str | None = None,
    *,
    flag: str = "--overwrite",
) -> None:
    """Refuse an output that exists (without *overwrite*), or that is or lies inside the input.

    Every command calls this before it writes. It never deletes; a remote output is not looked up.
    """
    if not output_path:
        return

    # Before the existence check: on the FIRST run the offending file does not exist yet.
    guard_output_not_read_as_input(input_path, output_path)

    if is_remote_url(output_path):
        if is_same_file_path(output_path, input_path) and not overwrite:
            raise remote_in_place_error(flag)
        return
    output_file = Path(output_path)

    if not output_file.exists():
        return

    if input_path and is_same_file_path(output_path, input_path):
        raise GeoParquetError(f"Cannot overwrite input file: {output_path}")

    if not overwrite:
        raise output_exists_error(output_path, flag)


def guard_input_not_inside_output_dir(input_path: str | None, output_dir: str | None) -> None:
    """Refuse an input inside a DIRECTORY output that is about to be replaced.

    Moving that directory aside would take the source with it and lose both input and output.
    """
    if not input_path or not output_dir or "-" in (input_path, output_dir):
        return
    if is_remote_url(input_path) or is_remote_url(output_dir):
        return

    output_resolved = Path(output_dir).resolve()
    candidates = [input_path]
    if has_glob_pattern(input_path):
        candidates.extend(glob_matches(input_path))
    for candidate in candidates:
        resolved = Path(candidate).resolve()
        if resolved == output_resolved or output_resolved in resolved.parents:
            raise GeoParquetError(
                f"Input '{input_path}' is inside the output directory '{output_dir}'.\n\n"
                "That directory is replaced as a whole, so writing there would "
                "delete the input before it could be read -- leaving neither the "
                "input nor an output.\n\n"
                "Write the output somewhere else, outside the input."
            )


@contextlib.contextmanager
def replacing_output_dir(output_path: str, overwrite: bool) -> Iterator[None]:
    """Clear a directory output for its writer; the old tree is restored if the block raises.

    Enter only after every refusal has passed. A remote ``output_path`` is left alone.
    """
    # Resolved, so `.name` is a real directory name: `'.'` or a trailing
    # slash would otherwise make the staged path the staging directory itself.
    final = Path(output_path).resolve()
    if is_remote_url(output_path) or not overwrite or not final.exists():
        yield
        return

    stage_dir = Path(tempfile.mkdtemp(prefix=_STAGE_PREFIX, dir=final.parent))
    previous = stage_dir / final.name
    os.replace(final, previous)
    try:
        yield
    except BaseException:
        # Whatever the failed writer left is not the output: drop it, then
        # put back what was there before this call touched anything.
        if final.exists():
            shutil.rmtree(final, ignore_errors=True)
        try:
            os.replace(previous, final)
        except OSError as restore_failure:
            warn(
                f"Could not restore the previous {final} after a failed "
                f"write ({restore_failure}). It is intact at {previous} -- "
                "move it back by hand."
            )
        else:
            shutil.rmtree(stage_dir, ignore_errors=True)
        raise
    shutil.rmtree(stage_dir, ignore_errors=True)


#: Seconds to wait before each further attempt at an unlink Windows refused.
_UNLINK_WAITS = (0.1, 0.2, 0.3)


def unlink_released_file(path: str | os.PathLike | None) -> None:
    """Delete a scratch file, waiting for Windows to release its handle.

    Gives up quietly after three tries. A missing file or ``None`` is nothing to do.
    """
    import time

    if path is None:
        return
    for wait in _UNLINK_WAITS:
        try:
            Path(path).unlink(missing_ok=True)
            return
        except OSError:
            time.sleep(wait)


def _publish_sidecars(stage_dir: Path, staged: Path, final: Path, suffixes: Iterable[str]) -> None:
    """Move every file the writer left beside *staged*, and drop the old set's leftovers."""
    published = {part.name for part in stage_dir.iterdir()}
    for sidecar in sorted(stage_dir.iterdir()):
        if sidecar != staged and sidecar.name != _SPILL_LOCK_NAME:
            os.replace(sidecar, final.parent / sidecar.name)
    for stale in suffixes:
        old = final.parent / f"{final.stem}{stale}"
        if old.name not in published and old != final:
            old.unlink(missing_ok=True)


_SPILL_LOCK_NAME = ".gpio-owner.lock"


def _spill_lock(path: str) -> BinaryIO | None:
    """Take a nonblocking ownership lock; None means Windows (no fcntl)."""
    try:
        import fcntl
    except ImportError:
        return None
    marker = open(os.path.join(path, _SPILL_LOCK_NAME), "a+b")
    try:
        fcntl.flock(marker, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        marker.close()
        raise
    return marker


@contextlib.contextmanager
def _spill_base_lock(base: str | os.PathLike):
    """Serialize publishing a marker and sweeping on a shared spill volume."""
    try:
        import fcntl
    except ImportError:
        yield
        return
    # Lock the base directory itself: a sidecar lock would outlive every spill. This also
    # works when the base is read-only.
    descriptor = os.open(base, os.O_RDONLY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)


@contextlib.contextmanager
def _staging_directory_owner(path: Path, *, wait: bool = True):
    """Hold ownership of a staging directory while coordinating with collectors.

    Never wait while holding the base lock: the owner may need it to publish. No-op on Windows.
    """
    while True:
        try:
            with _spill_base_lock(path.parent):
                path.mkdir(exist_ok=True)
                marker = _spill_lock(str(path))
            break
        except BlockingIOError:
            if not wait:
                raise
            time.sleep(0.05)
    try:
        yield
    finally:
        if marker is not None:
            marker.close()


def _process_is_alive(pid: int) -> bool:
    """Whether ``pid`` is still running. Answers True whenever it cannot tell.

    A false "dead" would delete a running sibling's scratch space mid-query.
    """
    try:
        import psutil

        return psutil.pid_exists(pid)
    except Exception:  # psutil is optional on vendored hosts: unsure means alive
        return True


def sweep_orphaned_dirs(
    base_dir: str | os.PathLike,
    candidates: Callable[[], Iterable[tuple[str, int | None]]],
    minimum_age: float,
    *,
    dry_run: bool = False,
) -> list[str]:
    """Collect orphaned directories, taking the base lock before probing any marker.

    Probing first can steal a marker from a live creator. Windows has no concurrency protection.
    """
    removed = []
    try:
        with _spill_base_lock(base_dir):
            for path, pid in candidates():
                marker = None
                try:
                    directory = Path(path)
                    if directory.is_symlink() or not directory.is_dir():
                        continue
                    if minimum_age and time.time() - directory.stat().st_mtime < minimum_age:
                        continue
                    if dry_run and not (directory / _SPILL_LOCK_NAME).is_file():
                        if pid is None or not _process_is_alive(pid):
                            removed.append(path)
                        continue
                    marker = _spill_lock(path)
                    if marker is None and pid is not None and _process_is_alive(pid):
                        continue
                    if not dry_run:
                        shutil.rmtree(path)
                    removed.append(path)
                except OSError:
                    continue
                finally:
                    if marker is not None:
                        marker.close()
    except OSError:
        pass  # Missing/read-only base: cleanup must not fail the caller.
    return removed


def sweep_orphaned_staging_dirs(base_dir: Path, *, dry_run: bool = False) -> list[str]:
    """Collect stages older than a day, only while holding their ownership lock.

    Age alone cannot protect a slow live writer. Stages without an owner identity are left.
    """

    def candidates() -> Iterator[tuple[str, int]]:
        return (
            (str(stage), int(match[1]))
            for stage in base_dir.glob(f"{_STAGE_PREFIX}*")
            if (
                match := re.fullmatch(
                    rf"{re.escape(_STAGE_PREFIX)}(\d+)-[a-z0-9_]{{8}}", stage.name
                )
            )
        )

    return sweep_orphaned_dirs(base_dir, candidates, 24 * 60 * 60, dry_run=dry_run)


@contextlib.contextmanager
def atomic_write(
    destination: str,
    suffix: str = ".parquet",
    *,
    sidecar_suffixes: Iterable[str] | None = None,
    mode_from: str | None = None,
    reclaim_staging: bool = False,
) -> Iterator[str]:
    """Yield a staged path, moved over *destination* only if the block succeeds.

    The block must close its writer and readers, or Windows refuses the rename. Follows symlinks.
    """
    if is_remote_url(str(destination)):
        from geoparquet_io.core.remote import upload_if_remote

        if sidecar_suffixes is not None:
            raise GeoParquetError("Remote writes do not support sidecar files.")
        with scratch_file(suffix=suffix) as local:
            yield local
            if Path(local).exists():
                upload_if_remote(local, str(destination))
        return
    final = Path(os.path.realpath(destination))
    for directory in (os.path.dirname(destination) or ".", str(final.parent)):
        if not os.path.isdir(directory):
            raise FileNotFoundGeoParquetError(directory, "output directory")
    if final.exists() and not os.path.exists(destination):
        # realpath folds "missing/../out", here or in a link, into a file the caller did not name.
        raise FileNotFoundGeoParquetError(str(destination), "a directory in its path is missing")
    if final.exists() and not final.is_file():
        # The final move would put a regular file where a pipe, device or directory was.
        raise GeoParquetError(f"Output is not a regular file: {destination}")
    # Only cache stages opt into reclamation; ordinary writes retain their old cost.
    marker = None
    with contextlib.ExitStack() as locks:
        owned = False
        if reclaim_staging:
            try:
                locks.enter_context(_spill_base_lock(final.parent))
                owned = True
            except OSError:
                pass  # A writable/searchable directory need not be readable.
        prefix = f"{_STAGE_PREFIX}{os.getpid()}-" if owned else _STAGE_PREFIX
        stage_dir = Path(tempfile.mkdtemp(prefix=prefix, dir=final.parent))
        try:
            if owned:
                marker = _spill_lock(str(stage_dir))
        except BaseException:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise

    # A constant name for Parquet: the output's own can already be as long as the disk allows.
    staged = stage_dir / _unlisted(f"{'staged' if suffix == '.parquet' else final.stem}{suffix}")
    try:
        yield str(staged)
        if not staged.exists():
            return  # the writer decided there was nothing to write
        try:
            previous = final.stat()
        except FileNotFoundError:
            previous = None
        if previous is not None:
            if hasattr(os, "chown"):
                # The mode means the old file's owner and group. Only root may give a file away.
                for owner in (previous.st_uid, -1):
                    with contextlib.suppress(OSError):
                        os.chown(staged, owner, previous.st_gid)
                        break
            os.chmod(staged, stat.S_IMODE(previous.st_mode))
        elif mode_from is not None and not is_remote_url(str(mode_from)):
            # The umask's mode, narrowed so that a private input never gives a wider output.
            allowed = stat.S_IMODE(os.stat(mode_from).st_mode)
            os.chmod(staged, stat.S_IMODE(staged.stat().st_mode) & allowed)
        if previous is not None:
            staged_stat = staged.stat()
            previous_second = previous.st_mtime_ns // 1_000_000_000
            if staged_stat.st_mtime_ns // 1_000_000_000 <= previous_second:
                # Windows has no file version tag; DuckDB trusts whole-second mtime.
                os.utime(
                    staged,
                    ns=(staged_stat.st_atime_ns, (previous_second + 1) * 1_000_000_000),
                )
        if sidecar_suffixes is not None:
            _publish_sidecars(stage_dir, staged, final, sidecar_suffixes)
        os.replace(staged, final)
    finally:
        shutil.rmtree(stage_dir, ignore_errors=True)
        if marker is not None:
            marker.close()


#: The scratch file that holds an Arrow stream read from stdin.
STDIN_SPOOL_PREFIX = "gpio_stdin_"


def scratch_path(suffix: str = ".parquet", *, prefix: str = "gpio_") -> str:
    """A fresh path in the temp directory for a scratch file that outlives a block.

    The file is not created; the holder must remove it with :func:`unlink_released_file`.
    """
    return os.path.join(tempfile.gettempdir(), f"{prefix}{uuid.uuid4().hex}{suffix}")


@contextlib.contextmanager
def scratch_file(
    suffix: str = ".parquet", *, prefix: str = "gpio_", directory: str | None = None
) -> Iterator[str]:
    """Yield a path in a private (0700) directory for a scratch file that is never published.

    The file is not created. The directory is removed when the block exits.
    """
    with scratch_dir(prefix=prefix, directory=directory) as scratch:
        name = f"scratch{suffix}"
        yield str(Path(scratch) / (name if directory is None else _unlisted(name)))


@contextlib.contextmanager
def scratch_dir(*, prefix: str = "gpio_", directory: str | None = None) -> Iterator[str]:
    """A private (0700) scratch directory, removed with its contents on exit."""
    scratch = Path(
        tempfile.mkdtemp(prefix=_STAGE_PREFIX if directory is not None else prefix, dir=directory)
    )
    try:
        yield str(scratch)
    finally:
        for leftover in scratch.rglob("*"):
            if leftover.is_file() or leftover.is_symlink():
                unlink_released_file(leftover)
        shutil.rmtree(scratch, ignore_errors=True)


# copy_file resolves only the s3, gcs and azure families to an object store. Any other
# scheme, abfs[s]:// and azure:// included, is refused by name.

# Only satisfies _setup_store_and_kwargs()'s signature: a streamed copy does not use the
# upload kwargs it returns.
_COPY_CHUNK_CONCURRENCY = 12


def _check_copyable_scheme(param_name: str, url: str, writing: bool) -> None:
    """Reject a scheme copy_file cannot serve, before any store or I/O is built."""
    if is_http_url(url):
        if writing:
            raise InvalidParameterError(
                param_name,
                f"'{url}' is an HTTP(S) URL, which is read-only. Write to a local "
                "path or to an s3://, gs:// or az:// URL instead.",
            )
        return

    if is_azure_url(url) and not is_account_first_azure_url(url):
        from geoparquet_io.core.upload import AZURE_URL_FORM

        raise InvalidParameterError(
            param_name,
            f"cannot copy '{url}': gpio addresses Azure Blob Storage as "
            f"{AZURE_URL_FORM}. Rewrite the URL in that form.",
        )

    if not is_remote_url(url):
        scheme = url.partition("://")[0].lower()
        raise InvalidParameterError(
            param_name,
            f"cannot copy '{scheme}://' URLs. gpio copies s3://, gs:// and az:// "
            "URLs, and reads http:// and https:// ones.",
        )


def _copy_http_source(url: str, dest_path: str, dest_is_remote: bool) -> None:
    """Stream an http(s) copy source with one GET of the URL **verbatim**, query included.

    The destination opens only after a success status, so a 404 leaves no truncated output.
    """
    from geoparquet_io.core.http_retry import get_shared_http_client

    with get_shared_http_client().stream("GET", url) as response:
        response.raise_for_status()

        with _copy_destination(dest_path, dest_is_remote) as dest_handle:
            for chunk in response.iter_bytes():
                dest_handle.write(chunk)


@contextlib.contextmanager
def _copy_destination(dest_path: str, dest_is_remote: bool):
    """Yield a writable handle for a copy destination, committing only on success.

    Closing an obstore writer **commits** its buffer, so on failure it must be dropped unclosed.
    """
    if not dest_is_remote:
        with atomic_write(dest_path) as staged, open(staged, "wb") as handle:
            yield handle
        return

    import obstore as obs

    store, key = resolve_object_store(dest_path)
    handle = obs.open_writer(store, key)
    yield handle
    handle.close()


def resolve_object_store(url: str) -> tuple[object, str]:
    """Resolve a remote URL to ``(obstore store, key)``, honouring gpio's S3 settings.

    InvalidParameterError if the scheme has no store. HTTP(S) URLs must not come here.
    """
    _check_copyable_scheme("path", url, writing=False)
    canonical = canonical_store_url(url)

    from geoparquet_io.core.upload import _setup_store_and_kwargs, parse_object_store_url

    bucket_url, key = parse_object_store_url(canonical)
    from geoparquet_io.core.duckdb_utils import get_active_s3_config

    s3_config = get_active_s3_config()
    store, _kwargs = _setup_store_and_kwargs(
        bucket_url,
        s3_config.get("profile"),
        chunk_concurrency=_COPY_CHUNK_CONCURRENCY,
        chunk_size=None,
        s3_endpoint=s3_config.get("s3_endpoint"),
        s3_region=s3_config.get("s3_region"),
        s3_use_ssl=s3_config.get("s3_use_ssl", True),
    )
    return store, key


def copy_file(source_path: str, dest_path: str, verbose: bool = False) -> None:
    """Copy a file byte-for-byte, streamed, from and to local paths or remote URLs.

    Raises InvalidParameterError if either side is a remote URL gpio cannot copy.
    """
    import shutil

    if verbose:
        debug(f"Copying {source_path} to {dest_path}")

    source_is_remote = is_remote_url(source_path)
    dest_is_remote = is_remote_url(dest_path)

    if not source_is_remote and not dest_is_remote:
        with atomic_write(dest_path, mode_from=source_path) as staged:
            shutil.copyfile(source_path, staged)
        return

    # Both schemes are checked before a byte moves, so an unsupported destination
    # cannot fail halfway through a read.
    if source_is_remote:
        _check_copyable_scheme("source_path", source_path, writing=False)
    if dest_is_remote:
        _check_copyable_scheme("dest_path", dest_path, writing=True)

    # An http(s) source is a full URL, not a store plus key: GET it verbatim, so a presigned
    # query string survives and nothing is encoded twice.
    if source_is_remote and is_http_url(source_path):
        from geoparquet_io.core.http_retry import (
            DEFAULT_CREDENTIALS_HINT,
            DEFAULT_MAX_RETRIES,
            _request_failure_types,
            final_request_error,
            run_with_retry,
        )

        try:
            run_with_retry(
                functools.partial(_copy_http_source, source_path, dest_path, dest_is_remote)
            )
        except _request_failure_types() as exc:
            error, cause = final_request_error(
                source_path,
                exc,
                max_retries=DEFAULT_MAX_RETRIES,
                credentials=DEFAULT_CREDENTIALS_HINT,
            )
            raise error from cause
        return

    import obstore as obs

    if source_is_remote:
        store, key = resolve_object_store(source_path)
        source_handle = obs.open_reader(store, key)
    else:
        source_handle = open(source_path, "rb")

    try:
        # Commits only if the stream ran to completion; a mid-copy failure leaves the
        # destination as it was.
        with _copy_destination(dest_path, dest_is_remote) as dest_handle:
            shutil.copyfileobj(source_handle, dest_handle)
    finally:
        with contextlib.suppress(Exception):
            source_handle.close()


def resolve_file_url(file_path, verbose=False):
    """Resolve a path to the URL readers open, checking that a local path exists.

    A remote URL passes through **verbatim**: do not encode it. The result is not escaped for SQL.
    """

    if is_remote_url(file_path):
        # Azure reads are not supported: gpio never loads DuckDB's azure extension. az:// still
        # works as a write destination.
        if is_azure_url(file_path):
            raise InvalidParameterError(
                "path",
                f"cannot read '{file_path}': Azure Blob Storage is supported as a "
                "write destination only (az://<account>/<container>/<path>). "
                "Reading from Azure is not supported yet; download the file first.",
            )
        if verbose:
            debug(f"Reading from {protocol_label(file_path)}: {file_path}")
        return file_path

    if not has_glob_pattern(file_path) and not os.path.exists(file_path):
        raise FileNotFoundGeoParquetError(file_path)
    return file_path


def _get_file_cache_key(parquet_file: str) -> tuple[str, float]:
    if is_remote_url(parquet_file):
        return (parquet_file, 0)

    path = Path(parquet_file)
    if path.exists():
        return (str(path.resolve()), path.stat().st_mtime)
    return (str(path), 0)
