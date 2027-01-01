"""tile-join: merging PMTiles archives."""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import threading
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Any

from geoparquet_io.core.file_utils import scratch_dir
from geoparquet_io.core.logging_config import debug


class TileJoinNotFoundError(Exception):
    """Raised when tile-join is not found in PATH."""

    def __init__(self):
        super().__init__(
            "tile-join not found in PATH.\n\n"
            "tile-join ships with tippecanoe; gpio needs it to merge the\n"
            "per-level or per-chunk archives. Install tippecanoe:\n"
            "  macOS:  brew install tippecanoe\n"
            "  Ubuntu: sudo apt install tippecanoe\n"
            "  Source: https://github.com/felt/tippecanoe#installation"
        )


def _check_tile_join() -> bool:
    """Check if tile-join is available in PATH."""
    return shutil.which("tile-join") is not None


@contextmanager
def _interrupts_held() -> Iterator[None]:
    """Deliver a Ctrl+C that arrives in the block when the block ends."""
    handler = signal.getsignal(signal.SIGINT)
    # Python runs signal handlers in the main thread only. An ignored SIGINT stays ignored,
    # because a child inherits that.
    if threading.current_thread() is not threading.main_thread() or not callable(handler):
        yield
        return
    held: list[tuple] = []
    signal.signal(signal.SIGINT, lambda *signalled: held.append(signalled))
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, handler)
        if held:
            # Not raised again: asyncio has already been woken for the first one.
            handler(*held[0])


def start_child(children: list[subprocess.Popen], *args, **kwargs) -> subprocess.Popen:
    """Start a process and list it in ``children``, with no gap in which an interrupt loses it.

    The caller reaps ``children`` with `terminate_children`, whatever this raises.
    """
    with _interrupts_held():
        child = subprocess.Popen(*args, **kwargs)
        children.append(child)
    return child


def terminate_children(processes: list[subprocess.Popen]) -> None:
    """Reap every child before an output or scratch context can remove its files."""
    for proc in processes:
        if proc.poll() is None:
            proc.terminate()
    for proc in processes:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


@contextmanager
def tiler_without_paths(
    cmd: list[str], inputs: Iterable[str] = (), scratch: str | None = None
) -> Iterator[dict[str, Any]]:
    """``subprocess`` arguments that run ``cmd`` with links standing in for its local directories.

    Both tilers record argv in the archive. ``scratch`` is ``tmp`` to the tiler, for ``-t``.
    """
    # Resolved before the change of directory, for a relative entry in PATH.
    binary = shutil.which(cmd[0])
    argv = cmd.copy()
    # Not in ``scratch``, which may be a volume without links, such as exFAT.
    with scratch_dir() as work:

        def link(target: str, name: str) -> None:
            os.symlink(os.path.realpath(target), os.path.join(work, name))

        output = argv.index("-o") + 1
        directory, name = os.path.split(argv[output])
        link(directory or os.curdir, "out")
        argv[output] = os.path.join("out", name)
        if scratch:
            link(scratch, "tmp")
        for path in inputs:
            name = os.path.basename(path)
            link(path, name)
            argv[argv.index(path, output)] = name
        yield {
            "args": argv,
            "cwd": work,
            "executable": os.path.abspath(binary) if binary else None,
        }


def _build_tile_join_command(
    output_path: str,
    band_files: list[str],
    *,
    name: str,
    attribution: str | None = None,
    force: bool = False,
) -> list[str]:
    """argv for merging archives (never joined through a shell).

    tile-join has no scratch-directory flag: it exits 101 on ``-t`` or ``--temporary-directory``.
    """
    cmd = ["tile-join", "-o", output_path, "-pk"]
    if force:
        cmd.append("--force")
    # Without a description, tile-join copies the one of its first input.
    cmd += [f"--name={name}", f"--description={name}"]
    if attribution:
        cmd.append(f"--attribution={attribution}")
    cmd.extend(band_files)
    return cmd


def _run_tile_join(cmd: list[str], verbose: bool) -> None:
    if verbose:
        debug(f"Running: {' '.join(cmd)}")
    archives = [arg for arg in cmd[cmd.index("-o") + 2 :] if not arg.startswith("-")]
    with tiler_without_paths(cmd, archives) as run:
        children: list[subprocess.Popen] = []
        try:
            proc = start_child(
                children, **run, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
            )
            stderr = proc.communicate()[1].strip()
        finally:
            terminate_children(children)
    if proc.returncode != 0:
        raise RuntimeError(
            f"tile-join failed with exit code {proc.returncode}"
            + (f"\nstderr:\n{stderr}" if stderr else "")
        )
    if verbose and stderr:
        debug(stderr)
