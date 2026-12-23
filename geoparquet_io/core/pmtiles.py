"""PMTiles generation with tylertoo or the optional tippecanoe subprocess."""

import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack
from functools import partial
from pathlib import Path
from typing import IO

from geoparquet_io.core.column_selection import split_column_list
from geoparquet_io.core.duckdb_metadata import get_kv_metadata
from geoparquet_io.core.duckdb_utils import get_active_s3_config, uses_aws_profile
from geoparquet_io.core.exceptions import GeoParquetError, InvalidParameterError, redact_credentials
from geoparquet_io.core.file_utils import (
    atomic_write,
    get_all_parquet_files,
    glob_matches,
    handle_output_overwrite,
    has_glob_pattern,
    http_url_path,
    is_partition_path,
    is_same_file_path,
    scratch_dir,
    sweep_orphaned_staging_dirs,
)
from geoparquet_io.core.geo_metadata import is_levelled_overview
from geoparquet_io.core.geojson_stream import GEOJSON_EXPORT, refuse_extent_outside_lonlat
from geoparquet_io.core.geometry_detection import resolve_geometry_column
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.logging_config import debug, info, success, warn
from geoparquet_io.core.remote import is_remote_url
from geoparquet_io.core.streaming import is_stdin


class TippecanoeNotFoundError(Exception):
    """Raised when tippecanoe is not found in PATH."""

    def __init__(self):
        super().__init__(
            "tippecanoe not found in PATH.\n\n"
            "Install tippecanoe:\n"
            "  macOS:  brew install tippecanoe\n"
            "  Ubuntu: sudo apt install tippecanoe\n"
            "  Source: https://github.com/felt/tippecanoe#installation\n\n"
            "gpio needs it only for the tippecanoe backend: drop "
            "--backend tippecanoe to use the bundled tylertoo tiler."
        )


def _validate_path(path: str) -> None:
    """
    Validate file path to prevent shell injection.

    Raises:
        ValueError: If path contains shell metacharacters
    """
    dangerous_chars = [";", "|", "&", "$", "`", "\n", "\r"]
    for char in dangerous_chars:
        if char in path:
            raise ValueError(
                f"Path contains dangerous character '{char}': {redact_credentials(path)}\n"
                "File paths must not contain shell metacharacters."
            )


def _get_gpio_executable() -> str:
    """Get the path to the gpio executable in the current Python environment."""
    python_bin_dir = Path(sys.executable).parent
    gpio_path = python_bin_dir / "gpio"

    if gpio_path.exists() and gpio_path.is_file():
        return str(gpio_path)

    gpio_in_path = shutil.which("gpio")
    if gpio_in_path:
        return gpio_in_path

    return "gpio"


def resolve_scratch_directory(explicit: str | None) -> str:
    """Where one pmtiles run puts its scratch: tippecanoe's ``-t`` and gpio's own.

    An explicit directory must already exist and be writable. Checked here,
    before any input is scanned, because the alternative is tippecanoe's
    ``mkstemp`` error after the streaming has started (#1115). Without one
    the package rule applies -- ``tempfile.gettempdir()``, the same call
    ``spill_directory`` and every other temp file in gpio use -- so
    ``TMPDIR``/``TEMP``/``TMP`` are honoured and a stale value falls back to
    ``/tmp`` instead of being forwarded raw to a tool that would die on it.
    tippecanoe itself ignores ``TMPDIR``, which is why the directory is
    always passed explicitly.
    """
    if not explicit:
        return os.path.abspath(tempfile.gettempdir())
    path = os.path.abspath(explicit)
    if not os.path.isdir(path):
        raise InvalidParameterError("temporary_directory", f"not a directory: {path}")
    if not os.access(path, os.W_OK):
        raise InvalidParameterError("temporary_directory", f"not writable: {path}")
    return path


def scratch_env(scratch: str) -> dict[str, str]:
    """Environment for a child process: temp files follow ``scratch``, S3 follows gpio.

    ``-t`` moves tippecanoe's scratch only; the ``gpio extract | gpio convert``
    chain feeding it spills DuckDB sorts and stdin buffers wherever the
    child's ``tempfile.gettempdir()`` points. Setting all three variables
    keeps every temp file of the run on the volume the user named.

    The ambient S3 settings (``gpio --s3-endpoint``) live in a ContextVar that a
    child cannot see, so they are handed over as the variables it reads. Without
    them this process and its children would ask two different stores.
    """
    from geoparquet_io.core.aws_credentials import aws_profile_env

    env = {**os.environ, "TMPDIR": scratch, "TEMP": scratch, "TMP": scratch}
    # tylertoo would prefer this one; gpio does not read it.
    env.pop("AWS_ENDPOINT_URL_S3", None)
    s3 = get_active_s3_config()
    if s3.get("s3_endpoint"):
        plain = s3.get("s3_use_ssl") is False
        env["AWS_ENDPOINT_URL"] = f"http{'' if plain else 's'}://{s3['s3_endpoint']}"
        # tylertoo's S3 client refuses a plain-HTTP endpoint without this.
        env["AWS_ALLOW_HTTP"] = str(plain).lower()
    if s3.get("s3_region"):
        env["AWS_REGION"] = s3["s3_region"]
    return aws_profile_env(None if s3.get("profile_from_env") else s3.get("profile"), env)


def _check_tippecanoe() -> bool:
    """Check if tippecanoe is available in PATH."""
    return shutil.which("tippecanoe") is not None


def _build_gpio_commands(
    input_path: str,
    bbox: str | None,
    where: str | None,
    include_cols: str | None,
    precision: int,
    verbose: bool,
    profile: str | None,
    src_crs: str | None,
    repair_geometry: bool = True,
    parquet_output: str | None = None,
    filter_first: bool = False,
) -> list[list[str]]:
    """
    Build the gpio command(s) that prepare the tiler's input.

    Returns a list of commands to be piped together.

    The chain ends with ``gpio convert geojson``, which repairs invalid
    geometry by default — so the geometry tippecanoe receives is valid (issue
    #506). When ``repair_geometry`` is False we propagate ``--no-repair-geometry``
    to that final step so opt-out reaches the pipeline. With ``parquet_output``
    it ends in that GeoParquet file instead.

    An explicit ``--src-crs`` reprojects before filtering. ``filter_first`` is
    for a CRS the file declares: ``--bbox`` and ``--where`` then apply in the
    file's own coordinates, as they do when ``convert geojson`` reprojects last.
    """
    reproject = extract = None
    if src_crs is not None:
        reproject = ["convert", "reproject", "-", "-", "--dst-crs", "EPSG:4326"]
        reproject += ["--src-crs", src_crs]
    if bbox or where or include_cols:
        extract = ["extract", "geoparquet", "-", "-"]
        for flag, value in (("--bbox", bbox), ("--where", where), ("--include-cols", include_cols)):
            if value:
                extract += [flag, value]
    order = [extract, reproject] if filter_first else [reproject, extract]
    stages = [stage for stage in order if stage]
    if stages[:1] == [reproject] and is_partition_path(input_path):
        # Reproject cannot open a directory; extract can, and keeps its hive keys.
        stages.insert(0, ["extract", "geoparquet", "-", "-"])

    if parquet_output is None:
        convert = ["convert", "geojson", "-", "--precision", str(precision)]
        if not repair_geometry:
            convert.append("--no-repair-geometry")
        stages.append(convert)
    else:
        stages = stages or [["extract", "geoparquet", "-", "-"]]
        stages[-1][3] = parquet_output

    # Only the first stage opens the input; the others read the previous one's stdout.
    stages[0][2] = input_path
    if profile:
        stages[0] += ["--aws-profile", profile]
    gpio_exe = _get_gpio_executable()
    return [[gpio_exe, *stage, *(["--verbose"] if verbose else [])] for stage in stages]


def _add_layer_info(geojson_stream: IO[str], layer_by_column: str) -> Iterator[str]:
    """
    Read newline-delimited GeoJSON features from a stream and re-emit them
    with a `tippecanoe.layer` property injected on each feature.

    gpio outputs one bare Feature JSON object per line (not a FeatureCollection).
    Tippecanoe accepts this format directly when passed via stdin.
    """

    for line in geojson_stream:
        line = line.strip()
        if not line:
            continue

        feature = json.loads(line)
        props = feature.get("properties") or {}
        raw_value = props.get(layer_by_column)

        # fall back to _unknown if layer_by_column is not found
        if raw_value is None or str(raw_value).strip() == "":
            layer_name = "_unknown"
        else:
            layer_name = str(raw_value).strip()

        feature["tippecanoe"] = {"layer": layer_name}
        yield json.dumps(feature, separators=(",", ":")) + "\n"


def _attribution(explicit: str | None) -> str:
    """The attribution an archive carries: the caller's, else a link to geoparquet.io."""
    if explicit is not None:
        return explicit
    return '<a href="https://geoparquet.io/" target="_blank">geoparquet-io</a>'


def _build_tippecanoe_command(
    output_path: str,
    layer: str | None,
    min_zoom: int | None,
    max_zoom: int | None,
    verbose: bool,
    attribution: str | None = None,
    layer_by_column: str | None = None,
    simplify_only_low_zooms: bool = True,
    no_simplification_of_shared_nodes: bool = True,
    no_tile_size_limit: bool = True,
    drop_densest_as_needed: bool = True,
    maximum_tile_bytes: int | None = None,
    force: bool = False,
    temporary_directory: str | None = None,
) -> list[str]:
    """Build the tippecanoe command with production-quality settings.

    The four production-quality tippecanoe flags are individually
    toggleable; their defaults reproduce the historical behaviour. When
    ``maximum_tile_bytes`` is set it takes precedence over
    ``no_tile_size_limit`` — the two are contradictory, and an explicit
    cap is what gives ``--drop-densest-as-needed`` a limit to drop
    features against.

    ``temporary_directory`` becomes tippecanoe's ``-t``; callers resolve it
    with :func:`resolve_scratch_directory` first (tippecanoe ignores
    ``TMPDIR``, #1115).
    """
    cmd = ["tippecanoe", "-P", "-o", output_path, f"--name={Path(output_path).stem}"]

    if layer_by_column:
        # Let tippecanoe read layer names from the `tippecanoe.layer` property
        # on each feature — do NOT pass -l at all.
        pass
    elif layer:
        cmd.extend(["-l", layer])
    else:
        layer_name = Path(output_path).stem
        cmd.extend(["-l", layer_name])

    cmd.append(f"--attribution={_attribution(attribution)}")

    if min_zoom is not None and max_zoom is not None:
        cmd.extend(["-Z", str(min_zoom), "-z", str(max_zoom)])
    elif min_zoom is not None:
        cmd.extend(["-Z", str(min_zoom), "-zg"])
    elif max_zoom is not None:
        cmd.extend(["-z", str(max_zoom)])
    else:
        cmd.append("-zg")

    if simplify_only_low_zooms:
        cmd.append("--simplify-only-low-zooms")
    if no_simplification_of_shared_nodes:
        cmd.append("--no-simplification-of-shared-nodes")

    # An explicit byte cap and "no limit" are mutually exclusive; the cap wins
    # so drop-densest has a limit to drop features against.
    if maximum_tile_bytes is not None:
        cmd.append(f"--maximum-tile-bytes={maximum_tile_bytes}")
    elif no_tile_size_limit:
        cmd.append("--no-tile-size-limit")

    if drop_densest_as_needed:
        cmd.append("--drop-densest-as-needed")

    if force:
        cmd.append("--force")

    if temporary_directory:
        cmd.extend(["-t", temporary_directory])

    if verbose:
        cmd.append("--progress-interval=1")

    return cmd


def _format_proc_error(proc: "subprocess.Popen[bytes]", stderr_bytes: bytes) -> str:
    """Build a diagnostic message for a failed pipeline process.

    Picks an informative `cmd_name` — for `python -m geoparquet_io …`
    invocations, surfaces the module + subcommand rather than the
    interpreter path.
    """
    args = proc.args if isinstance(proc.args, list) else [str(proc.args)]
    cmd_name = "command"
    if args:
        if "-m" in args:
            m_idx = args.index("-m")
            tail = args[m_idx + 1 : m_idx + 4]
            if tail:
                cmd_name = " ".join(tail)
        else:
            binary = Path(args[0]).name
            rest = next((a for a in args[1:] if not a.startswith("-")), "")
            cmd_name = f"{binary} {rest}".strip() or binary
    stderr_text = stderr_bytes.decode(errors="replace").strip()
    msg = f"{cmd_name} failed with exit code {proc.returncode}"
    if stderr_text:
        msg = f"{msg}\nstderr:\n{stderr_text}"
    return redact_credentials(msg)


def _log_pipeline(
    gpio_commands: list[list[str]],
    tippecanoe_cmd: list[str],
    layer_by_column: str | None,
) -> None:
    """Emit a debug line describing the pipeline that is about to run."""
    cmd_str = " | ".join(" ".join(cmd) for cmd in gpio_commands)
    debug(f"Running: {cmd_str} | {' '.join(tippecanoe_cmd)}")
    if layer_by_column:
        debug(f"Adding layer metadata into PMTiles from column '{layer_by_column}'")


def _spawn_gpio_chain(
    gpio_commands: list[list[str]],
    verbose: bool,
    env: dict[str, str] | None = None,
) -> list["subprocess.Popen"]:
    """Spawn the gpio commands as a connected stdin→stdout chain.

    Cleans up any already-spawned processes if a later spawn fails, so the
    caller never leaks subprocesses on a partial chain. ``env`` is handed to
    every child (see :func:`scratch_env`).
    """
    processes: list[subprocess.Popen] = []
    try:
        for i, cmd in enumerate(gpio_commands):
            stdin_source = processes[-1].stdout if processes else None

            proc = subprocess.Popen(
                cmd,
                stdin=stdin_source,
                stdout=subprocess.PIPE,
                stderr=None if verbose else subprocess.PIPE,
                env=env,
            )
            processes.append(proc)

            if i > 0 and processes[-2].stdout:
                processes[-2].stdout.close()
    except BaseException:
        _terminate_processes(processes)
        raise

    return processes


def _collect_upstream_errors(procs: list["subprocess.Popen"]) -> list[str]:
    """Drain stderr and wait for each gpio process, returning failure messages.

    Stderr must be drained before waiting to avoid a deadlock on a full pipe,
    and we drain every process so its stderr is the real diagnostic when
    tippecanoe exits non-zero on truncated input.
    """
    errors: list[str] = []
    for proc in procs:
        stderr_bytes = b""
        if proc.stderr:
            stderr_bytes = proc.stderr.read()
            proc.stderr.close()
        proc.wait()
        if proc.returncode != 0:
            errors.append(_format_proc_error(proc, stderr_bytes))
    return errors


def _pump_features(
    geojson_stream: IO[str],
    layer_by_column: str,
    tippecanoe_proc: "subprocess.Popen[str]",
) -> bool:
    """Inject layer metadata into each feature and stream it into tippecanoe.

    Returns True if at least one feature was written.
    """
    assert tippecanoe_proc.stdin is not None  # narrowed by caller
    wrote_any = False
    for line in _add_layer_info(geojson_stream, layer_by_column):
        # Detect if tippecanoe already exited (e.g., file exists, bad args, etc.)
        if tippecanoe_proc.poll() is not None:
            raise RuntimeError(f"tippecanoe failed with code {tippecanoe_proc.returncode}")

        # tippecanoe can exit between the poll() above and the write below,
        # closing the pipe out from under us. Convert that BrokenPipeError into
        # the same RuntimeError we raise above so subprocess failures surface
        # consistently — but only if the process really has exited; otherwise
        # the broken pipe is unexpected and should propagate as-is.
        try:
            tippecanoe_proc.stdin.write(line)
        except BrokenPipeError:
            if tippecanoe_proc.poll() is not None:
                raise RuntimeError(
                    f"tippecanoe failed with code {tippecanoe_proc.returncode}"
                ) from None
            raise
        wrote_any = True
    return wrote_any


def _terminate_processes(processes: list["subprocess.Popen"]) -> None:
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


def _run_with_layer_injection(
    processes: list["subprocess.Popen"],
    start_tiler: Callable[..., subprocess.Popen],
    layer_by_column: str,
) -> None:
    """Stream gpio output through layer injection into tippecanoe."""
    last_proc = processes[-1]

    tippecanoe_proc: subprocess.Popen[str] = start_tiler(
        stdin=subprocess.PIPE,
        stdout=None,
        stderr=None,
        text=True,  # work with strings instead of bytes
    )

    if last_proc.stdout is None:
        raise RuntimeError("last process has no stdout")
    if tippecanoe_proc.stdin is None:
        raise RuntimeError("tippecanoe has no stdin")

    geojson_stream = io.TextIOWrapper(last_proc.stdout, encoding="utf-8")

    try:
        wrote_any = _pump_features(geojson_stream, layer_by_column, tippecanoe_proc)

        # Signal EOF to tippecanoe, then drain the gpio chain.
        tippecanoe_proc.stdin.close()
        upstream_errors = _collect_upstream_errors(processes)

        if upstream_errors:
            tippecanoe_proc.wait()
            raise RuntimeError("\n\n".join(upstream_errors))

        if not wrote_any:
            tippecanoe_proc.wait()
            raise RuntimeError(
                "gpio pipeline produced no output — check input path, "
                "filters, and that the column exists in the file"
            )

        tippecanoe_proc.wait()

        if tippecanoe_proc.returncode != 0:
            raise RuntimeError(f"tippecanoe failed with exit code {tippecanoe_proc.returncode}")

    except BaseException:
        _terminate_processes([tippecanoe_proc, last_proc])
        raise


def _run_simple(
    processes: list["subprocess.Popen"],
    start_tiler: Callable[..., subprocess.Popen],
    verbose: bool,
) -> None:
    """Pipe gpio output straight into tippecanoe (no layer injection)."""
    tippecanoe_proc = start_tiler(
        stdin=processes[-1].stdout if processes else None,
        stdout=None if verbose else subprocess.PIPE,
        stderr=None,
    )
    processes.append(tippecanoe_proc)
    if len(processes) > 1 and processes[-2].stdout:
        processes[-2].stdout.close()

    tippecanoe_proc.communicate()

    # Drain stderr and wait for upstream procs FIRST. If an upstream gpio
    # process crashed, tippecanoe almost always exits non-zero too (read
    # truncated input), and the upstream stderr is the real diagnostic —
    # we must not short-circuit on tippecanoe's exit code before collecting it.
    upstream_gpio_errors = _collect_upstream_errors(processes[:-1])

    if tippecanoe_proc.returncode != 0:
        msg = f"tippecanoe failed with exit code {tippecanoe_proc.returncode}"
        if upstream_gpio_errors:
            msg = f"{msg}\nUpstream errors:\n" + "\n\n".join(upstream_gpio_errors)
        raise RuntimeError(msg)

    if upstream_gpio_errors:
        raise RuntimeError("\n\n".join(upstream_gpio_errors))


def _run_pipeline(
    gpio_commands: list[list[str]],
    tippecanoe_cmd: list[str],
    verbose: bool,
    layer_by_column: str | None = None,
    scratch: str | None = None,
) -> None:
    """Execute the gpio to tippecanoe pipeline.

    If layer_by_column is given, the gpio output is intercepted and each
    feature is annotated with a `tippecanoe.layer` value derived from
    that column before being forwarded to tippecanoe. ``scratch`` is the
    run's resolved temp directory; the gpio children inherit it as their
    ``TMPDIR`` so their spill lands beside tippecanoe's.
    """
    if verbose:
        _log_pipeline(gpio_commands, tippecanoe_cmd, layer_by_column)

    # tippecanoe records argv (including -o) in generator_options. Only the
    # tiler runs beside the archive; gpio still resolves inputs in the caller's
    # directory. Resolve the executable first in case PATH has relative entries.
    output_directory = None
    executable = None
    if "-o" in tippecanoe_cmd:
        index = tippecanoe_cmd.index("-o") + 1
        directory, filename = os.path.split(tippecanoe_cmd[index])
        if directory:
            binary = shutil.which(tippecanoe_cmd[0])
            if not binary:
                raise TippecanoeNotFoundError()
            executable = os.path.abspath(binary)
            output_directory = directory
            tippecanoe_cmd = tippecanoe_cmd.copy()
            tippecanoe_cmd[index] = filename
    start_tiler = partial(
        subprocess.Popen, tippecanoe_cmd, cwd=output_directory, executable=executable
    )
    processes = _spawn_gpio_chain(gpio_commands, verbose, scratch_env(scratch) if scratch else None)

    try:
        if layer_by_column:
            _run_with_layer_injection(processes, start_tiler, layer_by_column)
        else:
            _run_simple(processes, start_tiler, verbose)
    finally:
        _terminate_processes(processes)


def _addressed_tiles(archive_path: str) -> int | None:
    """The tile count in a PMTiles archive's header, or None when it has no readable one."""
    from pmtiles.tile import deserialize_header

    try:
        with open(archive_path, "rb") as handle:
            raw = handle.read(127)
        return int(deserialize_header(raw)["addressed_tiles_count"])
    except (OSError, ValueError, KeyError, IndexError):
        return None


def _refuse_tileless_archive(input_path: str, archive: str, output_path: str) -> None:
    """Fail, before it is published, when tippecanoe wrote an archive with no tiles from rows.

    Tippecanoe exits 0 after "More than half the features were clipped away at
    zoom level 0. Is your data in the wrong projection?" and leaves a ~900 byte
    archive whose only hint is that warning in stderr (#1258, #1263). An input
    with no rows is left to tippecanoe, which reports that itself.
    """
    from geoparquet_io.core.duckdb_metadata import get_row_count

    if _addressed_tiles(archive) != 0 or get_row_count(input_path) == 0:
        return
    raise RuntimeError(
        f"tippecanoe wrote {output_path} with no tiles from {input_path}, which has rows. "
        "The usual cause is coordinates that are not lon/lat (an uncoded or wrongly "
        "labelled projected CRS); name the CRS with --src-crs, for example "
        "'--src-crs EPSG:3857'. If a --bbox or --where filter excluded every feature, "
        "widen it."
    )


# tylertoo's native options that write a file.
_NATIVE_OUTPUTS = ("--keep-overview", "--report", "--save-plan")


def _native_outputs(tylertoo_args: list[str]) -> Iterator[str]:
    """The files the user's native options write, in ``--opt value`` or ``--opt=value`` form."""
    remaining = iter(tylertoo_args)
    for arg in remaining:
        flag, joined, value = arg.partition("=")
        if flag in _NATIVE_OUTPUTS:
            yield value if joined else next(remaining, "")


def _refuse_writing_over_input(input_path: str, targets: Iterable[str]) -> None:
    """Refuse a run that would replace a file it reads, whatever spelling names it."""
    sources = [input_path]
    if is_partition_path(input_path) and not is_remote_url(input_path):
        sources += (
            glob_matches(input_path)
            if has_glob_pattern(input_path)
            else get_all_parquet_files(input_path)
        )
    for target in targets:
        if any(is_same_file_path(target, source) for source in sources):
            raise GeoParquetError(f"Cannot overwrite input file: {target}")


def _run_file_commands(
    commands: list[list[str]],
    env: dict[str, str],
    report: Callable[[str], None] | None,
    names: dict[str, str],
    live: bool = False,
) -> None:
    """Run a file-writing pipeline, draining diagnostics to disk and reaping on cancellation.

    ``report`` receives the stderr of a successful run. ``names`` maps a staged
    path to the one the user gave, which is the only one a message may show.
    ``live`` reports the last command's stderr line by line as it runs, even if
    it then fails.
    """

    def shown(text: str) -> str:
        for staged, name in names.items():
            text = text.replace(staged, name)
        return redact_credentials(text)

    processes: list[subprocess.Popen] = []
    with ExitStack() as stack:
        diagnostics = []
        try:
            for command in commands:
                stderr = stack.enter_context(tempfile.TemporaryFile(dir=env["TMPDIR"]))
                diagnostics.append(stderr)
                proc = subprocess.Popen(
                    command,
                    env=env,
                    stdin=processes[-1].stdout if processes else None,
                    stdout=subprocess.PIPE
                    if len(processes) < len(commands) - 1
                    else subprocess.DEVNULL,
                    stderr=subprocess.PIPE
                    if live and len(processes) == len(commands) - 1
                    else stderr,
                )
                if processes and processes[-1].stdout:
                    processes[-1].stdout.close()
                processes.append(proc)
            errors = []
            for proc, stderr in zip(processes, diagnostics, strict=True):
                if proc.stderr:
                    with proc.stderr:
                        for line in proc.stderr:
                            stderr.write(line)
                            if report and line.strip():
                                report(shown(line.decode(errors="replace").rstrip()))
                proc.wait()
                stderr.seek(0)
                diagnostic = stderr.read()
                if proc.returncode:
                    errors.append(shown(_format_proc_error(proc, diagnostic)))
                elif report and diagnostic.strip() and not proc.stderr:
                    report(shown(diagnostic.decode(errors="replace").strip()))
            if errors:
                raise RuntimeError("\n\n".join(errors))
        finally:
            _terminate_processes(processes)


def _tylertoo_source(
    input_path: str,
    staged: str,
    env: dict[str, str],
    *,
    bbox: str | None = None,
    where: str | None = None,
    include_cols: str | None = None,
    src_crs: str | None = None,
    profile: str | None = None,
    verbose: bool = False,
) -> tuple[str, dict[str, str]]:
    """What tylertoo should read for ``input_path``: itself, or a lon/lat copy at ``staged``.

    Also returns the path names a message must show in place of the staged ones.
    """
    from geoparquet_io.core.crs_utils import source_crs_string

    if is_levelled_overview(get_kv_metadata(input_path)):
        raise InvalidParameterError(
            "input_path", "Levelled overviews must be tiled with `tylertoo export-pmtiles`"
        )
    declared_crs = source_crs_string(input_path, verbose=verbose) if src_crs is None else None
    # tylertoo does not read hive keys as columns; DuckDB does, for one file in
    # a `key=value` directory too.
    hive = is_partition_path(input_path) or any(
        "=" in part for part in Path(http_url_path(input_path)).parts[:-1]
    )
    source = input_path
    names = {}
    if src_crs or declared_crs or bbox or where or include_cols or hive:
        source = staged
        # The second covers a name tylertoo derives, as in its "gpio sort" hint.
        # Not display_path, which shortens a deep path to one that does not exist.
        shown = redact_credentials(input_path) if is_remote_url(input_path) else input_path
        names = {
            source: shown,
            source.removesuffix(".parquet"): shown.removesuffix(".parquet"),
        }
        commands = _build_gpio_commands(
            input_path,
            bbox,
            where,
            include_cols,
            6,
            verbose,
            profile,
            src_crs or declared_crs,
            parquet_output=source,
            filter_first=declared_crs is not None,
        )
        # gpio's stderr is progress as much as warnings, so only --verbose shows it.
        _run_file_commands(commands, env, info if verbose else None, {})
    if declared_crs is None:
        refuse_extent_outside_lonlat(
            source,
            resolve_geometry_column(source),
            name=input_path,
            remedy="tiled. If the coordinates are projected, name their CRS: `gpio pmtiles "
            "create` and `gpio convert reproject` take --src-crs, for example "
            "'--src-crs EPSG:3857'.",
        )
    return source, names


def _run_tylertoo(
    arguments: list[str],
    building: str,
    output_path: str,
    env: dict[str, str],
    names: dict[str, str],
    chatty: bool,
    on_warnings: Callable[[str], None] = warn,
) -> None:
    """Run one tylertoo command that must write ``building``, shown as ``output_path``."""
    # -P: without it a tylertoo.py in the caller's directory would run instead.
    _run_file_commands(
        [[sys.executable, "-P", "-m", "tylertoo", *arguments]],
        env,
        info if chatty else on_warnings,
        {**names, building: output_path},
        live=chatty,
    )
    if not Path(building).exists():
        raise RuntimeError(
            f"tylertoo exited without writing {output_path}. Native options that only "
            f"print, such as --help, belong to `python -m tylertoo {arguments[0]}`."
        )


@uses_aws_profile
def _create_with_tylertoo(
    input_path: str,
    output_path: str,
    *,
    scratch: str,
    profile: str | None,
    bbox: str | None,
    where: str | None,
    include_cols: str | None,
    src_crs: str | None,
    layer: str | None,
    layer_by_column: str | None,
    min_zoom: int | None,
    max_zoom: int | None,
    attribution: str | None,
    maximum_tile_bytes: int | None,
    no_tile_size_limit: bool | None,
    no_simplification_of_shared_nodes: bool | None,
    verbose: bool,
    tylertoo_args: list[str] | None,
) -> None:
    """Keep gpio's CRS/filter semantics, then let tylertoo own native tiling policy."""
    from geoparquet_io.core.aws_credentials import aws_profile_env

    with ExitStack() as stack:
        # Private, because a tiler stopped by a signal leaves its spill behind.
        private = stack.enter_context(scratch_dir(directory=scratch))
        env = aws_profile_env(profile, scratch_env(private))
        source, names = _tylertoo_source(
            input_path,
            str(Path(private) / "scratch.parquet"),
            env,
            bbox=bbox,
            where=where,
            include_cols=include_cols,
            src_crs=src_crs,
            profile=profile,
            verbose=verbose,
        )
        building = stack.enter_context(
            atomic_write(output_path, suffix=".pmtiles", reclaim_staging=True)
        )
        command = ["tiles", source, building]
        # One token per option: a value such as "-x" is not a flag of its own.
        command.append(f"--spill-dir={private}")
        stem = Path(output_path).stem
        if layer_by_column:
            command.append(f"--layer-column={layer_by_column}")
        else:
            command.append(f"--layer-name={layer or stem}")
        command.append(f"--attribution={_attribution(attribution)}")
        for flag, value in (("--min-zoom", min_zoom), ("--max-zoom", max_zoom)):
            if value is not None:
                command.append(f"{flag}={value}")
        if maximum_tile_bytes is not None:
            command.append(f"--max-compressed-tile-size={maximum_tile_bytes}")
        elif no_tile_size_limit:
            command.append("--max-compressed-tile-size=0")
        if no_tile_size_limit:
            command.append("--max-tile-size=0")
        if no_simplification_of_shared_nodes:
            command.append("--no-simplification-of-shared-nodes")
        # tylertoo rejects a repeated flag, so the user's native one replaces gpio's.
        native = tylertoo_args or []
        given = {arg.split("=", 1)[0] for arg in native}
        if "--name" not in given:
            command.append(f"--name={stem}")
        if not given & {"-q", "--quiet", "-v", "--verbose"}:
            command.append("--verbose" if verbose else "--quiet")
        chatty = bool(verbose or given & {"-v", "--verbose"})
        _run_tylertoo([*command, *native], building, output_path, env, names, chatty)


@uses_aws_profile
def create_pmtiles_from_geoparquet(
    input_path: str,
    output_path: str,
    *,
    backend: str = "tylertoo",
    tylertoo_args: list[str] | None = None,
    layer: str | None = None,
    min_zoom: int | None = None,
    max_zoom: int | None = None,
    bbox: str | None = None,
    where: str | None = None,
    include_cols: str | None = None,
    precision: int | None = None,
    verbose: bool = False,
    profile: str | None = None,
    src_crs: str | None = None,
    attribution: str | None = None,
    layer_by_column: str | None = None,
    simplify_only_low_zooms: bool | None = None,
    no_simplification_of_shared_nodes: bool | None = None,
    no_tile_size_limit: bool | None = None,
    drop_densest_as_needed: bool | None = None,
    maximum_tile_bytes: int | None = None,
    force: bool = False,
    repair_geometry: bool | None = None,
    temporary_directory: str | None = None,
    chunks: str | None = None,
) -> None:
    """
    Create PMTiles with tylertoo or the legacy gpio → tippecanoe pipeline.

    Reprojection and filtering use gpio. tylertoo reads GeoParquet directly;
    tippecanoe receives a GeoJSON stream. None options use backend defaults.

    Args:
        input_path: Path to input GeoParquet file
        output_path: Path for output PMTiles file
        backend: tylertoo (default, pre-1.0) or tippecanoe (legacy defaults).
        tylertoo_args: Native tylertoo arguments, appended unchanged; no extra positional paths.
        layer: Layer name in PMTiles (defaults to output filename)
        min_zoom: Minimum zoom level (optional)
        max_zoom: Maximum zoom (tylertoo: 14; tippecanoe: auto-detected when omitted)
        bbox: Bounding box filter as "minx,miny,maxx,maxy", in the file's own CRS
            (lon/lat when src_crs is given)
        where: SQL WHERE clause for filtering; sees geometry in the same CRS as bbox
        include_cols: Comma-separated list of columns to include
        precision: Tippecanoe-only coordinate precision (None resolves to 6).
        verbose: Enable verbose output
        profile: AWS profile name for S3 files
        src_crs: Source CRS for reprojection to WGS84
        attribution: Attribution HTML for the tiles
        layer_by_column: Split tiles into layers grouped by values of this column
        simplify_only_low_zooms: Tippecanoe only (None resolves to True).
        no_simplification_of_shared_nodes: Preserve shared polygon borders.
            None uses tylertoo False or tippecanoe True.
        no_tile_size_limit: True disables both tylertoo caps or tippecanoe's cap.
            None keeps tylertoo caps and removes tippecanoe's cap; False keeps caps.
        drop_densest_as_needed: Tippecanoe only (None resolves to True).
            Only drops features to bring a tile back under the size limit, so it
            has no effect while no_tile_size_limit is True.
        maximum_tile_bytes: Explicit compressed per-tile byte cap.
            Takes precedence over no_tile_size_limit. tylertoo's 2 MiB raw cap still
            applies unless no_tile_size_limit is True.
        force: Pass --force to overwrite the output file if it already exists.
        chunks: Tippecanoe-only. Tile an ``NxM`` grid of disjoint chunks and tile-join them,
            bounding tippecanoe's scratch by the chunk rather than the dataset
            (#1116); see :mod:`geoparquet_io.core.pmtiles_chunks`. Needs
            ``max_zoom``; cannot be combined with ``bbox``.
        repair_geometry: None uses native repair or True for tippecanoe.
            False requires tippecanoe and passes geometry through unrepaired.
        temporary_directory: Scratch for this run -- the tiler's spill and
            the gpio children's temp files. Must exist; defaults to the OS
            temp directory (``TMPDIR``). Several times the input in size.

    Raises:
        InvalidParameterError: If include_cols carries a blank entry or
            temporary_directory is not a writable directory
        TippecanoeNotFoundError: If backend is tippecanoe and it is not in PATH
        ValueError: If paths contain shell metacharacters or the user supplied an invalid layer_by_column
        GeoParquetError: If the run would overwrite a file it reads, or coordinates without a
            declared CRS lie outside lon/lat
        RuntimeError: If any subprocess fails or writes no archive
    """
    if backend not in ("tylertoo", "tippecanoe"):
        raise InvalidParameterError("backend", "Choose tylertoo or tippecanoe")
    if backend == "tippecanoe" and tylertoo_args:
        raise InvalidParameterError(
            "tylertoo_args",
            f"unexpected extra argument ({' '.join(tylertoo_args)}); "
            "native tiler arguments require --backend tylertoo",
        )
    if backend == "tylertoo":
        for name, value in {
            "precision": precision,
            "repair_geometry": False if repair_geometry is False else None,
            "simplify_only_low_zooms": simplify_only_low_zooms,
            "drop_densest_as_needed": drop_densest_as_needed,
            "chunks": chunks,
        }.items():
            if value is not None:
                raise InvalidParameterError(name, "This option requires --backend tippecanoe")
    # Signed URL queries are argv data, never shell commands.
    if backend == "tippecanoe" or not is_remote_url(input_path):
        _validate_path(input_path)
    _validate_path(output_path)
    if is_stdin(input_path):
        raise InvalidParameterError(
            "input_path",
            "PMTiles needs an inspectable file before starting the tiler. "
            "First save the Arrow IPC stream as GeoParquet with "
            "'gpio extract geoparquet - saved.parquet', then pass saved.parquet to PMTiles.",
        )
    if layer and layer_by_column:
        raise ValueError(
            "When creating pmtiles, you cannot specify both 'layer' which defines one layer name "
            "and 'layer_by_column' which defines multiple layer names based on the values of a column"
        )
    # --include-cols is forwarded verbatim into a `gpio extract` subprocess
    # argv, so a blank entry used to be rejected one process away from the user
    # (#980). Checked here, with the other usage errors and before the
    # tippecanoe probe, so a bad option is not reported as a missing binary.
    cols = split_column_list(include_cols, "--include-cols")
    scratch = resolve_scratch_directory(temporary_directory)
    native_outputs = list(_native_outputs(tylertoo_args or []))
    _refuse_writing_over_input(input_path, [output_path, *native_outputs])
    for target in native_outputs:
        if is_same_file_path(target, output_path):
            raise GeoParquetError(
                f"A native tylertoo option writes {target}, also the PMTiles output"
            )
    # tippecanoe (or tile-join, for --chunks) replaces the archive itself on
    # --force; refused here, before any tiling work, when the flag is absent.
    handle_output_overwrite(output_path, force, flag="--force")

    if backend == "tippecanoe" and not _check_tippecanoe():
        raise TippecanoeNotFoundError()

    # Check the source before an extract/reproject child can lose its edge
    # declaration, and before tippecanoe can create or overwrite an archive.
    require_planar_export_file(input_path, target=GEOJSON_EXPORT, profile=profile)
    if not is_remote_url(output_path):
        # A killed run cannot remove its own stage beside the output.
        sweep_orphaned_staging_dirs(Path(output_path).resolve().parent)

    if backend == "tylertoo":
        if layer_by_column and cols and layer_by_column not in cols:
            cols.append(layer_by_column)
        _create_with_tylertoo(
            input_path,
            output_path,
            scratch=scratch,
            profile=profile,
            bbox=bbox,
            where=where,
            include_cols=",".join(cols) if cols else include_cols,
            src_crs=src_crs,
            layer=layer,
            layer_by_column=layer_by_column,
            min_zoom=min_zoom,
            max_zoom=max_zoom,
            attribution=attribution,
            maximum_tile_bytes=maximum_tile_bytes,
            no_tile_size_limit=no_tile_size_limit,
            no_simplification_of_shared_nodes=no_simplification_of_shared_nodes,
            verbose=verbose,
            tylertoo_args=tylertoo_args,
        )
        return

    precision = 6 if precision is None else precision
    repair_geometry = True if repair_geometry is None else repair_geometry
    simplify_only_low_zooms = True if simplify_only_low_zooms is None else simplify_only_low_zooms
    no_simplification_of_shared_nodes = (
        True if no_simplification_of_shared_nodes is None else no_simplification_of_shared_nodes
    )
    no_tile_size_limit = True if no_tile_size_limit is None else no_tile_size_limit
    drop_densest_as_needed = True if drop_densest_as_needed is None else drop_densest_as_needed

    if chunks:
        # Deferred: pmtiles_chunks tiles each chunk through this function.
        from geoparquet_io.core.pmtiles_chunks import create_pmtiles_chunked

        create_pmtiles_chunked(
            input_path,
            output_path,
            chunks,
            bbox=bbox,
            where=where,
            include_cols=include_cols,
            layer=layer,
            attribution=attribution,
            force=force,
            verbose=verbose,
            profile=profile,
            tiling={
                "min_zoom": min_zoom,
                "max_zoom": max_zoom,
                "precision": precision,
                "src_crs": src_crs,
                "layer_by_column": layer_by_column,
                "simplify_only_low_zooms": simplify_only_low_zooms,
                "no_simplification_of_shared_nodes": no_simplification_of_shared_nodes,
                "no_tile_size_limit": no_tile_size_limit,
                "drop_densest_as_needed": drop_densest_as_needed,
                "maximum_tile_bytes": maximum_tile_bytes,
                "repair_geometry": repair_geometry,
                "temporary_directory": scratch,
            },
        )
        return

    # If layer_by_column is set, ensure that the group by column is always included
    include_cols_with_layer_by_column: str | None
    if layer_by_column and cols:
        if layer_by_column not in cols:
            cols = [*cols, layer_by_column]
        include_cols_with_layer_by_column = ",".join(cols)
    else:
        include_cols_with_layer_by_column = include_cols

    gpio_commands = _build_gpio_commands(
        input_path,
        bbox,
        where,
        include_cols_with_layer_by_column,
        precision,
        verbose,
        profile,
        src_crs,
        repair_geometry=repair_geometry,
    )
    with atomic_write(
        output_path, suffix=Path(output_path).suffix, reclaim_staging=True
    ) as building:
        tippecanoe_cmd = _build_tippecanoe_command(
            output_path,
            layer,
            min_zoom,
            max_zoom,
            verbose,
            attribution,
            layer_by_column,
            simplify_only_low_zooms=simplify_only_low_zooms,
            no_simplification_of_shared_nodes=no_simplification_of_shared_nodes,
            no_tile_size_limit=no_tile_size_limit,
            drop_densest_as_needed=drop_densest_as_needed,
            maximum_tile_bytes=maximum_tile_bytes,
            force=force,
            temporary_directory=scratch,
        )

        # Only the file is staged: the layer and tileset names are the output's.
        tippecanoe_cmd[tippecanoe_cmd.index("-o") + 1] = building

        _run_pipeline(gpio_commands, tippecanoe_cmd, verbose, layer_by_column, scratch)
        _refuse_tileless_archive(input_path, building, output_path)

    if verbose:
        success(f"Created {output_path}")
