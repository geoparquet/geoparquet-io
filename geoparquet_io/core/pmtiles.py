"""PMTiles generation using tippecanoe subprocess."""

import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterator
from functools import partial
from pathlib import Path
from typing import IO

from geoparquet_io.core.column_selection import split_column_list
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_utils import handle_output_overwrite
from geoparquet_io.core.geojson_stream import GEOJSON_EXPORT
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.logging_config import debug, success
from geoparquet_io.core.streaming import is_stdin


class TippecanoeNotFoundError(Exception):
    """Raised when tippecanoe is not found in PATH."""

    def __init__(self):
        super().__init__(
            "tippecanoe not found in PATH.\n\n"
            "To use gpio pmtiles, install tippecanoe:\n"
            "  macOS:  brew install tippecanoe\n"
            "  Ubuntu: sudo apt install tippecanoe\n"
            "  Source: https://github.com/felt/tippecanoe#installation\n\n"
            "Alternatively, use the streaming approach:\n"
            "  gpio convert geojson data.parquet | tippecanoe -P -o output.pmtiles"
        )


def _validate_path(path: str) -> None:
    """Validate file path to prevent shell injection; ValueError on shell metacharacters."""
    dangerous_chars = [";", "|", "&", "$", "`", "\n", "\r"]
    for char in dangerous_chars:
        if char in path:
            raise ValueError(
                f"Path contains dangerous character '{char}': {path}\n"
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
    An explicit directory must exist and be writable. tippecanoe itself ignores ``TMPDIR``.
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
    """Environment for a child gpio process so its temp files follow ``scratch``.
    ``-t`` moves tippecanoe's scratch only.
    """
    return {**os.environ, "TMPDIR": scratch, "TEMP": scratch, "TMP": scratch}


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
) -> list[list[str]]:
    """Build the gpio commands for GeoJSON conversion, to be piped together.
    The last, ``gpio convert geojson``, repairs geometry unless ``repair_geometry`` is False.
    """
    gpio_exe = _get_gpio_executable()

    needs_reproject = src_crs is not None
    needs_extract = bbox or where or include_cols

    if needs_reproject or needs_extract:
        commands: list[list[str]] = []

        if needs_reproject:
            assert src_crs is not None  # Type narrowing for mypy
            reproject_cmd = [
                gpio_exe,
                "convert",
                "reproject",
                input_path,
                "-",
                "--dst-crs",
                "EPSG:4326",
                "--src-crs",
                src_crs,
            ]
            if verbose:
                reproject_cmd.append("--verbose")
            if profile:
                reproject_cmd.extend(["--profile", profile])
            commands.append(reproject_cmd)
            next_input = "-"
        else:
            next_input = input_path

        if needs_extract:
            extract_cmd = [gpio_exe, "extract", "geoparquet", next_input]

            if bbox:
                extract_cmd.extend(["--bbox", bbox])
            if where:
                extract_cmd.extend(["--where", where])
            if include_cols:
                extract_cmd.extend(["--include-cols", include_cols])
            if verbose:
                extract_cmd.append("--verbose")
            if profile and not needs_reproject:
                extract_cmd.extend(["--profile", profile])

            commands.append(extract_cmd)
            next_input = "-"

        convert_cmd = [gpio_exe, "convert", "geojson", next_input, "--precision", str(precision)]

        if verbose:
            convert_cmd.append("--verbose")
        if profile:
            convert_cmd.extend(["--profile", profile])
        if not repair_geometry:
            convert_cmd.append("--no-repair-geometry")

        commands.append(convert_cmd)

        return commands

    convert_cmd = [gpio_exe, "convert", "geojson", input_path, "--precision", str(precision)]

    if verbose:
        convert_cmd.append("--verbose")
    if profile:
        convert_cmd.extend(["--profile", profile])
    if not repair_geometry:
        convert_cmd.append("--no-repair-geometry")

    return [convert_cmd]


def _add_layer_info(geojson_stream: IO[str], layer_by_column: str) -> Iterator[str]:
    """Re-emit newline-delimited GeoJSON features with a `tippecanoe.layer` property on each."""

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
    ``maximum_tile_bytes`` takes precedence over the contradictory ``no_tile_size_limit``.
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

    if attribution is None:
        attribution = '<a href="https://geoparquet.io/" target="_blank">geoparquet-io</a>'
    cmd.append(f"--attribution={attribution}")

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
    Reports a ``python -m`` command by its module and subcommand, not the interpreter path.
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
    return msg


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
    Cleans up already-spawned processes if a later spawn fails.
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
    except Exception:
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
        raise

    return processes


def _collect_upstream_errors(procs: list["subprocess.Popen"]) -> list[str]:
    """Drain stderr and wait for each gpio process, returning failure messages.
    Drain before waiting, or a full pipe deadlocks.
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

        # tippecanoe can exit between the poll() above and the write below. Convert that
        # BrokenPipeError only if the process really has exited; otherwise it propagates.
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

    except Exception:
        # Ensure processes are cleaned up on failure
        if tippecanoe_proc.poll() is None:
            tippecanoe_proc.terminate()
        if last_proc.poll() is None:
            last_proc.terminate()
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

    # Collect upstream errors before checking tippecanoe's exit code: it fails too on
    # truncated input, and the upstream stderr is the real diagnostic.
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
    ``layer_by_column`` sets each feature's `tippecanoe.layer`; gpio children inherit ``scratch``.
    """
    if verbose:
        _log_pipeline(gpio_commands, tippecanoe_cmd, layer_by_column)

    # tippecanoe records argv (including -o) in generator_options, so only the tiler runs beside
    # the archive. Resolve the executable first in case PATH has relative entries.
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
    except KeyboardInterrupt:
        for proc in processes:
            proc.terminate()
        raise
    except Exception:
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
        raise


def _addressed_tiles(archive_path: str) -> int | None:
    """The tile count in a PMTiles archive's header, or None when it has no readable one."""
    from pmtiles.tile import deserialize_header

    try:
        with open(archive_path, "rb") as handle:
            raw = handle.read(127)
        return int(deserialize_header(raw)["addressed_tiles_count"])
    except (OSError, ValueError, KeyError, IndexError):
        return None


def _refuse_tileless_archive(input_path: str, output_path: str) -> None:
    """Fail, and remove the archive, when tippecanoe wrote one with no tiles from rows.
    tippecanoe exits 0 there. An input with no rows still makes an empty archive.
    """
    from geoparquet_io.core.duckdb_metadata import get_row_count

    if _addressed_tiles(output_path) != 0 or get_row_count(input_path) == 0:
        return
    Path(output_path).unlink(missing_ok=True)
    raise RuntimeError(
        f"tippecanoe wrote {output_path} with no tiles from {input_path}, which has rows. "
        "The usual cause is coordinates that are not lon/lat (an uncoded or wrongly "
        "labelled projected CRS); name the CRS with --src-crs, for example "
        "'--src-crs EPSG:3857'. If a --bbox or --where filter excluded every feature, "
        "widen it."
    )


def create_pmtiles_from_geoparquet(
    input_path: str,
    output_path: str,
    *,
    layer: str | None = None,
    min_zoom: int | None = None,
    max_zoom: int | None = None,
    bbox: str | None = None,
    where: str | None = None,
    include_cols: str | None = None,
    precision: int = 6,
    verbose: bool = False,
    profile: str | None = None,
    src_crs: str | None = None,
    attribution: str | None = None,
    layer_by_column: str | None = None,
    simplify_only_low_zooms: bool = True,
    no_simplification_of_shared_nodes: bool = True,
    no_tile_size_limit: bool = True,
    drop_densest_as_needed: bool = True,
    maximum_tile_bytes: int | None = None,
    force: bool = False,
    repair_geometry: bool = True,
    temporary_directory: str | None = None,
    chunks: str | None = None,
) -> None:
    """Create PMTiles using gpio streaming + tippecanoe subprocess.
    ``chunks`` needs ``max_zoom`` and excludes ``bbox``. Scratch can be several times the input.
    """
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
    # Checked here so a blank entry is not rejected inside the `gpio extract` subprocess, and
    # before the tippecanoe probe so it is not reported as a missing binary.
    cols = split_column_list(include_cols, "--include-cols")
    scratch = resolve_scratch_directory(temporary_directory)
    # tippecanoe (or tile-join, for --chunks) replaces the archive itself on
    # --force; refused here, before any tiling work, when the flag is absent.
    handle_output_overwrite(output_path, force, flag="--force")

    if not _check_tippecanoe():
        raise TippecanoeNotFoundError()

    # Check the source before an extract/reproject child can lose its edge
    # declaration, and before tippecanoe can create or overwrite an archive.
    require_planar_export_file(input_path, target=GEOJSON_EXPORT, profile=profile)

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

    _run_pipeline(gpio_commands, tippecanoe_cmd, verbose, layer_by_column, scratch)
    _refuse_tileless_archive(input_path, output_path)

    if verbose:
        success(f"Created {output_path}")
