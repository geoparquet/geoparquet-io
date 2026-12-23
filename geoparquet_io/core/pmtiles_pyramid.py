"""PMTiles pyramid generation: banded multi-level PMTiles archives.

Each aggregate level is pinned to the zoom band selected by the shared overview
level-selection core. One ``tylertoo pyramid`` run builds all bands; the
tippecanoe backend tiles each one and merges them with ``tile-join``. The bands
are recorded under a ``gpio:pyramid`` key in the archive's metadata JSON.
"""

from __future__ import annotations

import gzip
import os
from contextlib import suppress
from pathlib import Path

import pyarrow.parquet as pq

from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.file_utils import (
    atomic_write,
    handle_output_overwrite,
    scratch_dir,
    sweep_orphaned_staging_dirs,
)
from geoparquet_io.core.geo_metadata import (
    geoarrow_primary_encoding,
    geometry_types_of,
    raw_geo_of_file,
)
from geoparquet_io.core.geojson_stream import GEOJSON_EXPORT
from geoparquet_io.core.geometry_detection import (
    GeometryColumnNotFoundError,
    resolve_geometry_column,
)
from geoparquet_io.core.geometry_repair import require_planar_export_file
from geoparquet_io.core.json_output import dumps_json
from geoparquet_io.core.logging_config import configure_verbose, debug, success, warn
from geoparquet_io.core.pmtiles import (
    TippecanoeNotFoundError,
    _attribution,
    _check_tippecanoe,
    _refuse_writing_over_input,
    _run_tylertoo,
    _tylertoo_source,
    _validate_path,
    create_pmtiles_from_geoparquet,
    resolve_scratch_directory,
    scratch_env,
)
from geoparquet_io.core.process.overview.detect import (
    ADMIN_SCHEME,
    AggregateInfo,
    aggregate_connection,
    detect_aggregate_info,
)
from geoparquet_io.core.process.overview.levels import Band, parse_bands
from geoparquet_io.core.process.overview.run import (
    create_overviews,
    overview_output_path,
    parse_levels,
    plan_bands,
)
from geoparquet_io.core.remote import is_remote_url
from geoparquet_io.core.sizing import mb_to_bytes
from geoparquet_io.core.tile_join import (
    TileJoinNotFoundError,
    _build_tile_join_command,
    _check_tile_join,
    _run_tile_join,
)

VALID_LAYER_MODES = ("single", "grouped", "per-level")
# Top zoom of the features band, as in `pmtiles create`.
_FEATURES_MAX_ZOOM = 14


def _layer_name(layer_mode: str, scheme: str, level: int | str, stem: str) -> str:
    """Layer name for an aggregate band under the given --layer-mode."""
    if layer_mode == "single":
        return stem
    if layer_mode == "grouped":
        return "aggregate"
    return str(level) if scheme == ADMIN_SCHEME else f"r{level}"


def _feature_layer_name(layer_mode: str, stem: str) -> str:
    """Layer name for the raw-features band under the given --layer-mode."""
    return stem if layer_mode == "single" else "features"


def _band_zoom_args(band: Band, base_max: int | None) -> tuple[int, int | None]:
    """(min_zoom, max_zoom) tippecanoe pinning for a band; the open-ended final
    band inherits the archive-level max zoom (None -> tippecanoe guesses)."""
    return band.minzoom, band.maxzoom if band.maxzoom is not None else base_max


def _resolve_feature_zooms(
    max_zoom: int | None, features_min_zoom: int | None, include_features: bool
) -> tuple[int | None, int | None]:
    """Resolve (base_band_max_zoom, features_min_zoom).

    The features band starts one past the base band, so with features enabled
    one of the two zoom anchors must be given; each derives the other.
    """
    if not include_features:
        return max_zoom, None
    if features_min_zoom is None:
        if max_zoom is None:
            raise InvalidParameterError(
                "features_min_zoom",
                "--include-features needs --features-min-zoom or --max-zoom "
                "to know where the features band starts",
            )
        return max_zoom, max_zoom + 1
    if features_min_zoom < 1:
        raise InvalidParameterError(
            "features_min_zoom",
            f"got {features_min_zoom}; must be >= 1 so the aggregate bands keep at least zoom 0",
        )
    if max_zoom is None:
        return features_min_zoom - 1, features_min_zoom
    if features_min_zoom <= max_zoom:
        raise InvalidParameterError(
            "features_min_zoom",
            f"got {features_min_zoom}; must be greater than --max-zoom "
            f"({max_zoom}) so the features band does not overlap the "
            "aggregate bands",
        )
    return max_zoom, features_min_zoom


def _merge_pyramid_metadata(pmtiles_path: str, pyramid: dict) -> None:
    """Rewrite the archive with ``gpio:pyramid`` merged into its metadata JSON.

    Only the header and the metadata change; the directories and tiles are copied
    as they are, so that a large archive is neither held in memory nor rebuilt.

    pmtiles' ``MmapSource`` must NOT be used here: its map cannot be closed, and
    on Windows an open one keeps the staged archive from being published.
    """
    from pmtiles.reader import Reader
    from pmtiles.tile import Compression, serialize_header

    # Staged beside the archive (same filesystem, private directory) and
    # published over it by the owner, which keeps the archive's mode.
    with (
        atomic_write(pmtiles_path, suffix=Path(pmtiles_path).suffix) as staged,
        open(pmtiles_path, "rb") as source,
        open(staged, "wb") as target,
    ):

        def read(offset: int, length: int) -> bytes:
            source.seek(offset)
            return source.read(length)

        reader = Reader(read)
        header = reader.header()
        metadata = dumps_json({**reader.metadata(), "gpio:pyramid": pyramid}).encode()
        if header["internal_compression"] == Compression.GZIP:
            metadata = gzip.compress(metadata, mtime=0)
        root = read(header["root_offset"], header["root_length"])
        moved = header.copy()
        moved["root_offset"] = 127
        moved["metadata_length"] = len(metadata)
        moved["metadata_offset"] = 127 + len(root)
        moved["leaf_directory_offset"] = moved["metadata_offset"] + len(metadata)
        moved["tile_data_offset"] = moved["leaf_directory_offset"] + header["leaf_directory_length"]
        target.write(serialize_header(moved) + root + metadata)
        for section in ("leaf_directory", "tile_data"):
            source.seek(header[f"{section}_offset"])
            left = header[f"{section}_length"]
            while left:
                chunk = source.read(min(left, mb_to_bytes(1)))
                if not chunk:
                    raise EOFError(f"{pmtiles_path} is cut short")
                target.write(chunk)
                left -= len(chunk)


def _sibling_is_current(sibling: str, input_path: str, dropped_columns: tuple[str, ...]) -> bool:
    """Whether an existing overview sibling can be reused for this input.

    A sibling older than the input aggregate, or one whose columns do not
    match the input's rollup schema (e.g. built with a different --metric),
    would bake stale or mismatched data into the coarse zoom bands.
    """
    try:
        if os.path.getmtime(sibling) < os.path.getmtime(input_path):
            warn(
                f"Ignoring overview sibling {sibling}: it is older than the input "
                "aggregate. Rebuilding this level; re-run gpio process overview "
                "--force to refresh the sibling."
            )
            return False
        expected = set(pq.read_schema(input_path).names) - set(dropped_columns)
        if set(pq.read_schema(sibling).names) != expected:
            warn(
                f"Ignoring overview sibling {sibling}: its columns do not match "
                "the input aggregate. Rebuilding this level; re-run "
                "gpio process overview --force to refresh the sibling."
            )
            return False
    except OSError:
        # Remote input or unreadable sibling: freshness cannot be verified,
        # so rebuild rather than risk stale data.
        return False
    return True


def _resolve_band_sources(
    input_path: str,
    info: AggregateInfo,
    bands: list[Band],
    tmpdir: str,
    verbose: bool,
    memory_limit: str | None = None,
) -> dict[int | str, str]:
    """Map each band level to a GeoParquet source.

    The base band uses the input itself. Overview levels reuse existing,
    still-current sibling files from `gpio process overview`; missing or
    stale ones are built into ``tmpdir``.
    """
    sources: dict[int | str, str] = {info.base_level: input_path}
    missing: list[int | str] = []
    for band in bands:
        if band.level == info.base_level:
            continue
        sibling = overview_output_path(input_path, info.scheme, band.level)
        if Path(sibling).exists() and _sibling_is_current(
            sibling, input_path, info.dropped_columns
        ):
            debug(f"Using existing overview for level {band.level}: {sibling}")
            sources[band.level] = sibling
        else:
            missing.append(band.level)
    if missing:
        built = create_overviews(
            input_path,
            levels=missing,
            output_dir=tmpdir,
            verbose=verbose,
            memory_limit=memory_limit,
        )
        sources.update(dict(built))
    return sources


def _band_source(
    path: str, tmpdir: str, name: str, env: dict[str, str], verbose: bool
) -> tuple[str, dict[str, str]]:
    """``path`` as tylertoo should read it for one band, copied to ``tmpdir`` when it cannot."""
    source, names = _tylertoo_source(
        path,
        os.path.join(tmpdir, f"{name}_band.parquet"),
        env,
        # A band spec cannot name the layer of a URL with a query, so copy that one.
        where="true" if is_remote_url(path) and "?" in path else None,
        verbose=verbose,
    )
    # Absolute, so that a file named like a tylertoo cell system ("h3=...") is still a path.
    return source if is_remote_url(source) else os.path.abspath(source), names


def _default_top_zoom(info: AggregateInfo, last: Band) -> int:
    """Where tylertoo's last aggregate band ends when no zoom is given."""
    # Each zoom halves a tile and each a5 level a cell, so a5 level N at zoom N is about
    # 1/5 of a tile wide: sharp when overzoomed. An h3 level shrinks cells faster but starts
    # from larger ones, and +4 suits it up to about r9. An admin area has no cell size.
    top = 10
    if info.scheme != ADMIN_SCHEME:
        top = int(last.level) + (4 if info.scheme == "h3" else 0)
    return max(top, last.minzoom)


def _holds_only_points(path: str) -> bool:
    # A GeoArrow column is coordinates, not WKB, so no types can be read from its rows.
    if geoarrow_primary_encoding(raw_geo_of_file(path).value) in ("point", "multipoint"):
        return True
    types = {name.split()[0] for name in geometry_types_of(path, resolve_geometry_column(path))}
    return bool(types) and types <= {"Point", "MultiPoint"}


def _warn_about_bands(text: str) -> None:
    """Show each of tylertoo's warnings once, minus its advice to sort the cells.

    That one is about tiles over a size cap, which a band does not have, and it
    names overview files that are gone once the run ends.
    """
    lines: dict[str, str] = {}
    for line in text.splitlines():
        if "not sorted by location" not in line:
            # Repeats differ in their "[<time> WARN <module>]" prefix.
            lines.setdefault(line.partition("] ")[2] or line, line)
    if lines:
        warn("\n".join(lines.values()))


def _pyramid_metadata(
    info: AggregateInfo,
    bands: list[Band],
    base_max: int | None,
    layer_mode: str,
    stem: str,
    features_min_zoom: int | None,
    features_max_zoom: int | None = None,
) -> dict:
    entries = []
    for band in bands:
        minzoom, maxzoom = _band_zoom_args(band, base_max)
        entries.append(
            {
                "level": band.level,
                "layer": _layer_name(layer_mode, info.scheme, band.level, stem),
                "minzoom": minzoom,
                "maxzoom": maxzoom,
            }
        )
    if features_min_zoom is not None:
        entries.append(
            {
                "level": "features",
                "layer": _feature_layer_name(layer_mode, stem),
                "minzoom": features_min_zoom,
                "maxzoom": features_max_zoom,
            }
        )
    return {"scheme": info.scheme, "bands": entries}


def _detect_and_plan(
    input_path: str,
    levels: str | list[int | str] | None,
    max_tile_kb: int,
    bytes_per_cell: float | None,
    base_max_zoom: int | None,
    verbose: bool,
    stated_bands: list[Band] | None = None,
    memory_limit: str | None = None,
) -> tuple[AggregateInfo, list[Band]]:
    """Detect the aggregate's shape and select zoom bands for the pyramid."""
    with aggregate_connection(input_path, verbose, memory_limit) as (con, relation):
        info = detect_aggregate_info(con, relation)
        if info.out_geometry == "none":
            raise InvalidParameterError(
                "input",
                "aggregate has no geometry column; re-run gpio process aggregate "
                "with --out-geometry polygon or centroid before tiling",
            )
        if stated_bands is not None:
            # An explicit plan replaces the probe entirely: the caller has
            # stated the handovers, so there is nothing to estimate and no
            # budget to respect. Probing anyway would only cost a full scan to
            # produce an answer that is then discarded.
            return info, stated_bands
        parsed_levels = parse_levels(levels, info) if levels is not None else None
        # Cap band transitions one below the base band's max zoom so the base
        # band starts by that zoom (and never inverts into minzoom > maxzoom).
        max_probe = base_max_zoom - 1 if base_max_zoom is not None else None
        bands = plan_bands(
            con,
            f"SELECT * FROM {relation}",
            info,
            levels=parsed_levels,
            max_tile_kb=max_tile_kb,
            bytes_per_cell=bytes_per_cell,
            verbose=verbose,
            max_probe_zoom=max_probe,
        )
        return info, bands


def _check_names(
    backend: str, layer_mode: str, input_path: str, features_source: str | None, output_path: str
) -> None:
    """Refuse a path that the backend cannot take, or cannot name a layer after."""
    # Signed URL queries are argv data, never shell commands.
    for path in (input_path, features_source):
        if path and (backend == "tippecanoe" or not is_remote_url(path)):
            _validate_path(path)
    _validate_path(output_path)
    stem = Path(output_path).stem
    if (
        backend == "tylertoo"
        and layer_mode == "single"
        and (stem != stem.strip() or set(stem) & set(":=\\"))
    ):
        raise InvalidParameterError(
            "layer_mode",
            f"tylertoo cannot name a pyramid layer '{stem}'. Rename the output, or use "
            "another --layer-mode or --backend tippecanoe.",
        )


def create_pmtiles_pyramid(
    input_path: str,
    output_path: str,
    *,
    backend: str = "tylertoo",
    levels: str | list[int | str] | None = None,
    bands: str | None = None,
    max_tile_kb: int = 500,
    bytes_per_cell: float | None = None,
    layer_mode: str = "grouped",
    include_features: bool = False,
    features_source: str | None = None,
    features_min_zoom: int | None = None,
    max_zoom: int | None = None,
    attribution: str | None = None,
    force: bool = False,
    verbose: bool = False,
    temporary_directory: str | None = None,
    memory_limit: str | None = None,
) -> None:
    """Create a banded multi-level PMTiles archive from an aggregate file.

    Detects the aggregate's scheme and base level, selects zoom bands (shared
    core with `gpio process overview`), tiles every cell of each level for its
    band, and records the bands in the archive metadata under
    ``gpio:pyramid``. Existing overview siblings
    (``cells_r5.parquet``) are reused; missing levels are built into a temp
    directory.

    Args:
        input_path: Path to a `gpio process aggregate` output (GeoParquet).
        output_path: Path for the output PMTiles archive.
        backend: ``tylertoo`` (default) or ``tippecanoe``, which also needs
            tile-join and keeps its previous output.
        levels: Explicit overview levels (comma string or list); default
            auto-selects against ``max_tile_kb``.
        max_tile_kb: Tile-size budget in KB for band selection (default 500).
        bytes_per_cell: Override the estimated compressed bytes per cell.
        layer_mode: ``single`` (one layer named after the output), ``grouped``
            (``aggregate`` + ``features``), or ``per-level`` (``r5``/``r10`` or
            ``country``/``region`` + ``features``).
        include_features: Append the original features as the final band.
        features_source: GeoParquet source for the features band.
        features_min_zoom: First zoom of the features band (default: base band
            max zoom + 1).
        max_zoom: Max zoom of the base aggregate band. When omitted and no
            features band is requested, tylertoo uses the last level + 4 for h3,
            the last level for a5 and 10 for admin (or the band's min zoom if
            higher), and tippecanoe guesses.
        attribution: Attribution HTML for the tiles.
        force: Overwrite the output archive if it exists.
        verbose: Enable verbose output.
        temporary_directory: Scratch for this run -- the tiler's own, the
            gpio children's temp files and the parent of the intermediate
            per-band archives (and of any overview levels built on the fly).
            Must exist; defaults to the OS temp directory (``TMPDIR``).
            tile-join has no scratch flag, and the in-process DuckDB rollup
            that builds missing overview levels spills under ``TMPDIR`` as
            every gpio connection does.
        memory_limit: DuckDB memory limit for band planning and the overview
            rollups (e.g. ``"2GB"``); ``None`` takes gpio's default, half the
            memory ceiling (#1191). The tiler is a separate process and is not
            bounded by it.

    Raises:
        TippecanoeNotFoundError: tippecanoe backend, tippecanoe missing from PATH.
        TileJoinNotFoundError: tippecanoe backend, tile-join missing from PATH.
        InvalidParameterError: invalid parameter combinations or input shape.
        GeoParquetError: the output is an input, or coordinates without a declared
            CRS lie outside lon/lat.
        RuntimeError: a tiler or tile-join run failed.
    """
    if backend not in ("tylertoo", "tippecanoe"):
        raise InvalidParameterError("backend", "Choose tylertoo or tippecanoe")
    configure_verbose(verbose)
    _check_names(backend, layer_mode, input_path, features_source, output_path)
    if layer_mode not in VALID_LAYER_MODES:
        raise InvalidParameterError(
            "layer_mode",
            f"invalid value '{layer_mode}'. Valid: {', '.join(VALID_LAYER_MODES)}",
        )
    if include_features and not features_source:
        raise InvalidParameterError(
            "features_source", "--include-features requires --features-source"
        )
    # Both state the plan, so one of them would have to be silently dropped.
    if bands is not None and levels is not None:
        raise InvalidParameterError(
            "bands",
            "--bands already names every level and the zoom it starts at; "
            "it cannot be combined with --levels. Drop one.",
        )
    if bands is not None and bytes_per_cell is not None:
        # Not an error the way --levels is: this one tunes the probe rather
        # than restating the plan, and the probe simply does not run.
        warn("Ignoring --bytes-per-cell: --bands skips the tile-size probe it feeds.")
    # A plan that cannot be used is reported now, not after the tool checks and
    # a full scan of the input: parsing needs nothing from the file.
    stated_bands = parse_bands(bands) if bands is not None else None
    scratch = resolve_scratch_directory(temporary_directory)
    stem = Path(output_path).stem
    # The input as well as the bands' sources: --bands may leave its own level out.
    for source in (input_path, features_source if include_features else None):
        if source:
            _refuse_writing_over_input(source, [output_path])
    # Fail fast before any tiling work, not when the archive is written.
    handle_output_overwrite(output_path, force, flag="--force")
    base_max, feat_min = _resolve_feature_zooms(max_zoom, features_min_zoom, include_features)
    feat_max = None
    if backend == "tippecanoe":
        if not _check_tippecanoe():
            raise TippecanoeNotFoundError()
        if not _check_tile_join():
            raise TileJoinNotFoundError()
    elif not is_remote_url(output_path):
        # A killed run cannot remove its own stage beside the output.
        sweep_orphaned_staging_dirs(Path(output_path).resolve().parent)

    require_planar_export_file(input_path, target=GEOJSON_EXPORT)
    if include_features and features_source:
        require_planar_export_file(features_source, target=GEOJSON_EXPORT)

    with scratch_dir(directory=scratch) as tmpdir:
        env = scratch_env(tmpdir)
        base = input_path
        names: dict[str, str] = {}
        if backend == "tylertoo":
            # Before planning, which needs the cells in lon/lat as well. Planning also
            # has the better error for an aggregate without geometry.
            with suppress(GeometryColumnNotFoundError):
                base, names = _band_source(input_path, tmpdir, "base", env, verbose)
        info, plan = _detect_and_plan(
            base,
            levels,
            max_tile_kb,
            bytes_per_cell,
            base_max,
            verbose,
            stated_bands,
            memory_limit=memory_limit,
        )
        # First, because it also refuses a stated level that the grid does not have.
        sources = _resolve_band_sources(input_path, info, plan, tmpdir, verbose, memory_limit)
        if backend == "tylertoo":
            if base_max is None:
                base_max = _default_top_zoom(info, plan[-1])
            if feat_min is not None:
                feat_max = max(_FEATURES_MAX_ZOOM, feat_min)
        band_specs: list[str] = []
        band_files: list[str] = []
        for i, band in enumerate(plan):
            source = sources[band.level]
            _refuse_writing_over_input(source, [output_path])
            layer = _layer_name(layer_mode, info.scheme, band.level, stem)
            min_zoom, band_max = _band_zoom_args(band, base_max)
            if backend == "tylertoo":
                if band.level == info.base_level:
                    source = base
                elif not Path(source).is_relative_to(tmpdir):
                    source, renamed = _band_source(source, tmpdir, str(i), env, verbose)
                    names.update(renamed)
                band_specs.append(f"--band={min_zoom}-{band_max}={source}={layer}")
                continue
            band_file = os.path.join(tmpdir, f"band_{i}.pmtiles")
            debug(
                f"Tiling level {band.level} for zooms {min_zoom}.."
                f"{band_max if band_max is not None else 'auto'}"
            )
            create_pmtiles_from_geoparquet(
                source,
                band_file,
                backend=backend,
                layer=layer,
                min_zoom=min_zoom,
                max_zoom=band_max,
                no_tile_size_limit=True,
                attribution=attribution,
                force=True,
                verbose=verbose,
                temporary_directory=scratch,
            )
            band_files.append(band_file)

        if include_features:
            # Guarded by the parameter validation above; explicit raise (not
            # assert) so the check survives python -O.
            if features_source is None or feat_min is None:  # pragma: no cover
                raise RuntimeError("features band requested without a source or min zoom")
            features_file = os.path.join(tmpdir, "band_features.pmtiles")
            layer = _feature_layer_name(layer_mode, stem)
            debug(f"Tiling raw features from zoom {feat_min}")
            # tylertoo's thinning hides nearly all points at the band's first zooms.
            keep_all = backend == "tylertoo" and _holds_only_points(features_source)
            create_pmtiles_from_geoparquet(
                features_source,
                features_file,
                backend=backend,
                layer=layer,
                min_zoom=feat_min,
                max_zoom=feat_max,
                # Real feature data can be arbitrarily dense: keep the tiler's
                # size cap so it has a limit to enforce. --verbatim lifts it unless stated.
                no_tile_size_limit=False,
                tylertoo_args=["--verbatim"] if keep_all else None,
                maximum_tile_bytes=500 * 1024 if keep_all else None,
                drop_densest_as_needed=True if backend == "tippecanoe" else None,
                attribution=attribution,
                force=True,
                verbose=verbose,
                temporary_directory=scratch,
            )
            band_specs.append(f"--band={feat_min}-{feat_max}={features_file}={layer}")
            band_files.append(features_file)

        pyramid = _pyramid_metadata(info, plan, base_max, layer_mode, stem, feat_min, feat_max)
        if backend == "tylertoo":
            with atomic_write(output_path, suffix=".pmtiles", reclaim_staging=True) as building:
                command = ["pyramid", building, *band_specs, f"--work-dir={tmpdir}"]
                command += [f"--name={stem}", f"--attribution={_attribution(attribution)}"]
                if not verbose:
                    command.append("--quiet")
                _run_tylertoo(
                    command, building, output_path, env, names, verbose, _warn_about_bands
                )
                _merge_pyramid_metadata(building, pyramid)
        else:
            _run_tile_join(
                _build_tile_join_command(
                    output_path, band_files, name=stem, attribution=attribution, force=force
                ),
                verbose,
            )
            _merge_pyramid_metadata(output_path, pyramid)
    success(f"Created {output_path} with {len(plan)} aggregate band(s)")
