"""Shared Click option decorators, option packers and command classes for the CLI."""

import functools
import math
from typing import Any

import click
from click.core import ParameterSource

from geoparquet_io.cli.exception_handler import click_error_for, error_boundary, error_text
from geoparquet_io.core.compression import (
    ACCEPTED_CODEC_NAMES,
    ALLOWED_CODECS,
    COMPRESSION_RANGES,
    MAX_COMPRESSION_LEVEL,
    WriteContext,
    resolve_codec,
)
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.parquet_writer import (
    DEFAULT_ROW_GROUP_ROWS,
    SPATIAL_BAND_TOP_ROWS,
    WRITER_VECTOR_ROWS,
    WriteOptions,
)
from geoparquet_io.core.process.aggregate.options import AggregateOptions
from geoparquet_io.core.remote import RemoteOptions


class ErrorBoundaryGroup(click.Group):
    """Root group that turns a failure no gpio frame owned into gpio's error line.
    Anything ``cli_error_for`` does not claim is re-raised, so a gpio bug keeps its traceback.
    """

    def invoke(self, ctx):
        with error_boundary():
            return super().invoke(ctx)


def cli_size_mb(value: str | None, *, label: str) -> float | None:
    """A size option's value in MB, or ``None`` when it was not given.
    *label* names the option in the ``click.UsageError`` raised for a value that is not a size.
    """
    if not value:
        return None

    from geoparquet_io.core.sizing import bytes_to_mb, parse_size_string

    try:
        return bytes_to_mb(parse_size_string(value))
    except ValueError as e:
        raise click.UsageError(f"Invalid {label}: {error_text(e)}") from e


def parse_row_group_options(
    row_group_size: int | None,
    row_group_size_mb: str | None,
) -> float | None:
    """Row group size in MB, or None, which includes an exact *row_group_size* in rows.
    Raises ``click.UsageError`` if both options are given or the size string is invalid.
    """
    refuse_together(
        ("--row-group-size", row_group_size), ("--row-group-size-mb", row_group_size_mb)
    )

    return cli_size_mb(row_group_size_mb, label="row group size")


# ``--approx``'s default, for both ``gpio add kdtree`` and ``gpio partition kdtree``.
DEFAULT_KDTREE_APPROX = 100000

# Rows per partition when neither ``--partitions`` nor ``--auto`` is given, or ``--auto`` is
# not positive. Both kdtree commands quote it in their help text.
DEFAULT_KDTREE_TARGET_ROWS = 120000


def refuse_together(first: tuple[str, Any], second: tuple[str, Any], *, end: str = "") -> None:
    """Raise ``click.UsageError`` when two options are given together.
    Each argument is ``(flag, given)``; *given* is read for truth.
    """
    (first_flag, first_given), (second_flag, second_given) = first, second
    if first_given and second_given:
        raise click.UsageError(f"{first_flag} and {second_flag} are mutually exclusive{end}")


def resolve_kdtree_options(
    partitions: int | None,
    auto: int | None,
    approx: int,
    exact: bool,
    approx_source: ParameterSource | None,
) -> tuple[int | None, int | None, tuple[str, int] | None]:
    """Resolve ``--partitions``/``--auto``/``--approx``/``--exact``, or raise ``click.UsageError``.
    Returns ``(iterations, sample_size, auto_target)``: None in auto mode, exact, explicit count.
    """
    refuse_together(("--partitions", partitions is not None), ("--auto", auto is not None))

    if partitions is None and auto is None:
        auto = DEFAULT_KDTREE_TARGET_ROWS

    if partitions is not None and (partitions < 2 or (partitions & (partitions - 1)) != 0):
        raise click.UsageError(f"Partitions must be a power of 2 (2, 4, 8, ...), got {partitions}")

    refuse_together(("--approx", approx_source is not ParameterSource.DEFAULT), ("--exact", exact))

    sample_size = None if exact else approx

    if partitions is not None:
        return int(math.log2(partitions)), sample_size, None

    target_rows = auto if auto and auto > 0 else DEFAULT_KDTREE_TARGET_ROWS
    return None, sample_size, ("rows", target_rows)


def _compression_level_help(context: WriteContext) -> str:
    """The ``--compression-level`` help, naming each codec's default for *context*.
    Each default comes from its owner, so the help cannot drift from what the writers do.
    """
    ranges = ", ".join(
        f"{codec}: {low}-{high} (default: {resolve_codec(codec, None, context=context).level})"
        for codec, (low, high, _) in COMPRESSION_RANGES.items()
    )
    levelless = "/".join(
        codec
        for codec in ALLOWED_CODECS
        if codec not in COMPRESSION_RANGES and codec != "UNCOMPRESSED"
    )
    return f"Compression level - {ranges}. Ignored for {levelless}."


def _check_codec_and_level(ctx, param, value):
    """Check ``--compression`` and ``--compression-level`` together, in the owner.
    Whichever of the two Click processes second sees both values.
    """
    other = "compression_level" if param.name == "compression" else "compression"
    if other in ctx.params:
        pair = {param.name: value, other: ctx.params[other]}
        try:
            resolve_codec(pair["compression"], pair["compression_level"], context="write")
        except InvalidParameterError as exc:
            raise click.BadParameter(
                exc.reason, ctx=ctx, param_hint="'--compression-level'"
            ) from exc
    return value


def _add_compression_options(func, level_help: str):
    func = click.option(
        "--compression",
        default=None,
        type=click.Choice(list(ACCEPTED_CODEC_NAMES), case_sensitive=False),
        callback=_check_codec_and_level,
        help="Compression type for output file (default: ZSTD; NONE is UNCOMPRESSED)",
    )(func)
    func = click.option(
        "--compression-level",
        type=click.IntRange(1, MAX_COMPRESSION_LEVEL),
        callback=_check_codec_and_level,
        help=level_help,
    )(func)
    return func


def compression_options(func):
    """Add ``--compression`` and ``--compression-level`` to a command.
    A ``gpio process`` command uses :func:`process_compression_options` for its own ZSTD default.
    """
    return _add_compression_options(func, _compression_level_help("write"))


def process_compression_options(func):
    """``compression_options`` for the ``gpio process`` group, whose help names ZSTD 9, not 15.
    The cores resolve that default; this only keeps ``--help`` right.
    """
    return _add_compression_options(func, _compression_level_help("process"))


def iceberg_compression_options(func):
    """``compression_options`` for ``gpio convert iceberg``, whose help names its own ZSTD default.
    The core resolves that default; this only keeps ``--help`` right.
    """
    return _add_compression_options(func, _compression_level_help("iceberg"))


# The help text is the only place that states the effective default: a real Click default would
# collide with --row-group-size-mb and raise the mutually-exclusive usage error.
_ROW_GROUP_SIZE_HELP = (
    "Rows per row group, snapped to a whole "
    f"{WRITER_VECTOR_ROWS:,}-row writer vector so the file gets what you asked "
    f"for -- {SPATIAL_BAND_TOP_ROWS:,} writes {DEFAULT_ROW_GROUP_ROWS:,}. A "
    f"request of {WRITER_VECTOR_ROWS:,} rows or fewer is passed through "
    "unsnapped. Mutually exclusive with --row-group-size-mb (default: "
    f"{DEFAULT_ROW_GROUP_ROWS:,} if --row-group-size-mb not set)"
)

_ROW_GROUP_SIZE_MB_HELP = (
    "Target row group size (e.g. '256MB', '1GB', '128' assumes MB). The rows' "
    "average size is measured once and the target becomes a row count, snapped "
    f"to a whole {WRITER_VECTOR_ROWS:,}-row writer vector and never below one "
    "vector. Mutually exclusive with --row-group-size"
)


def row_group_options(func):
    """Add the mutually exclusive ``--row-group-size`` and ``--row-group-size-mb`` to a command.
    Both must default to ``None``, or Click's default for one collides with the other.
    """
    func = click.option(
        "--row-group-size",
        type=int,
        default=None,
        help=_ROW_GROUP_SIZE_HELP,
    )(func)
    func = click.option("--row-group-size-mb", help=_ROW_GROUP_SIZE_MB_HELP)(func)
    return func


def output_format_options(func=None, *, write_memory_help: str | None = None):
    """Add all output format options (compression + row groups + memory limit).
    ``write_memory_help`` is forwarded to ``write_memory_option``.
    """
    if func is None:
        return lambda inner: output_format_options(inner, write_memory_help=write_memory_help)
    func = compression_options(func)
    func = row_group_options(func)
    func = write_memory_option(func, help=write_memory_help)
    return func


def dry_run_option(func):
    """
    Add --dry-run option to a command.

    Allows users to preview what would be done without actually executing.
    """
    return click.option(
        "--dry-run",
        is_flag=True,
        help="Print SQL commands that would be executed without actually running them.",
    )(func)


def enable_verbose_logging(ctx, param, value):
    """Raise the package logger to DEBUG the moment ``--verbose`` is parsed.
    Any later, and a command that fails early hides its traceback from ``--verbose``.
    """
    if value:
        from geoparquet_io.core.logging_config import configure_verbose

        configure_verbose(True)
    return value


def verbose_option(func):
    """
    Add --verbose/-v option to a command.

    Enables detailed logging and information output.
    """
    return click.option(
        "--verbose",
        "-v",
        is_flag=True,
        help="Print verbose output",
        callback=enable_verbose_logging,
        is_eager=True,
    )(func)


def show_sql_option(func):
    """
    Add --show-sql option to a command.

    Prints the exact SQL statements that will be executed.
    """
    return click.option(
        "--show-sql",
        is_flag=True,
        help="Print exact SQL statements as they are executed",
    )(func)


def overwrite_option(
    func=None,
    *,
    help_text: str = "Overwrite existing files",
    flag: str = "--overwrite",
    short: str | None = None,
):
    """Add the one overwrite switch to a command, handed on to ``handle_output_overwrite``.
    Tile and overview commands spell it ``--force``/``-f``, after the tippecanoe switch.
    """
    decls = (flag, short) if short else (flag,)

    def add(command):
        return click.option(*decls, is_flag=True, help=help_text)(command)

    return add(func) if func is not None else add


def limit_option(*, help: str):
    """``--limit``: the most rows (or features) a command returns, never negative."""
    return click.option("--limit", type=click.IntRange(0, None), help=help)


def timeout_option(*, default: float, help: str, show_default: bool = False):
    """``--timeout``: per-request seconds for a service extract, any positive number.
    The default is the caller's: each service has its own budget.
    """
    return click.option(
        "--timeout",
        type=click.FloatRange(min=0, min_open=True),
        default=default,
        show_default=show_default,
        help=help,
    )


def strict_option(func):
    """
    Add --strict option to a ``check`` command.

    A failure always exits 1; ``--strict`` makes a warning exit 1 as well.
    """
    return click.option(
        "--strict",
        is_flag=True,
        help="Exit 1 on warnings as well as failures (a failure always exits 1)",
    )(func)


def _validate_column_name(ctx, param, value):
    """Reject an empty or whitespace-only value for an option naming a column.
    The usage error comes before any work; the value becomes a delimited SQL identifier.
    """
    if value is None:
        return None
    if not value.strip():
        raise click.BadParameter(
            "column name cannot be empty or whitespace-only", ctx=ctx, param=param
        )
    return value


def column_name_option(*param_decls, **kwargs):
    """``click.option`` for an option whose value names a column, with the blank-name guard.
    A test requires every column-naming option to use this.
    """
    kwargs.setdefault("callback", _validate_column_name)
    return click.option(*param_decls, **kwargs)


def _validate_column_list(ctx, param, value):
    """Reject a blank entry in a comma-separated column list; a wholly empty value means unset.
    The Python API skips Click, so every backend must also run ``split_column_list``.
    """
    if value is None or value == "":
        return None
    if any(not entry.strip() for entry in value.split(",")):
        raise click.BadParameter(
            "column list cannot contain an empty or whitespace-only entry",
            ctx=ctx,
            param=param,
        )
    return value


def column_list_option(*param_decls, **kwargs):
    """``click.option`` for a comma-separated column list, with the blank-entry guard.
    A test requires every list-valued column option to use this.
    """
    kwargs.setdefault("callback", _validate_column_list)
    return click.option(*param_decls, **kwargs)


def repair_geometry_option(func):
    """Add --repair-geometry/--no-repair-geometry; the default repairs with ST_MakeValid."""
    return click.option(
        "--repair-geometry/--no-repair-geometry",
        default=True,
        help=(
            "Repair invalid geometry with ST_MakeValid (default: on). "
            "Use --no-repair-geometry to preserve invalid geometry exactly."
        ),
    )(func)


def linearize_curves_options(func):
    """Add --linearize-curves/--no-linearize-curves and --max-angle-deg options.
    GeoParquet cannot represent curved geometries, so they are stroked by default.
    """
    func = click.option(
        "--max-angle-deg",
        type=click.FloatRange(min=0, min_open=True),
        default=None,
        help="Maximum degrees per stroked arc segment when linearizing curves (default: 4).",
    )(func)
    return click.option(
        "--linearize-curves/--no-linearize-curves",
        default=True,
        help=(
            "Stroke curved geometries (CircularString..MultiSurface) into line "
            "segments (default: on). Use --no-linearize-curves to fail on curved input."
        ),
    )(func)


def _validate_write_memory(ctx, param, value):
    """Reject a --write-memory value that isn't a plain size.
    The value goes into DuckDB's ``SET memory_limit``, so this also blocks SQL injection.
    """
    if value is None:
        return None

    from geoparquet_io.core.memory_limits import validate_memory_limit

    try:
        validate_memory_limit(value)
    except ValueError as e:
        raise click.BadParameter(error_text(e), ctx=ctx, param=param) from None
    return value


# Click does not printf-format help text, so a literal "%%" would be rendered
# verbatim.
_WRITE_MEMORY_HELP = (
    "Memory limit for streaming writes (e.g., '512MB', '2GB'). "
    "Default: 50% of the memory ceiling -- physical RAM, or the container or "
    "Slurm job cap when lower."
)


def write_memory_option(func=None, *, help: str | None = None):
    """Add --write-memory, usable bare or called with ``help=``.
    Override ``help`` where the limit does not govern a write, as in ``gpio extract bigquery``.
    """
    if func is None:
        return lambda inner: write_memory_option(inner, help=help)
    return click.option(
        "--write-memory",
        type=str,
        default=None,
        callback=_validate_write_memory,
        help=help or _WRITE_MEMORY_HELP,
    )(func)


def any_extension_option(func):
    """Add --any-extension, which allows output files without a .parquet extension."""
    return click.option(
        "--any-extension",
        is_flag=True,
        help="Allow output file without .parquet extension",
    )(func)


def aws_profile_option(func):
    """Add hidden --aws-profile option (now a global option)."""
    return click.option(
        "--aws-profile",
        help="AWS profile name for S3 operations",
        hidden=True,
    )(func)


def s3_endpoint_options(func):
    """Add the hidden per-command ``--s3-endpoint``/``--s3-region``/``--s3-no-ssl`` trio.
    They override the root group's values for one command, and must be spelled the same.
    """
    func = click.option(
        "--s3-no-ssl",
        is_flag=True,
        help="Disable SSL for S3 endpoint (use HTTP instead of HTTPS)",
        hidden=True,
    )(func)
    func = click.option(
        "--s3-region",
        help="S3 region (default: us-east-1 when using custom endpoint)",
        hidden=True,
    )(func)
    return click.option(
        "--s3-endpoint",
        help="Custom S3-compatible endpoint (e.g., 'minio.example.com:9000')",
        hidden=True,
    )(func)


#: The Click parameters the remote packer takes. ``profile`` is absent on purpose: in ``check``
#: and ``benchmark``, ``--profile`` is not a credential.
REMOTE_OPTION_PARAMS = (
    "aws_profile",
    "s3_endpoint",
    "s3_region",
    "s3_no_ssl",
)


def pack_remote_options(func):
    """Hand a command one ``remote`` (a ``RemoteOptions``) instead of its remote flags.
    Put it below every Click option. ``activate_remote`` layers it over the root group's flags.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        params = {name: kwargs.pop(name) for name in REMOTE_OPTION_PARAMS if name in kwargs}
        return func(*args, remote=RemoteOptions.from_cli(**params), **kwargs)

    return wrapper


def remote_options(func):
    """Declare ``--aws-profile`` and hand the command one packed ``remote``.
    For an S3-compatible store, add :func:`s3_endpoint_options` above it.
    """
    return aws_profile_option(pack_remote_options(func))


def bbox_option(func):
    """
    Add --add-bbox option to a command.

    Automatically adds bbox column and metadata if missing.
    """
    return click.option(
        "--add-bbox", is_flag=True, help="Automatically add bbox column and metadata if missing."
    )(func)


def prefix_option(func):
    """Add --prefix, a partition filename prefix: ``--prefix fields`` gives fields_USA.parquet."""
    return click.option(
        "--prefix",
        help="Custom prefix for partition filenames (e.g., 'fields' → fields_USA.parquet)",
    )(func)


def geoparquet_version_option(func):
    """Add --geoparquet-version option to a command.
    Unset, it keeps 2.0, writes 1.x as 1.1, writes bare native geo types as 2.0, else 1.1.
    """
    return click.option(
        "--geoparquet-version",
        type=click.Choice(["1.0", "1.1", "1.1-geoarrow", "2.0", "parquet-geo-only"]),
        default=None,
        help="GeoParquet version to write (1.0, 1.1, 1.1-geoarrow, 2.0, parquet-geo-only). "
        "Auto-detects from input if not specified: preserves 2.0; 1.x inputs "
        "write 1.1; bare native geo types upgrade to 2.0; defaults to 1.1.",
    )(func)


def write_strategy_option(func):
    """Add --write-strategy option to a command.
    A write that needs no metadata rewrite uses a plain DuckDB COPY TO whatever the setting.
    """
    return click.option(
        "--write-strategy",
        type=click.Choice(["duckdb-kv", "in-memory", "streaming", "disk-rewrite"]),
        default="duckdb-kv",
        help="Write strategy for geo metadata. "
        "duckdb-kv (default): DuckDB COPY with native metadata (fastest). "
        "in-memory: load full dataset into memory. "
        "streaming: constant memory usage. "
        "disk-rewrite: reliable fallback.",
    )(func)


def partition_options_base(func):
    """Add base partitioning options to a command (without directory sub-partitioning)."""
    func = click.option(
        "--hive", is_flag=True, help="Use Hive-style partitioning in output folder structure"
    )(func)
    func = overwrite_option(func, help_text="Overwrite existing partition files")
    func = click.option(
        "--preview",
        is_flag=True,
        help="Analyze and preview partitions without creating files (dry-run)",
    )(func)
    func = click.option(
        "--preview-limit",
        default=15,
        type=int,
        help="Number of partitions to show in preview (default: 15)",
    )(func)
    func = click.option(
        "--force",
        is_flag=True,
        help="Force partitioning even if analysis detects potential issues",
    )(func)
    func = click.option(
        "--skip-analysis",
        is_flag=True,
        help="Skip partition strategy analysis (for performance-sensitive cases)",
    )(func)
    func = prefix_option(func)
    return func


def where_option(func):
    """Add the ``--where`` row-filter option (same wording as `gpio extract`)."""
    return click.option(
        "--where",
        help="DuckDB WHERE clause for filtering rows. Column names with special "
        'characters need double quotes in SQL (e.g., "crop:name"). Shell escaping varies.',
    )(func)


def spatial_filter_options(func):
    """Add the ``--bbox``/``--geometry``/``--use-first-geometry`` spatial filter
    options (same wording as `gpio extract`; pair with :func:`where_option`)."""
    func = click.option(
        "--use-first-geometry",
        is_flag=True,
        help="Use first geometry if FeatureCollection contains multiple",
    )(func)
    func = click.option(
        "--geometry",
        help="Geometry filter: GeoJSON, WKT, @filepath, or - for stdin",
    )(func)
    func = click.option(
        "--bbox",
        help="Bounding box filter: xmin,ymin,xmax,ymax",
    )(func)
    return func


def metric_nodata_option(func):
    """Add the ``--metric-nodata`` NoData sentinel option for aggregate commands."""
    return click.option(
        "--metric-nodata",
        default=None,
        help='NoData sentinel value(s) in --metric columns, e.g. "-999" or "-999,-9999" '
        '("nan" matches NaN). Mapped to NULL before sum/avg/min/max; count is unaffected.',
    )(func)


def bucket_point_options(func):
    """Add the ``--bucket-point`` / ``--bbox-column`` keying options."""
    func = click.option(
        "--bbox-column",
        default=None,
        help="Bbox covering column for --bucket-point bbox (auto-detected if omitted).",
    )(func)
    func = click.option(
        "--bucket-point",
        default="geometry",
        help="Where the bucketing point comes from: 'geometry' (centroid, default), "
        "'bbox' (center of a bbox covering column -- skips reading the geometry "
        "column), or the name of an existing point column.",
    )(func)
    return func


def breakdown_metric_option(func):
    """Add ``--breakdown-metric``: what each breakdown pivot column holds."""
    return click.option(
        "--breakdown-metric",
        default=None,
        help='What each breakdown column holds: "count" (default), or "sum:col" / '
        '"min:col" / "max:col" for a weighted pivot named <func>_<col>_<value>.',
    )(func)


def grid_aggregate_options(func):
    """Add the options shared by `gpio process aggregate <grid>` commands.
    Each command declares its own ``--resolution``, since the valid range differs per grid.
    """
    func = bucket_point_options(func)
    func = where_option(func)
    func = click.option(
        "--out-geometry",
        type=click.Choice(["polygon", "centroid", "both", "none"]),
        default="polygon",
        help="Output geometry per cell (default: polygon).",
    )(func)
    func = breakdown_metric_option(func)
    func = click.option(
        "--breakdown-limit",
        type=int,
        default=20,
        help="Max breakdown values before remainder rolls into the other bucket (default: 20).",
    )(func)
    func = click.option(
        "--breakdown",
        default=None,
        help="Categorical column to pivot count by (one count_<value> column each).",
    )(func)
    func = metric_nodata_option(func)
    func = click.option(
        "--metric",
        default=None,
        help='Numeric rollups, e.g. "sum:area_ha,avg:yield". Bare column = sum. '
        '"pct_cell:<column>" writes pct_<column>: the percent of the cell covered '
        "by a per-feature area in m2 (emits sum_<column> with it).",
    )(func)
    func = click.option(
        "--max-cells",
        type=int,
        default=500000,
        help="Maximum output cells when using --auto (default: 500000).",
    )(func)
    func = click.option(
        "--target-per-cell",
        type=int,
        default=10000,
        help="Target features per cell when using --auto (default: 10000).",
    )(func)
    func = click.option("--auto", is_flag=True, help="Auto-select resolution from data size.")(func)
    func = aggregate_memory_option(func)
    return _pack_aggregate_options(func)


#: The Click parameter feeding each ``AggregateOptions`` field.
_AGGREGATE_OPTION_PARAMS = {
    "metric": "metric",
    "metric_nodata": "metric_nodata",
    "breakdown": "breakdown",
    "breakdown_limit": "breakdown_limit",
    "breakdown_metric": "breakdown_metric",
    "out_geometry": "out_geometry",
    "where": "where",
    "bucket_point": "bucket_point",
    "bbox_column": "bbox_column",
    "memory_limit": "write_memory",
}


def _pack_aggregate_options(func):
    """Hand the command one ``aggregate_options`` instead of ten parameters."""

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        fields = {name: kwargs.pop(param) for name, param in _AGGREGATE_OPTION_PARAMS.items()}
        return func(*args, aggregate_options=AggregateOptions(**fields), **kwargs)

    return wrapper


#: The Click parameters a write command's flags arrive as; the packer takes them.
WRITE_OPTION_PARAMS = (
    "compression",
    "compression_level",
    "row_group_size",
    "row_group_size_mb",
    "write_memory",
    "geoparquet_version",
    "write_strategy",
)


def pack_write_options(func):
    """Hand a write command one ``write`` (a ``WriteOptions``) instead of its write flags.
    Put it directly above the ``def``: a packer listed above it takes its own flags first.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        params = {name: kwargs.pop(name) for name in WRITE_OPTION_PARAMS if name in kwargs}
        if "row_group_size_mb" in params:
            params["row_group_size_mb"] = parse_row_group_options(
                params.get("row_group_size"), params["row_group_size_mb"]
            )
        return func(*args, write=WriteOptions.from_cli(**params), **kwargs)

    return wrapper


#: ``--write-memory`` for the aggregate/overview commands, where the value bounds the scan, the
#: spatial join and the GROUP BY rather than a streaming write.
_AGGREGATE_MEMORY_HELP = (
    "Memory limit for the aggregation (e.g., '512MB', '2GB'). "
    "Default: 50% of the memory ceiling -- physical RAM, or the container or "
    "Slurm job cap when lower."
)


def aggregate_memory_option(func):
    """Add --write-memory to a command whose DuckDB work is a query, not a write."""
    return write_memory_option(func, help=_AGGREGATE_MEMORY_HELP)


def partition_options(func):
    """Add the base partition options plus --min-size and --in-place, for directory input."""
    func = partition_options_base(func)
    func = click.option(
        "--min-size",
        default=None,
        help="Only process files larger than this size when input is a directory (e.g., '100MB', '1GB')",
    )(func)
    func = click.option(
        "--in-place",
        is_flag=True,
        help="Replace original files with sub-partitions (requires directory input with --min-size)",
    )(func)
    return func


def allow_schema_diff_option(func):
    """Add --allow-schema-diff to a command that reads multi-file input.
    Separate from `partition_input_options` because the sorts take no `--hive-input`.
    """
    return click.option(
        "--allow-schema-diff",
        is_flag=True,
        help="Combine files with different schemas (fills NULL for missing columns). "
        "Default: strict schema matching (all files must have same schema).",
    )(func)


def partition_input_options(func):
    """Add --allow-schema-diff and --hive-input, for reading partitioned input data."""
    func = allow_schema_diff_option(func)
    func = click.option(
        "--hive-input",
        is_flag=True,
        help="Enable hive-style partitioning when reading input (adds partition columns to data). "
        "Auto-detected for directories with key=value subdirectories.",
    )(func)
    return func


#: The Click parameters the check packer takes. ``verbose``, ``strict``, ``check_all_files`` and
#: ``check_sample`` are deliberately absent: they are not check options.
CHECK_OPTION_PARAMS = (
    "profile",
    "sample_rows",
    "all_rows",
    "random_sample_size",
    "limit_rows",
    "sample_size",
    "fix",
    "fix_output",
    "no_backup",
    "overwrite",
)


def check_fix_options(*, help_text: str):
    """Add the ``--fix`` / ``--fix-output`` / ``--no-backup`` / ``--overwrite`` set.
    *help_text* is ``--fix``'s own help, which differs per command.
    """

    def decorate(func):
        func = overwrite_option(func)
        func = click.option(
            "--no-backup",
            is_flag=True,
            help="Skip .bak backup when fixing",
        )(func)
        func = click.option(
            "--fix-output",
            type=click.Path(),
            help="Write fixes here, leaving input untouched (default: fix in place with .bak backup)",
        )(func)
        return click.option("--fix", is_flag=True, help=help_text)(func)

    return decorate


def check_profile_option(func):
    """Add ``--profile``: the use-case band a check judges against, such as ``web``.
    It is not an AWS profile; ``--aws-profile`` is the credential.
    """
    from geoparquet_io.core.check_parquet_structure import CheckProfile

    return click.option(
        "--profile",
        type=click.Choice([c.value for c in CheckProfile], case_sensitive=False),
        required=False,
        default=None,
        help="Check best practices for specific use case",
    )(func)


def spatial_sample_options(func):
    """Add ``--random-sample-size`` and ``--limit-rows``, the spatial-order check's bounds.
    ``core.check_options`` is imported inside, because it loads duckdb and ``--help`` must not.
    """
    from geoparquet_io.core.check_options import (
        DEFAULT_SPATIAL_LIMIT_ROWS,
        DEFAULT_SPATIAL_SAMPLE_PAIRS,
    )

    func = click.option(
        "--limit-rows",
        default=DEFAULT_SPATIAL_LIMIT_ROWS,
        show_default=True,
        help="Max rows for spatial order check",
    )(func)
    return click.option(
        "--random-sample-size",
        default=DEFAULT_SPATIAL_SAMPLE_PAIRS,
        show_default=True,
        help="Sample size for spatial order check",
    )(func)


def pack_check_options(func):
    """Hand a ``gpio check`` command one ``check`` (a ``CheckOptions``) instead of its flags.
    Put it directly above the ``def``, below every Click option decorator.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        from geoparquet_io.core.check_options import CheckOptions

        params = {name: kwargs.pop(name) for name in CHECK_OPTION_PARAMS if name in kwargs}
        return func(*args, check=CheckOptions.from_cli(**params), **kwargs)

    return wrapper


def check_partition_options(func):
    """Add --all-files and --sample-files, for check commands on partitioned data."""
    func = click.option(
        "--all-files",
        "check_all_files",  # Use different param name to avoid conflict with function names
        is_flag=True,
        help="For partitioned data: check every file in the partition.",
    )(func)
    func = click.option(
        "--sample-files",
        "check_sample",  # Keep param name for backwards compatibility
        type=int,
        default=None,
        help="For partitioned data: check first N files (default: check first file only).",
    )(func)
    return func


class GlobAwareCommand(click.Command):
    """Command that detects a shell-expanded glob and suggests the fix.
    Use :class:`SingleFileCommand` for a command that cannot read a glob.
    """

    # Override in subclass or check command context
    supports_glob = True

    # Default subcommands that should be omitted from hints
    # Maps parent group name to their default subcommand name
    DEFAULT_SUBCOMMANDS = {
        "check": "all",
        "convert": "geoparquet",
        "extract": "geoparquet",
        "inspect": "summary",
    }

    #: The parameters that may name the input file; the first one the command has
    #: is the file a non-Parquet answer names. Empty: the answer names no file.
    input_params: tuple[str, ...] = ()

    def invoke(self, ctx):
        """Invoke the command inside the same boundary the root group uses."""
        path = next(
            (
                ctx.params[name]
                for name in self.input_params
                if isinstance(ctx.params.get(name), str)
            ),
            None,
        )
        with error_boundary(path=path):
            return super().invoke(ctx)

    def make_context(self, info_name, args, parent=None, **extra):
        """Detect shell-expanded glob patterns and provide helpful errors."""
        # Count args that look like parquet files (not options)
        parquet_args = [a for a in args if a.endswith(".parquet") and not a.startswith("-")]

        # If more than 2 parquet files (input + output), likely shell-expanded glob
        if len(parquet_args) > 2:
            # Build full command path (e.g., "check all" instead of just "all")
            # Omits default subcommands for cleaner UX
            cmd_path = self._build_command_path(info_name, parent)

            if self.supports_glob:
                # Commands like extract that DO support globs
                raise click.UsageError(
                    f"Received {len(parquet_args)} parquet files as separate arguments.\n\n"
                    "This usually means the shell expanded a glob pattern.\n"
                    "Use quotes to pass the pattern to gpio:\n\n"
                    f'    gpio {cmd_path} "path/*.parquet" output.parquet'
                )
            else:
                # Commands like convert that DON'T support globs
                raise click.UsageError(
                    f"Received {len(parquet_args)} parquet files as separate arguments.\n\n"
                    f"The '{cmd_path}' command requires a single file.\n"
                    "To work with multiple files, first consolidate using:\n\n"
                    f'    gpio extract "path/*.parquet" consolidated.parquet\n\n'
                    f"Then run: gpio {cmd_path} consolidated.parquet ..."
                )

        return super().make_context(info_name, args, parent=parent, **extra)

    def _build_command_path(self, info_name, parent):
        """Build the full command path, like 'check all', from the parent context chain.
        A default subcommand is left out, so 'inspect summary' becomes 'inspect'.
        """
        parts = [info_name]
        ctx = parent
        while ctx is not None:
            # Skip the root 'gpio' command
            if ctx.parent is not None:
                parts.insert(0, ctx.info_name)
            ctx = ctx.parent

        # Check if the last part is a default subcommand and should be omitted
        if len(parts) >= 2:
            parent_name = parts[-2]
            subcommand_name = parts[-1]
            if self.DEFAULT_SUBCOMMANDS.get(parent_name) == subcommand_name:
                # Omit the default subcommand from the path
                parts = parts[:-1]

        return " ".join(parts)


class ParquetInputCommand(GlobAwareCommand):
    """A :class:`GlobAwareCommand` whose input is the ``parquet_file`` or ``input_file`` argument.
    An input that is not Parquet is named in the error.
    """

    input_params = ("parquet_file", "input_file")


class SingleFileCommand(GlobAwareCommand):
    """Command that requires a single input file (no glob/partition support)."""

    supports_glob = False


def _reject_single_file_only_options(
    partition_type: str,
    column_name: str | None,
    output_folder: str | None,
) -> None:
    """Fail loudly on options a directory --min-size run cannot honour.
    The rule and its wording live in core, shared with `ops.sub_partition_by_*`.
    """
    from geoparquet_io.core.sub_partition import (
        offending_single_file_only_options,
        single_file_only_option_message,
    )

    ignored = offending_single_file_only_options(partition_type, column_name, output_folder)
    if not ignored:
        return

    raise click.UsageError(single_file_only_option_message(partition_type, ignored))


def handle_directory_sub_partition(
    input_parquet: str,
    partition_type: str,
    min_size: str | None,
    *,
    preview: bool = False,
    column_name: str | None = None,
    output_folder: str | None = None,
    **run,
) -> bool:
    """Sub-partition a directory input; return False for a file, so the caller continues.
    Raises ``click.UsageError`` without --min-size, or on options that need a single file.
    """
    import os

    if not os.path.isdir(input_parquet):
        return False

    if not min_size:
        raise click.UsageError(
            "Directory input requires --min-size to specify which files to process"
        )

    _reject_single_file_only_options(partition_type, column_name, output_folder)

    from geoparquet_io.core.logging_config import info, progress, warn
    from geoparquet_io.core.sizing import bytes_to_mb, parse_size_string
    from geoparquet_io.core.sub_partition import plan_sub_partition, sub_partition_directory

    try:
        min_size_bytes = parse_size_string(min_size)
    except ValueError as e:
        raise click.UsageError(error_text(e)) from None

    if preview:
        # --preview shows the plan and changes nothing, even under --in-place.
        candidates = plan_sub_partition(input_parquet, partition_type, min_size_bytes)
        if not candidates:
            info(f"No files found exceeding {min_size} in {input_parquet}")
            return True

        progress(f"Would sub-partition {len(candidates)} file(s) by {partition_type}:")
        for candidate in candidates:
            size_mb = bytes_to_mb(candidate["size_bytes"])
            info(f"  {candidate['path']} ({size_mb:.1f}MB) -> {candidate['output_dir']}/")
        info("Preview only: no files were partitioned or removed.")
        return True

    try:
        result = sub_partition_directory(
            directory=input_parquet,
            partition_type=partition_type,
            min_size_bytes=min_size_bytes,
            **run,
        )
    except ValueError as e:
        raise click_error_for(e) from None

    if result["errors"]:
        # Per-file failures are only warned about, so without this the command would exit 0.
        for err in result["errors"]:
            warn(f"Error processing {err['file']}: {err['error']}")
        failed = len(result["errors"])
        raise click.ClickException(
            f"{failed} of {failed + result['processed']} file(s) failed to sub-partition; "
            f"see the errors above."
        )

    return True
