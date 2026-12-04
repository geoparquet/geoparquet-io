"""
Shared Click decorators for common CLI parameters.

This module provides reusable decorators to ensure consistency across commands
and reduce code duplication.
"""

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

    Failures reach this point with no gpio frame willing to own them, and used
    to leave a raw Python traceback on the terminal -- an out-of-spill-space
    error with no ``TMPDIR`` line (#752), and a ``geo`` block DuckDB's Parquet
    reader refuses, on eleven commands whose paths never reached a per-site
    ``except`` (#983). :func:`~geoparquet_io.cli.exception_handler.cli_error_for`
    decides what is answered and what is not; the reasoning for where that line
    falls lives once, on
    :data:`~geoparquet_io.core.duckdb_utils.INPUT_FILE_DUCKDB_ERRORS`.

    This belongs on the *root* group rather than on a decorator, because every
    command can hit those failures: a per-command decorator was applied to
    four command modules, and ``gpio sort hilbert`` -- the worked example in the
    docs -- is not one of them. ``Group.invoke`` is the single funnel every
    subcommand passes through, so a command added tomorrow inherits this, and
    inner handlers are strictly inside it and still run first (#988's
    curved-geometry retry depends on that).

    A caveat worth naming: an ``IOException`` on a scratch file gpio itself
    minted -- partition staging, an ``add <index>`` intermediate -- is reported
    with the same line as one on the user's input, because the class is all the
    exception says. No live case has been constructed (apostrophe and
    glob-metacharacter paths behave identically with and without this boundary),
    and the message still names the path that failed, so it is a known,
    reasoned cost rather than an unnoticed one.

    Anything ``cli_error_for`` does not claim is re-raised untouched: a genuine
    gpio bug still gets its traceback.

    """

    def invoke(self, ctx):
        with error_boundary():
            return super().invoke(ctx)


def cli_size_mb(value: str | None, *, label: str) -> float | None:
    """A size option's value in MB, or ``None`` when it was not given.

    The one place a CLI size string becomes the MB float the cores take;
    :func:`parse_row_group_options` resolves ``--row-group-size-mb`` through
    it, and a command with a size option of its own (``gpio convert
    iceberg``'s ``--target-file-size-mb``) calls it directly rather than
    re-deriving the parse. *label* names the option in the usage error in the
    caller's own words -- "row group size" reads better than the flag does.

    Raises:
        click.UsageError: *value* is not a size (``'4.5gb'``, ``'512'`` and
            ``'1GiB'`` all are).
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
    """
    Parse and validate row group size options.

    Enforces mutual exclusivity between --row-group-size and --row-group-size-mb,
    and converts the size string to MB if provided.

    Args:
        row_group_size: Exact number of rows per row group (from --row-group-size)
        row_group_size_mb: Target size string like '256MB', '1GB' (from --row-group-size-mb)

    Returns:
        Row group size in MB as a float, or None if neither option provided.
        Note: When row_group_size (rows) is provided, this returns None since
        the caller should use row_group_size directly for row-based sizing.

    Raises:
        click.UsageError: If both options are provided or if size string is invalid
    """
    refuse_together(
        ("--row-group-size", row_group_size), ("--row-group-size-mb", row_group_size_mb)
    )

    return cli_size_mb(row_group_size_mb, label="row group size")


# ``--approx``'s default. ``gpio add kdtree`` and ``gpio partition kdtree`` both
# declare the option with this value, so the declarations import it from here
# rather than repeating the literal.
DEFAULT_KDTREE_APPROX = 100000

# Rows per partition targeted when the user asks for neither ``--partitions``
# nor ``--auto``, and the floor for a non-positive ``--auto``. Both commands
# quote it in ``--auto``'s help text, so they import it too.
DEFAULT_KDTREE_TARGET_ROWS = 120000


def refuse_together(first: tuple[str, Any], second: tuple[str, Any], *, end: str = "") -> None:
    """Refuse two options given together, in the one wording every command uses.

    Each argument is ``(flag, given)``; *given* is read for truth, so a caller
    states what "given" means for its option (a set flag, a value that is not
    ``None``, a source that is not ``ParameterSource.DEFAULT``).

    Raises:
        click.UsageError: ``"<first> and <second> are mutually exclusive<end>"``
            when both were given.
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
    """Resolve the four KD-tree sizing options into what the core layer takes.

    ``gpio add kdtree`` and ``gpio partition kdtree`` offer the same
    ``--partitions``/``--auto``/``--approx``/``--exact`` quartet with the same
    defaults, and each resolved it with its own copy of these rules. Since the
    command groups moved into separate modules the two copies no longer sit next
    to each other, so the shared wording of three ``UsageError`` messages had
    nothing keeping it in step.

    Args:
        partitions: ``--partitions``, an explicit power-of-two partition count.
        auto: ``--auto``, a target row count per partition.
        approx: ``--approx``, the sample size for approximate medians.
        exact: ``--exact``, computing medians over the full dataset instead.
        approx_source: where ``approx`` came from, as reported by
            ``ctx.get_parameter_source("approx")``. Any source but
            ``ParameterSource.DEFAULT`` counts as a supplied ``--approx`` --
            ``None`` (unknown) included, so an unwired caller fails closed
            rather than reviving the #951 quirk.

    Returns:
        ``(iterations, sample_size, auto_target)`` -- the recursion depth
        (``None`` in auto mode, where the core layer derives it), the sample size
        (``None`` when exact), and the auto target as ``("rows", n)`` (``None``
        when the partition count was explicit).

    Raises:
        click.UsageError: ``--partitions`` with ``--auto``, ``--exact`` with an
            ``--approx`` the user supplied, or a ``--partitions`` value that is
            not a power of two of at least 2.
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

    ``gpio process`` resolves an unset ZSTD level to ``PROCESS_ZSTD_LEVEL`` and
    everything else to the global 15 (#1299). Each default is asked of the
    owner, not typed or recomputed, so help text cannot drift from what the
    writers actually do -- the mistake #967 made with the row-group number.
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

    Each option's callback runs once its own value is known; whichever of the
    two Click processes second sees both, so the pair is checked before the
    command runs, against the range of the codec actually chosen (GZIP 1-9,
    ZSTD 1-22, BROTLI 1-11) rather than ZSTD's range for every codec.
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
    """
    Add compression-related options to a command.

    Adds:
    - --compression: Type of compression (ZSTD, GZIP, BROTLI, LZ4, SNAPPY, UNCOMPRESSED)
    - --compression-level: Compression level for formats that support it

    For a ``gpio process`` command use :func:`process_compression_options`
    instead, so the help names that group's lower ZSTD default.
    """
    return _add_compression_options(func, _compression_level_help("write"))


def process_compression_options(func):
    """``compression_options`` for the ``gpio process`` group.

    Identical options; the help names ZSTD 9 instead of 15, because these
    commands compute a whole table and then write it, and the write is a large
    share of their wall clock. The resolution itself lives in the cores
    (``core/compression.resolve_codec(..., context="process")``), so the Python API
    gets it too -- this decorator only keeps ``--help`` honest.
    """
    return _add_compression_options(func, _compression_level_help("process"))


def iceberg_compression_options(func):
    """``compression_options`` for ``gpio convert iceberg``.

    Identical options; the help names this path's own ZSTD default
    (:data:`~geoparquet_io.core.compression.ICEBERG_ZSTD_LEVEL`) rather than
    the global 15, for the reason that constant records -- an Iceberg table is
    a bulk publish step whose wall clock is entirely its write. Same job as
    :func:`process_compression_options`: keep ``--help`` honest about a
    default the core already resolves.
    """
    return _add_compression_options(func, _compression_level_help("iceberg"))


# Help text for --row-group-size. One string, because there is now one rule.
#
# It used to have two branches: the ``gpio sort`` family named
# ``DEFAULT_SORT_ROW_GROUP_ROWS`` and everybody else was told "the writer's own
# default applies (122,880 rows for DuckDB-backed writes)", because everybody
# else really did fall through to whichever writer they reached. The write
# facade (``core/parquet_writer.resolve_row_group_rows``) ended that: every
# write path now resolves through it, so both halves of that sentence became
# false in the same commit that made ``docs/guide/convert.md`` say 49,152 --
# the tool contradicting its own new docs, which is #967's shape.
#
# The number is imported rather than typed. ``tests/data/cli_surface.json``
# records Click's *declared* default, which stays ``None`` (a real Click default
# would collide with --row-group-size-mb and raise the mutually-exclusive usage
# error), so the help string is the only place the effective default is stated
# and ``test_write_facade_row_groups.py`` checks it on every command that
# offers the option.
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
    """
    Add row group sizing options to a command.

    Adds:
    - --row-group-size: Number of rows per row group
    - --row-group-size-mb: Target row group size in MB or with units (e.g., '256MB', '1GB')

    These options are mutually exclusive, and both declare ``None`` to Click: a
    real Click default would make ``--row-group-size-mb`` collide with it and
    raise the mutually-exclusive usage error. The effective default is resolved
    downstream by the write facade and stated in the help text, which is why
    that text is a constant here rather than a per-command argument -- one
    number, one owner, one sentence.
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
    """
    Add all output format options (compression + row groups + memory limit).

    This is a convenience decorator that combines compression_options, row_group_options,
    and write_memory_option. ``write_memory_help`` is forwarded to ``write_memory_option``
    for the one command where the limit governs a read rather than a write (see
    ``write_memory_option``).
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

    ``configure_verbose`` is also called from ~60 core functions that take a
    ``verbose`` argument, but always *inside* them -- so a command that fails
    before reaching one has left the logger at INFO, and everything the run was
    asked to say at DEBUG is dropped. Measured on a DuckDB-rejected input: of
    the eleven commands #983 covers, seven had reached a ``configure_verbose``
    call by the time they failed and four had not, so ``--verbose`` printed the
    boundary's hidden traceback on seven of them and nothing on the rest.

    A Click option callback runs during ``make_context`` for the subcommand,
    which is after the root group's ``setup_cli_logging(verbose=False)`` and
    before the command body -- the only point early enough to be unconditional.
    ``is_eager`` puts it ahead of any other callback that might log.

    Used as the ``callback`` of every ``--verbose`` flag; see
    :class:`ErrorBoundaryGroup` for what depends on it.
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
    """
    Add the one overwrite switch to a command.

    The switch every command hands to
    :func:`~geoparquet_io.core.file_utils.handle_output_overwrite`, which owns
    what an existing output means. Use it bare (``@overwrite_option``), or with
    ``help_text=`` where the command names what it replaces. The tile and
    overview commands spell it ``flag="--force", short="-f"``, after the
    tippecanoe switch they pass it on to; the owner's refusal names *flag*.
    """
    decls = (flag, short) if short else (flag,)

    def add(command):
        return click.option(*decls, is_flag=True, help=help_text)(command)

    return add(func) if func is not None else add


def limit_option(*, help: str):
    """``--limit``: the most rows (or features) a command returns, never negative.

    Each extract command words its own help; the type is the one rule, so a
    negative count is a usage error everywhere instead of reaching SQL as
    ``LIMIT -1`` (#1367 G13).
    """
    return click.option("--limit", type=click.IntRange(0, None), help=help)


def timeout_option(*, default: float, help: str, show_default: bool = False):
    """``--timeout``: per-request seconds for a service extract, any positive number.

    The default is the caller's: each service has its own budget (#1367 G13).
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

    Every ``--*-name`` option (and ``partition string --column``) ends up as a
    delimited SQL identifier. An empty value used to travel all the way into
    ``quote_identifier()`` and surface as a raw
    ``ValueError: cannot quote an empty SQL identifier`` traceback, after the
    command had already read the input file; a whitespace-only value was
    accepted outright and produced a column literally named ``'   '`` (#933).

    Failing here turns both into the usage error every other bad option value
    already raises -- ``sort quadkey --quadkey-name nope`` and
    ``partition string --column nope`` both exit 2 -- and it fails before any
    work starts. ``click.BadParameter`` names the offending flag itself, so the
    message does not have to repeat it.
    """
    if value is None:
        return None
    if not value.strip():
        raise click.BadParameter(
            "column name cannot be empty or whitespace-only", ctx=ctx, param=param
        )
    return value


def column_name_option(*param_decls, **kwargs):
    """``click.option`` for an option whose value names a column.

    Identical to :func:`click.option` except that the shared
    :func:`_validate_column_name` callback is wired up, so the whole
    ``--*-name`` family gets the guard from one place. Declaring a new
    column-naming option with this rather than a bare ``@click.option`` is what
    ``tests/test_cli_column_name_guard.py`` enforces.
    """
    kwargs.setdefault("callback", _validate_column_name)
    return click.option(*param_decls, **kwargs)


def _validate_column_list(ctx, param, value):
    """Reject a blank entry in an option carrying a comma-separated column list.

    The list-valued sibling of :func:`_validate_column_name`. ``--include-cols``
    and ``--exclude-cols`` are split on commas by each backend, and the entries
    become delimited SQL identifiers: ``gpio extract bigquery ... --include-cols
    '   '`` split to ``['']`` and raised a raw
    ``ValueError: cannot quote an empty SQL identifier`` traceback out of
    ``quote_identifier()`` (#969); ``gpio extract carto`` hit the same call one
    network round-trip later.

    #959 could not cover these with :func:`_validate_column_name` because that
    callback validates *the value*, and here the value is a list -- ``"id,,name"``
    is not blank but carries a blank entry.

    This layer owns blank entries only. Whether a non-blank name exists is a
    schema question, so it stays with whichever backend can see the schema
    (``core.extract.build_column_selection`` for parquet,
    ``core.column_selection.resolve_columns_against_schema`` for BigQuery,
    Carto and ArcGIS), which reports it as ``InvalidParameterError`` -- also
    exit 2. Catching blanks here matters even so: ``--dry-run`` builds the same
    SELECT without ever opening a connection, so there is no schema to check
    against.

    This callback is **not** the only blank-entry guard, and must not be treated
    as one: the Python API never goes through Click, so every backend also runs
    ``core.column_selection.split_column_list`` on the raw value (#980).

    A **wholly empty** value is not a blank entry, it is an unset option, and is
    normalised to ``None``. Every backend reads these options through
    ``split_column_list`` (``core/extract.py``, ``core/extract_bigquery.py``,
    ``core/carto.py``, ``core/arcgis.py``, ``core/pmtiles.py``), which keeps the
    ``[c.strip() for c in v.split(",")] if v else None`` semantics those call
    sites used to spell out, so ``""`` has always meant "not given" -- which is what
    ``--include-cols "$COLS"`` expands to when ``COLS`` is unset. Rejecting it
    would break working invocations without catching anything: ``"".split(",")``
    is ``[""]`` only because there is nothing there to name. ``"   "`` and
    ``"id,,name"`` are a different case -- both are truthy, so both reach
    ``quote_identifier()`` on main, and both stay rejected.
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
    """``click.option`` for an option whose value is a comma-separated column list.

    Identical to :func:`click.option` except that the shared
    :func:`_validate_column_list` callback is wired up. Declaring a new
    list-valued column option with this rather than a bare ``@click.option`` is
    what ``tests/test_cli_column_list_guard.py`` enforces.
    """
    kwargs.setdefault("callback", _validate_column_list)
    return click.option(*param_decls, **kwargs)


def repair_geometry_option(func):
    """
    Add --repair-geometry/--no-repair-geometry option to a command.

    Repairs invalid geometry with ST_MakeValid by default. Users who need to
    preserve invalid geometry exactly can opt out with --no-repair-geometry.
    """
    return click.option(
        "--repair-geometry/--no-repair-geometry",
        default=True,
        help=(
            "Repair invalid geometry with ST_MakeValid (default: on). "
            "Use --no-repair-geometry to preserve invalid geometry exactly."
        ),
    )(func)


def linearize_curves_options(func):
    """
    Add --linearize-curves/--no-linearize-curves and --max-angle-deg options.

    Curved geometries (CircularString through MultiSurface) cannot be
    represented in GeoParquet, so they are stroked into line segments by
    default. Users who want curved input to fail instead can opt out.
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

    The value is interpolated into DuckDB's ``SET memory_limit = '…'``, so
    validating here both blocks SQL injection and turns garbage input into a
    clean parameter error instead of a raw DuckDB ParserException traceback.
    One shared decorator means one place to fix.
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
    """
    Add --write-memory option to a command.

    Allows specifying the DuckDB memory limit for streaming writes.
    When set, DuckDB uses single-threaded mode for memory control.
    Accepts values like '512MB', '2GB', '4GB'.

    Usable bare (``@write_memory_option``) or called
    (``@write_memory_option(help="…")``). The ``help`` override exists for
    commands where the limit does not govern a write: ``gpio extract bigquery``
    writes through PyArrow and applies the value to the DuckDB scan instead
    (gpio #760). Overriding it there must not change any other command, so the
    default lives in ``_WRITE_MEMORY_HELP`` and is never mutated.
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
    """
    Add --any-extension option to a command.

    Allows output files without .parquet extension. By default, commands
    that write parquet files require the output to have a .parquet extension.
    """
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

    One definition, shared: a command that lets the caller point at an
    S3-compatible store must spell these three exactly as the root ``gpio``
    group does, or the same setting reads as two different features. The root
    group's values travel in ``ctx.obj``; these override them for one command
    (``cli._shared.activate_remote``).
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


#: The Click parameters a command's remote-access flags arrive as; the packer takes
#: them. ``profile`` is deliberately absent: ``gpio check --profile`` is a row-group
#: size band and ``gpio benchmark --profile`` turns profiling on, and neither is a
#: credential (see :meth:`RemoteOptions.from_cli`).
REMOTE_OPTION_PARAMS = (
    "aws_profile",
    "s3_endpoint",
    "s3_region",
    "s3_no_ssl",
)


def pack_remote_options(func):
    """Hand a command one ``remote`` (a ``RemoteOptions``) instead of its remote flags.

    The remote-access twin of :func:`pack_write_options` (#1436). Each command
    took ``aws_profile`` (and sometimes the ``s3_*`` trio) by name, forwarded
    them by name into ``_activate_s3``, and then read the resolved values back
    out of a dict -- four chances for a credential to be accepted and dropped.
    The command now receives one value and passes it on whole:
    ``with activate_remote(ctx, remote) as config:``.

    Put it directly above the ``def``, below every Click option decorator. It
    composes with the other packers in any order: each pops only its own
    parameters and passes the rest through.

    The root group's ``--aws-profile``/``--s3-*`` are *not* merged here -- they
    arrive in ``ctx.obj``, and ``cli._shared.activate_remote`` is the one place
    that layers the command's flags over them.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        params = {name: kwargs.pop(name) for name in REMOTE_OPTION_PARAMS if name in kwargs}
        return func(*args, remote=RemoteOptions.from_cli(**params), **kwargs)

    return wrapper


def remote_options(func):
    """Declare ``--aws-profile`` and hand the command one packed ``remote``.

    The decorator a command that only needs an AWS profile applies; one that
    also points at an S3-compatible store adds :func:`s3_endpoint_options`
    above it.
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
    """
    Add --prefix option to a partitioning command.

    Allows users to add a custom prefix to partition filenames.
    Example: --prefix fields → fields_USA.parquet
    """
    return click.option(
        "--prefix",
        help="Custom prefix for partition filenames (e.g., 'fields' → fields_USA.parquet)",
    )(func)


def geoparquet_version_option(func):
    """
    Add --geoparquet-version option to a command.

    Allows specifying the GeoParquet version for output files:
    - 1.0: GeoParquet 1.0 with WKB encoding
    - 1.1: GeoParquet 1.1 with WKB encoding
    - 1.1-geoarrow: GeoParquet 1.1 with native GeoArrow (nested-coordinate) encoding
      and no bbox column. Geometry is converted to native GeoArrow types from any
      input; columns mixing incompatible geometry types fall back to WKB.
    - 2.0: GeoParquet 2.0 with native Parquet geo types
    - parquet-geo-only: Native Parquet geo types without GeoParquet metadata

    If not specified, auto-detects from input: preserves 2.0, writes 1.1 for
    1.x inputs (1.0 upgrades to 1.1), upgrades bare native geo types to 2.0,
    defaults to 1.1.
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
    """
    Add --write-strategy option to a command.

    Allows specifying the write strategy for GeoParquet metadata writes:
    - duckdb-kv (default): Use DuckDB COPY TO with native KV_METADATA (fastest)
    - in-memory: Load entire dataset into memory, apply metadata, write once
    - streaming: Stream Arrow RecordBatches for constant memory usage
    - disk-rewrite: Write with DuckDB, then rewrite with PyArrow for metadata

    Note: When no metadata rewrite is needed (parquet-geo-only, some 2.0 ops),
    a plain DuckDB COPY TO is used regardless of this setting.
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
    """
    Add base partitioning options to a command (without directory sub-partitioning).

    Adds:
    - --preview: Analyze and preview without creating files
    - --preview-limit: Number of partitions to show in preview
    - --force: Override analysis warnings
    - --skip-analysis: Skip partition strategy analysis
    - --hive: Use Hive-style partitioning
    - --overwrite: Overwrite existing partition files
    - --prefix: Custom filename prefix
    """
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
    """Add the ``--bucket-point`` / ``--bbox-column`` keying options (#567)."""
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
    """Add ``--breakdown-metric``: what each breakdown pivot column holds (#1100).

    Shared by the grid commands and `aggregate admin`, so the wording stays in
    one place.
    """
    return click.option(
        "--breakdown-metric",
        default=None,
        help='What each breakdown column holds: "count" (default), or "sum:col" / '
        '"min:col" / "max:col" for a weighted pivot named <func>_<col>_<value>.',
    )(func)


def grid_aggregate_options(func):
    """Add the options shared by `gpio process aggregate <grid>` commands.

    Adds (the per-scheme ``--resolution`` is declared on each command, since its
    valid range differs between grids):
    - --auto, --target-per-cell, --max-cells
    - --metric, --metric-nodata, --breakdown, --breakdown-limit, --breakdown-metric
    - --out-geometry, --where, --bucket-point, --bbox-column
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
    """Hand the command one ``aggregate_options`` instead of ten parameters.

    The commands only forward these to the grid engine, so each took the ten
    values by name and passed them on by name. The options travel whole now.
    """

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

    Each command took the flags by name and forwarded them by name, and that is
    how a flag came to be accepted and then dropped (#627, #663). The command
    now passes ``**write.funnel_kwargs()`` to core, so a flag cannot be lost on
    the way (#761). Put it directly above the ``def``: a packer listed above it
    (``grid_aggregate_options``) takes its own flags first. ``--row-group-size``
    and ``--row-group-size-mb`` are refused together and the size string is
    converted to MB here.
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


#: ``--write-memory`` for the aggregate/overview commands. The value bounds the
#: scan, the spatial join and the GROUP BY -- where these commands spend their
#: memory -- rather than a streaming write, so the wording says so (#1179).
_AGGREGATE_MEMORY_HELP = (
    "Memory limit for the aggregation (e.g., '512MB', '2GB'). "
    "Default: 50% of the memory ceiling -- physical RAM, or the container or "
    "Slurm job cap when lower."
)


def aggregate_memory_option(func):
    """Add --write-memory to a command whose DuckDB work is a query, not a write."""
    return write_memory_option(func, help=_AGGREGATE_MEMORY_HELP)


def partition_options(func):
    """
    Add standard partitioning options to a command with directory sub-partitioning support.

    Adds all base partition options plus:
    - --min-size: Only process files larger than this size (for directory input)
    - --in-place: Replace original files with sub-partitions
    """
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

    One definition, shared: `extract` and the two sorts that accept a directory
    (`sort column`, `sort quadkey`) must spell this flag and its help text
    identically, or the same opt-in reads as two different features (#867).
    The sorts take no `--hive-input`, so this is a separate decorator rather
    than part of `partition_input_options`.
    """
    return click.option(
        "--allow-schema-diff",
        is_flag=True,
        help="Combine files with different schemas (fills NULL for missing columns). "
        "Default: strict schema matching (all files must have same schema).",
    )(func)


def partition_input_options(func):
    """
    Add options for reading partitioned input data.

    Adds:
    - --allow-schema-diff: Combine files with different schemas (fills NULL for missing columns)
    - --hive-input: Explicitly enable hive partitioning on input
    """
    func = allow_schema_diff_option(func)
    func = click.option(
        "--hive-input",
        is_flag=True,
        help="Enable hive-style partitioning when reading input (adds partition columns to data). "
        "Auto-detected for directories with key=value subdirectories.",
    )(func)
    return func


#: The Click parameters a ``gpio check`` command's check flags arrive as; the packer
#: takes them. ``verbose``, ``strict``, ``check_all_files`` and ``check_sample`` are
#: deliberately absent -- see :mod:`geoparquet_io.core.check_options`.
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

    One definition, shared: five ``gpio check`` commands carried their own copy
    of this set, so the help text of ``--fix-output`` and ``--no-backup`` had to
    be kept identical by hand. Only ``--fix``'s own help differs per command --
    what it repairs -- so that is the one argument (#1436).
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
    """Add ``--profile``: the use-case band a check judges against.

    Not an AWS profile. ``--aws-profile`` is the credential (see
    ``pack_remote_options``); this names a best-practice band such as ``web``.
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

    Both defaults come from ``core.check_options``, the one owner of the
    numbers, so the Click default and the Python API's resolved default cannot
    drift apart. Fetched inside the function, as ``check_profile_option`` fetches
    ``CheckProfile``: ``core.check_options`` reaches ``check_bbox_values`` and
    duckdb behind it, and importing this module is how ``gpio --help`` picks a
    command.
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

    The check-concern twin of :func:`pack_write_options` and
    :func:`pack_remote_options` (#1436). Each command took the size band, the
    sample bounds and the repair selection by name and forwarded them by name
    through ``begin_check_run`` and four ``*_impl`` helpers, which is how
    ``--sample-rows`` and friends came to be accepted and then dropped (#627,
    #663). The command now receives one value and passes it on whole.

    Put it directly above the ``def``, below every Click option decorator. It
    composes with the other packers in any order: each pops only its own
    parameters and passes the rest through.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        from geoparquet_io.core.check_options import CheckOptions

        params = {name: kwargs.pop(name) for name in CHECK_OPTION_PARAMS if name in kwargs}
        return func(*args, check=CheckOptions.from_cli(**params), **kwargs)

    return wrapper


def check_partition_options(func):
    """
    Add options for check commands on partitioned data.

    Adds:
    - --all-files: Check every file in partition
    - --sample-files: Check first N files
    """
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
    """
    Command that detects shell-expanded glob patterns and provides helpful errors.

    When a shell expands a glob pattern (e.g., *.parquet) before passing it to
    the CLI, the command receives multiple file arguments instead of a single
    pattern. This class detects that situation and provides a helpful error
    message suggesting the user quote their glob pattern.

    For commands that support glob patterns (like extract), it suggests quoting.
    For commands that don't (like convert), it suggests using gpio extract first.

    Failures from core functions are translated here by ``error_boundary``, the
    same boundary the root ``ErrorBoundaryGroup`` uses.

    Usage:
        @cli.command(cls=GlobAwareCommand)
        def my_command(...):
            ...

        # For single-file commands:
        @cli.command(cls=SingleFileCommand)
        def convert_command(...):
            ...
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
        """Build full command path like 'check all' from parent context chain.

        Omits default subcommands for cleaner user-facing hints.
        For example, 'inspect summary' becomes just 'inspect' since
        'summary' is the default subcommand.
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
    """A :class:`GlobAwareCommand` whose input is the ``parquet_file`` (or ``input_file``) argument.

    A file that is not Parquet is answered by name ("The file 'x.parquet' has a
    .parquet extension but is not a valid Parquet file...").
    """

    input_params = ("parquet_file", "input_file")


class SingleFileCommand(GlobAwareCommand):
    """
    Command that requires a single input file (no glob/partition support).

    Use this for commands like convert, sort, add that don't support
    multiple input files natively.
    """

    supports_glob = False


def _reject_single_file_only_options(
    partition_type: str,
    column_name: str | None,
    output_folder: str | None,
) -> None:
    """Fail loudly on options a directory --min-size run cannot honour (#790).

    The rule and its wording live in core, so `ops.sub_partition_by_*` refuses
    the same arguments for the same stated reason (#811); only the spelling of
    the argument names differs between the two front doors.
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
    """
    Handle directory input with --min-size for partition commands.

    This function checks if the input is a directory and processes it with
    sub_partition_directory if --min-size is provided. It's extracted as a
    shared helper to avoid code duplication across partition commands.

    Args:
        input_parquet: Path to input file or directory
        partition_type: Type of partition ("a5", "h3", "s2", "quadkey")
        min_size: Size threshold string (e.g., "100MB") or None
        preview: List the files that would be processed and stop
        column_name: Index column name from the command's --<index>-name option
        output_folder: OUTPUT_FOLDER argument, if the user supplied one
        run: Everything else ``core.sub_partition.sub_partition_directory`` takes
            (the resolution or level, ``in_place``, ``hive``, ``overwrite``,
            ``verbose``, ``force``, ``skip_analysis``, ``write``, the auto
            options), forwarded as given

    Returns:
        True if directory was handled, False if it's a file (continue to single-file logic)

    Raises:
        click.UsageError: If directory input provided without --min-size, or with
            options that only apply to single-file partitioning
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
        # --preview used to be accepted, ignored, and the originals deleted
        # anyway under --in-place (#790). Show the plan and change nothing.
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
        # Every per-file failure was caught and warned about, so without this the
        # command printed errors, partitioned nothing and still exited 0 (#778).
        for err in result["errors"]:
            warn(f"Error processing {err['file']}: {err['error']}")
        failed = len(result["errors"])
        raise click.ClickException(
            f"{failed} of {failed + result['processed']} file(s) failed to sub-partition; "
            f"see the errors above."
        )

    return True
