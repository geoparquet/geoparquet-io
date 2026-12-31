"""The one codec list and the one level policy every write path resolves through."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.logging_config import warn

#: The codecs gpio writes, by canonical name. Both encoders write ``LZ4`` as Parquet's
#: ``LZ4_RAW``, so ``LZ4_RAW`` itself is not a name gpio accepts.
ALLOWED_CODECS = ("ZSTD", "GZIP", "BROTLI", "LZ4", "SNAPPY", "UNCOMPRESSED")

#: Spellings accepted for a canonical codec. ``none`` is pyarrow's name for
#: ``UNCOMPRESSED``; both mean the same codec everywhere.
CODEC_ALIASES = {"NONE": "UNCOMPRESSED"}

#: Every name :func:`resolve_codec` accepts, canonical names first.
ACCEPTED_CODEC_NAMES = ALLOWED_CODECS + tuple(CODEC_ALIASES)

#: The codec an unset name resolves to.
DEFAULT_CODEC = "ZSTD"

#: Footer codec names that are another spelling of a codec gpio writes:
#: DuckDB reports pyarrow's and its own ``LZ4`` output as ``LZ4_RAW``.
_FOOTER_ALIASES = {"LZ4_RAW": "LZ4"}

#: One ``(min, max, default)`` per codec that takes a level. An unset level
#: resolves from here, so this is where the global default is written down.
COMPRESSION_RANGES = {
    "GZIP": (1, 9, 6),
    "ZSTD": (1, 22, 15),
    "BROTLI": (1, 11, 11),
}

#: The widest level any codec takes; the CLI's first bound before the codec
#: is known.
MAX_COMPRESSION_LEVEL = max(hi for _, hi, _ in COMPRESSION_RANGES.values())

#: What the ``gpio process`` commands resolve an unset *ZSTD* level to, in place of 15: their
#: write is most of the wall clock, and 9 is several times faster for under 5% more bytes.
PROCESS_ZSTD_LEVEL = 9

#: The level DuckDB's Parquet ``COPY`` writes for a codec it takes no level for. Keep the
#: defaults in :data:`COMPRESSION_RANGES` equal, so COPY and pyarrow writes match.
DUCKDB_COPY_FIXED_LEVELS = {"GZIP": 6, "BROTLI": 11}

#: ``gpio process`` defaults, where they differ from :data:`COMPRESSION_RANGES`.
_PROCESS_DEFAULTS = {"ZSTD": PROCESS_ZSTD_LEVEL}

#: What ``gpio convert iceberg`` resolves an unset *ZSTD* level to: the COPY is the whole
#: command, so it takes the same speed-for-size trade as :data:`PROCESS_ZSTD_LEVEL`.
ICEBERG_ZSTD_LEVEL = PROCESS_ZSTD_LEVEL

WriteContext = Literal["write", "process", "pmtiles-chunk", "overview-level", "iceberg"]
_CONTEXTS = ("write", "process", "pmtiles-chunk", "overview-level", "iceberg")


def _invalid_codec(name) -> InvalidParameterError:
    return InvalidParameterError(
        "compression",
        f"Invalid compression '{name}'. Must be one of: {', '.join(ALLOWED_CODECS)}",
    )


def _check_level(codec: str, level) -> None:
    """Refuse a level the codec cannot take; the level is formatted into SQL."""
    if codec not in COMPRESSION_RANGES:
        if level is not None:
            raise InvalidParameterError("compression_level", f"{codec} takes no level")
        return
    # ``bool`` is an ``int`` subclass. Anything but an int is refused, never interpolated:
    # ``COMPRESSION_LEVEL`` takes no parameter binding.
    if isinstance(level, bool) or not isinstance(level, int):
        raise InvalidParameterError(
            "compression_level", f"expected an integer level, got {level!r}"
        )
    min_level, max_level, _ = COMPRESSION_RANGES[codec]
    if not min_level <= level <= max_level:
        raise InvalidParameterError(
            "compression_level",
            f"{codec} compression level must be between {min_level} and {max_level}, got {level}",
        )


#: ``(codec, level)`` pairs already warned about by :meth:`ResolvedCodec.duckdb_copy_options`.
_WARNED_COPY_LEVELS: set[tuple[str, int | None]] = set()


@dataclass(frozen=True)
class ResolvedCodec:
    """A validated codec and the level one write uses with it, built by :func:`resolve_codec`.
    Both are interpolated into SQL. ``level`` is ``None`` exactly when the codec takes none.
    """

    name: str
    level: int | None

    def __post_init__(self) -> None:
        if self.name not in ALLOWED_CODECS:
            raise _invalid_codec(self.name)
        _check_level(self.name, self.level)

    @property
    def description(self) -> str:
        """``ZSTD:15`` for a levelled codec, the bare name otherwise."""
        return self.name if self.level is None else f"{self.name}:{self.level}"

    @property
    def copy_level(self) -> int | None:
        """The level a DuckDB ``COPY`` with these clauses actually writes.
        GZIP and BROTLI write DuckDB's fixed level, whatever was asked.
        """
        return DUCKDB_COPY_FIXED_LEVELS.get(self.name, self.level)

    @property
    def copy_description(self) -> str:
        """:attr:`description` with the level a DuckDB ``COPY`` writes (``GZIP:6``)."""
        return self.name if self.copy_level is None else f"{self.name}:{self.copy_level}"

    def duckdb_copy_options(self) -> list[str]:
        """The ``COMPRESSION`` (and ``COMPRESSION_LEVEL``) clauses of a ``COPY``.
        DuckDB takes a level for ZSTD only; omitting it there means DuckDB's 3, not gpio's default.
        """
        options = [f"COMPRESSION {self.name}"]
        if self.name == "ZSTD":
            options.append(f"COMPRESSION_LEVEL {self.level}")
        elif self.copy_level != self.level and (self.name, self.level) not in _WARNED_COPY_LEVELS:
            # Once per codec and level per process: a per-partition write would
            # otherwise repeat it for every file.
            _WARNED_COPY_LEVELS.add((self.name, self.level))
            warn(
                f"DuckDB writes {self.name} at level {self.copy_level} on this path, "
                f"not {self.level}: its COPY takes a level for ZSTD only."
            )
        return options

    def pyarrow_kwargs(self) -> dict:
        """``compression`` (and ``compression_level``) for a pyarrow writer.
        The level is always passed for a levelled codec: an omitted one is pyarrow's own (ZSTD 1).
        """
        kwargs: dict = {"compression": None if self.name == "UNCOMPRESSED" else self.name.lower()}
        if self.level is not None:
            kwargs["compression_level"] = self.level
        return kwargs


def _canonical_codec(name: str | None) -> str:
    if name is None:
        return DEFAULT_CODEC
    if not isinstance(name, str) or name.upper() not in ACCEPTED_CODEC_NAMES:
        raise _invalid_codec(name)
    upper = name.upper()
    return CODEC_ALIASES.get(upper, upper)


def _default_level(codec: str, context: WriteContext) -> int | None:
    if codec not in COMPRESSION_RANGES:
        return None
    if context in ("pmtiles-chunk", "overview-level") and codec == "ZSTD":
        # Transient files: tippecanoe reads a chunk once, the overview writer a sorted level.
        return 3
    if context in ("process", "iceberg"):
        # ICEBERG_ZSTD_LEVEL *is* PROCESS_ZSTD_LEVEL, so one branch serves both.
        return _PROCESS_DEFAULTS.get(codec, COMPRESSION_RANGES[codec][2])
    return COMPRESSION_RANGES[codec][2]


def resolve_codec(
    name: str | None,
    level: int | None,
    *,
    context: WriteContext,
    verbose: bool = False,
) -> ResolvedCodec:
    """Validate a codec and level once and resolve them for one write; None means the default.
    Raises InvalidParameterError on an unknown codec (``LZ4_RAW`` included) or a bad level.
    """
    if context not in _CONTEXTS:
        raise ValueError(f"context must be one of {_CONTEXTS}, got {context!r}")
    codec = _canonical_codec(name)
    if codec not in COMPRESSION_RANGES:
        if verbose and level is not None and codec != "UNCOMPRESSED":
            warn(f"Note: {codec} does not support compression levels. Ignoring level {level}.")
        return ResolvedCodec(codec, None)
    return ResolvedCodec(codec, _default_level(codec, context) if level is None else level)


def codec_from_footer(
    footer_codec: str | None, level: int | None, *, context: WriteContext = "write"
) -> ResolvedCodec:
    """The codec a rewrite keeps, given the name a Parquet footer reports.
    ``LZ4_RAW`` reads as ``LZ4``; an unwritable or missing name falls to the default.
    """
    upper = (footer_codec or "").upper()
    upper = _FOOTER_ALIASES.get(upper, upper)
    return resolve_codec(upper if upper in ACCEPTED_CODEC_NAMES else None, level, context=context)


def print_copy_dry_run(
    query: str,
    output_parquet: str,
    compression: str | None,
    compression_level: int | None,
    row_group_rows: int,
) -> None:
    """Print the dry run of a ``COPY ... TO`` write with the clauses and level gpio really writes.
    The RAW output path is escaped here, so the printed SQL is valid to paste.
    """
    from geoparquet_io.core.duckdb_utils import sql_path
    from geoparquet_io.core.logging_config import info, progress

    codec = resolve_codec(compression, compression_level, context="write")
    progress(
        f"COPY ({query.strip()})\nTO {sql_path(output_parquet)}\n"
        f"(FORMAT PARQUET, {', '.join(codec.duckdb_copy_options())}, "
        f"ROW_GROUP_SIZE {row_group_rows});"
    )
    info(f"\n-- Note: Using {codec.copy_description} compression")
