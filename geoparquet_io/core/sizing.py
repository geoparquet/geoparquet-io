"""Byte sizes as humans write them: the one parser and the one formatter.

Units are DuckDB's: ``MB`` is a power of 1000, ``MiB`` a power of 1024, a bare number is MB.
"""

from __future__ import annotations

import re

#: Bytes in one MB, for a bare number, ``--row-group-size-mb`` and every "MB" gpio reads.
BYTES_PER_MB = 10**6

#: Binary buffer thresholds use MiB explicitly, never MB.
BYTES_PER_MIB = 2**20

_UNITS = {
    "": BYTES_PER_MB,
    "B": 1,
    "BYTES": 1,
    **{f"{p}{suffix}": 1000 ** (i + 1) for i, p in enumerate("KMGTP") for suffix in ("", "B")},
    **{f"{p}IB": 1024 ** (i + 1) for i, p in enumerate("KMGTP")},
}
_SIZE_RE = re.compile(r"(\d+(?:\.\d+)?)\s*([A-Za-z]*)")


def _split_size(size_str: str) -> tuple[str, str]:
    """``(number, UPPER-CASED unit)`` of a non-blank size string; ``ValueError`` if not one."""
    match = _SIZE_RE.fullmatch(str(size_str).strip())
    unit = match.group(2).upper() if match else None
    if match is None or unit not in _UNITS:
        raise ValueError(
            f"Invalid size format: {size_str!r} (expected e.g. '512MB', '2GB', '1GiB'; "
            "KB/MB/GB are powers of 1000, KiB/MiB/GiB of 1024, a bare number is MB)"
        )
    return match.group(1), unit


def parse_size_string(size_str: str | None) -> int | None:
    """Bytes in a size string such as ``'256MB'``, ``'1GiB'``, ``'4.5 gb'`` or ``'128'`` (MB).

    Returns ``None`` for ``None`` or a blank string; anything else unparsable raises ``ValueError``.
    """
    if size_str is None or not str(size_str).strip():
        return None
    number, unit = _split_size(size_str)
    return int(float(number) * _UNITS[unit])


def normalize_size_string(size_str: str) -> str:
    """The canonical spelling of a size: ``'4.5 gb'`` -> ``'4.5GB'``, ``'512'`` -> ``'512MB'``.

    It parses back to the same byte count. ``ValueError`` if it is not a size.
    """
    number, unit = _split_size(size_str)
    if not unit:
        unit = "MB"
    elif unit.endswith("IB"):
        unit = f"{unit[0]}iB"
    return f"{number}{unit}"


def bytes_to_mb(size_bytes: float) -> float:
    """``size_bytes`` in MB (10**6 bytes)."""
    return size_bytes / BYTES_PER_MB


def mb_to_bytes(size_mb: float) -> int:
    """Bytes in ``size_mb`` MB (10**6 bytes each)."""
    return int(round(size_mb * BYTES_PER_MB))


# A size as current_setting() displays it: "2.7 GiB", "953.6 MiB".
_DISPLAYED_SIZE_RE = re.compile(r"^(\d+)\.(\d+) ([KMGT]iB)$")


def nudged_size(displayed: str) -> str | None:
    """A size that DuckDB displays back as ``displayed``; None if it is not a size.

    DuckDB truncates to one decimal, so restoring the displayed string itself drifts lower.
    """
    match = _DISPLAYED_SIZE_RE.match(displayed)
    if not match:
        return None
    whole, frac, unit = match.groups()
    return f"{whole}.{frac}5{unit}"


def displayed_size_max(displayed: str) -> str | None:
    """The largest size DuckDB would display as ``displayed``; None if it is not a size.

    DuckDB truncates to one decimal, so compare limits against the top of that range.
    """
    match = _DISPLAYED_SIZE_RE.match(displayed)
    if not match:
        return None
    whole, frac, unit = match.groups()
    step = 10 ** -len(frac)
    return f"{float(f'{whole}.{frac}') + step:.{len(frac)}f}{unit}"


#: The smallest memory limit gpio sets: below it DuckDB cannot hold a scan's buffers.
_MIN_MEMORY_LIMIT = 128 * 1024**2


def format_memory_limit(limit_bytes: int) -> str:
    """``limit_bytes`` as a DuckDB ``memory_limit`` value, in binary units with binary suffixes.

    One decimal of GiB at or above 1 GiB, else whole MiB, floored at 128 MiB.
    """
    limit_bytes = max(int(limit_bytes), _MIN_MEMORY_LIMIT)
    if limit_bytes >= 1024**3:
        return f"{limit_bytes / 1024**3:.1f}GiB"
    return f"{limit_bytes // 1024**2}MiB"


def format_size(size_bytes):
    """Bytes as a human-readable string for display, in 1000-based steps."""
    for unit in ["B", "KB", "MB", "GB"]:
        if size_bytes < 1000:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1000
    return f"{size_bytes:.2f} TB"
