"""Column-name lookup, validation and exclusion shared by every ``gpio extract`` backend."""

from __future__ import annotations

import re
import string
from collections.abc import Iterable

from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.logging_config import warn

__all__ = [
    "exclude_columns",
    "find_column",
    "fold",
    "has_column",
    "join_column_list",
    "matching_columns",
    "refuse_case_twins",
    "reject_blank_column_entries",
    "resolve_columns_against_schema",
    "same_column",
    "split_column_list",
    "unique_name",
]

# DuckDB folds identifiers over ASCII only: "HEIGHT" binds to a `Height` column, but
# "STRASSE" does not bind to `straße`. Lookups must follow the same rule.
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def fold(name: str) -> str:
    """``name`` as DuckDB's binder compares it: ASCII letters lowered, the rest kept."""
    return str(name).translate(_ASCII_LOWER)


def matching_columns(name: str, columns: Iterable[str]) -> list[str]:
    """Every column that is ``name`` to DuckDB's binder, in ``columns`` order.

    Includes case twins: ``id`` against ``id`` and ``ID`` returns both.
    """
    folded = fold(name)
    return [col for col in (str(c) for c in columns) if fold(col) == folded]


def find_column(name: str, columns: Iterable[str], *, option_name: str = "column") -> str | None:
    """The column ``name`` means, in the schema's spelling, or None when there is none.

    Case twins raise InvalidParameterError, even on an exact match: DuckDB cannot tell them apart.
    """
    found = matching_columns(name, columns)
    if len(found) > 1:
        raise InvalidParameterError(
            option_name,
            f"Ambiguous column name: {name} matches {', '.join(sorted(found))}; names that "
            "differ only in case cannot be told apart. Rename one of the columns.",
        )
    return found[0] if found else None


def has_column(columns: Iterable[str], name: str) -> bool:
    """Whether ``name`` is a column, as DuckDB would resolve it (a case twin counts)."""
    return bool(matching_columns(name, columns))


def same_column(left: str, right: str) -> bool:
    """Whether two spellings name one column to DuckDB's binder."""
    return fold(left) == fold(right)


def refuse_case_twins(
    names: Iterable[str], source: str = "the table", *, reads: Iterable[str | None] | None = None
) -> None:
    """Raise if DuckDB would rename one of ``names``, as stored, because another differs in case.

    ``reads``: only these columns are used, so twins among the others do no harm.
    """
    used = {fold(name) for name in reads or () if name}
    # DuckDB renames a twin to ``name_1``, so reading ``name_1`` may read ``name`` instead.
    for name in list(used):
        while (stem := re.sub(r"_\d+$", "", name)) != name:
            used.add(stem)
            name = stem
    names = [name for name in names if reads is None or fold(name) in used]
    if len({fold(name) for name in names}) == len(names):
        return
    twins = next(found for name in names if len(found := matching_columns(name, names)) > 1)
    raise InvalidParameterError(
        "input",
        f"{source} has columns {' and '.join(repr(name) for name in twins)}, which differ only "
        "in case. DuckDB would rename one of them; rename one yourself first.",
    )


def unique_name(base: str, taken: Iterable[str], *, start: int = 1) -> str:
    """``base``, or ``base_<n>`` for the first ``n >= start`` that ``taken`` does not hold.

    DuckDB silently renames a duplicate alias, so use this name for the alias and every reference.
    """
    held = {fold(name) for name in taken}
    candidate, number = base, start
    while fold(candidate) in held:
        candidate = f"{base}_{number}"
        number += 1
    return candidate


def exclude_columns(
    schema_cols: list[str],
    requested: list[str] | None,
    *,
    protect: str | None = None,
    option_name: str = "--exclude-cols",
    strict: bool = True,
) -> list[str]:
    """The columns left after dropping ``requested``; dropping ``protect`` warns and keeps it.

    InvalidParameterError if a name is absent (``strict``) or ambiguous, or no column is left.
    """
    if requested and not strict:
        requested = [col for col in requested if has_column(schema_cols, col)]
    drop = resolve_columns_against_schema(requested, schema_cols, option_name)
    if drop and protect is not None and protect in drop:
        drop = [col for col in drop if col != protect]
        warn(f"Cannot exclude '{protect}' column - it is required for GeoParquet output")
    if not drop:
        return list(schema_cols)
    keep = [col for col in schema_cols if col not in set(drop)]
    if not keep:
        raise InvalidParameterError(
            option_name,
            f"excluding {', '.join(sorted(set(drop)))} would leave no columns at all "
            f"(available: {', '.join(schema_cols)})",
        )
    return keep


def reject_blank_column_entries(
    requested_cols: list[str] | None,
    option_name: str,
) -> None:
    """Raise InvalidParameterError if any requested column name is empty or whitespace-only."""
    if not requested_cols:
        return
    if any(not col.strip() for col in requested_cols):
        raise InvalidParameterError(option_name, "column names cannot be empty or whitespace-only")


def split_column_list(value: str | None, option_name: str) -> list[str] | None:
    """Split a comma-separated column option into stripped entries; a blank one raises.

    A wholly empty value is an unset option and returns None, so ``--include-cols "$COLS"`` works.
    """
    if not value:
        return None
    entries = [entry.strip() for entry in value.split(",")]
    reject_blank_column_entries(entries, option_name)
    return entries


def join_column_list(columns: list[str] | None, argument_name: str) -> str | None:
    """Join a list argument into the comma-separated option the core backends take.

    None or ``[]`` returns None. A blank entry raises: ``[""]`` would silently mean every column.
    """
    reject_blank_column_entries(columns, argument_name)
    if not columns:
        return None
    return ",".join(columns)


def resolve_columns_against_schema(
    requested_cols: list[str] | None,
    all_columns: list[str],
    option_name: str,
) -> list[str] | None:
    """Return the requested column names in the schema's spelling, matched case-insensitively.

    Raises InvalidParameterError if any entry is blank, ambiguous or absent from the schema.
    """
    if not requested_cols:
        return None

    reject_blank_column_entries(requested_cols, option_name)

    matches = [(col, matching_columns(col, all_columns)) for col in requested_cols]

    ambiguous = {col: cands for col, cands in matches if len(cands) > 1}
    if ambiguous:
        detail = "; ".join(
            f"{col} matches {', '.join(sorted(cands))}" for col, cands in sorted(ambiguous.items())
        )
        raise InvalidParameterError(
            option_name,
            f"Ambiguous column names: {detail}; names that differ only in case "
            "cannot be told apart. Rename one of the columns.",
        )

    missing = [col for col, cands in matches if not cands]
    if missing:
        raise InvalidParameterError(
            option_name,
            f"Columns not found in schema: {', '.join(sorted(missing))}. "
            f"Available columns: {', '.join(all_columns)}",
        )

    return [cands[0] for _, cands in matches]
