"""The one place an exception becomes what the terminal shows.
Core exceptions become Click exceptions here, and ``error_boundary`` wraps every command.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import click

from geoparquet_io.core.exceptions import (
    FailureKind,
    GeoParquetError,
    InvalidParameterError,
    classify_failure,
    clean_error_text,
    not_parquet_file_error,
)


def handle_core_exception(exc: GeoParquetError) -> click.ClickException:
    """The one GeoParquetError -> Click translation.
    ``InvalidParameterError`` becomes a ``BadParameter`` (exit 2); every other one exits 1.
    """
    if isinstance(exc, InvalidParameterError):
        return click.BadParameter(exc.reason, param_hint=exc.param_name)
    return click.ClickException(exc.message)


def error_text(exc: BaseException) -> str:
    """The text of ``exc`` for the terminal, cleaned by ``clean_error_text``.
    It also drops DuckDB's ``LINE n:`` echo of the SQL gpio generated.
    """
    import duckdb

    text = exc.message if isinstance(exc, GeoParquetError) else clean_error_text(str(exc))
    if isinstance(exc, duckdb.Error):
        text = text.split("\nLINE ")[0].strip()
    return text


def cli_error_for(exc: BaseException, *, path: str | None = None) -> click.ClickException | None:
    """The CLI's answer to an exception, sanitized, or ``None`` when it is not one gpio claims.
    On ``None`` the caller must re-raise. *path* names the input in a not-Parquet answer.
    """
    from geoparquet_io.core.duckdb_utils import is_input_file_duckdb_error, spill_space_hint
    from geoparquet_io.core.exceptions import unpublished_extension_hint

    # Click's own exceptions are already the final word (and `Exit`/`Abort` are
    # control flow): translating one again would re-run the taxonomy on its cause.
    if isinstance(exc, (click.ClickException, click.exceptions.Exit, click.Abort)):
        return None

    message = error_text(exc)

    # These two hints name a fix DuckDB's own message lacks: TMPDIR when spill space runs out, and
    # an extension the community registry does not publish.
    extra = spill_space_hint(exc) or unpublished_extension_hint(exc)
    if extra is not None:
        return click.ClickException(f"{message}\n\n{extra}")

    # A raw library error names no file of its own: say it once, with the file the
    # command was reading when it knows it. A gpio error already carries the answer.
    if (
        not isinstance(exc, GeoParquetError)
        and classify_failure(exc, follow_chain=False).kind is FailureKind.NOT_PARQUET
    ):
        return click.ClickException(not_parquet_file_error(path).message)

    if isinstance(exc, GeoParquetError):
        return handle_core_exception(exc)

    if isinstance(exc, PermissionError):
        return click.ClickException(message)

    if is_input_file_duckdb_error(exc):
        return click.ClickException(message)

    return None


def _answer(
    exc: BaseException, error: click.ClickException, hint: str | None
) -> click.ClickException:
    """Finish ``error`` (the answer to ``exc``) and log the traceback once, for ``--verbose``.
    ``hint`` is added only to a DuckDB failure whose input could not be read as a file.
    """
    import duckdb

    from geoparquet_io.core.duckdb_utils import spill_space_hint
    from geoparquet_io.core.exceptions import unpublished_extension_hint
    from geoparquet_io.core.logging_config import get_logger

    already_explained = (
        spill_space_hint(exc) is not None
        or unpublished_extension_hint(exc) is not None
        or classify_failure(exc).kind is FailureKind.NOT_PARQUET
    )
    if (
        hint
        and isinstance(exc, duckdb.Error)
        and not already_explained
        and type(error) is click.ClickException
    ):
        error = click.ClickException(f"{error.message}\n\n{hint}")
    get_logger(__name__).debug("Converted a low-level failure to an error line", exc_info=exc)
    return error


def click_error_for(
    exc: BaseException, *, path: str | None = None, hint: str | None = None
) -> click.ClickException:
    """:func:`cli_error_for`, but always an answer: any other exception is its cleaned text.
    Use it instead of ``click.ClickException(str(e))``.
    """
    error = cli_error_for(exc, path=path)
    if error is None:
        if isinstance(exc, click.ClickException):
            return exc  # already final: not translated, not logged again
        error = click.ClickException(error_text(exc))
    return _answer(exc, error, hint)


@contextmanager
def error_boundary(*, path: str | None = None, hint: str | None = None) -> Iterator[None]:
    """The one boundary: translate a failure no gpio frame owned, or let it through.
    An exception ``cli_error_for`` does not claim is re-raised with its traceback.
    """
    try:
        yield
    except Exception as exc:
        error = cli_error_for(exc, path=path)
        if error is None:
            raise
        raise _answer(exc, error, hint) from exc
