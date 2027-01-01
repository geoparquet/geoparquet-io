"""Logging configuration for geoparquet-io."""

import logging
import os
import sys

from geoparquet_io.core.exceptions import clean_error_text

# Package-level logger
logger = logging.getLogger("geoparquet_io")

# ANSI color codes for terminal output
COLORS = {
    "green": "\033[32m",
    "yellow": "\033[33m",
    "red": "\033[31m",
    "cyan": "\033[36m",
    "reset": "\033[0m",
    "bold": "\033[1m",
}

# Color markers embedded in log messages
COLOR_MARKERS = {
    "[SUCCESS]": "green",
    "[INFO]": "cyan",
}


def _stdout_is_terminal() -> bool:
    if not sys.stdout.isatty():
        return False
    # On Windows isatty() is also True for NUL, where every message would vanish.
    try:
        os.get_terminal_size(sys.stdout.fileno())
    except (OSError, ValueError):
        return False
    return True


class CLIFormatter(logging.Formatter):
    """Formatter for CLI output that mimics click.echo() behavior.

    No level prefix, optional timestamps, and colors stripped for non-TTY output.
    """

    def __init__(self, show_timestamps: bool = False, use_colors: bool | None = None):
        """Initialize CLI formatter; ``use_colors=None`` auto-detects a TTY."""
        self.show_timestamps = show_timestamps
        self.use_colors = use_colors if use_colors is not None else _stdout_is_terminal()

        if show_timestamps:
            fmt = "%(asctime)s %(message)s"
            datefmt = "%Y-%m-%d %H:%M:%S"
        else:
            fmt = "%(message)s"
            datefmt = None

        super().__init__(fmt=fmt, datefmt=datefmt)

    def format(self, record: logging.LogRecord) -> str:
        """Format log record with optional colors."""
        message = clean_error_text(super().format(record))

        if self.use_colors:
            message = self._apply_colors(message, record)
        else:
            message = self._strip_color_markers(message)

        return message

    def _apply_colors(self, message: str, record: logging.LogRecord) -> str:
        """Apply ANSI colors based on log level and markers."""
        # Level-based coloring for WARNING and ERROR
        if record.levelno >= logging.ERROR:
            return f"{COLORS['red']}{message}{COLORS['reset']}"
        elif record.levelno >= logging.WARNING:
            return f"{COLORS['yellow']}{message}{COLORS['reset']}"

        # Check for embedded color markers
        for marker, color in COLOR_MARKERS.items():
            if marker in message:
                clean_message = message.replace(marker, "")
                return f"{COLORS[color]}{clean_message}{COLORS['reset']}"

        return message

    def _strip_color_markers(self, message: str) -> str:
        """Remove color markers for non-TTY output."""
        for marker in COLOR_MARKERS:
            message = message.replace(marker, "")
        return message


class DynamicStreamHandler(logging.StreamHandler):
    """A StreamHandler that picks its stream per record, so Click's CliRunner captures it.

    Logs go to stderr when stdout is piped, because stdout may carry binary Arrow IPC.
    """

    def __init__(self):
        # Initialize with None stream - we'll handle output dynamically
        super().__init__(stream=None)

    def emit(self, record):
        try:
            # When stdout is piped, write to stderr to avoid corrupting a binary stream such as
            # Arrow IPC.
            if _stdout_is_terminal():
                self.stream = sys.stdout
            else:
                self.stream = sys.stderr
            super().emit(record)
        except Exception:
            self.handleError(record)

    def handleError(self, record):
        """Never let logging's failure diagnostics dump a raw shared record."""
        if logging.raiseExceptions and sys.stderr:
            try:
                sys.stderr.write(f"logging error ({type(sys.exc_info()[1]).__name__})\n")
            except Exception:
                pass


def setup_cli_logging(
    verbose: bool = False, show_timestamps: bool = False, use_colors: bool | None = None
) -> None:
    """Configure logging for CLI usage, at DEBUG when ``verbose``, else INFO.

    ``use_colors=None`` auto-detects a TTY.
    """
    handler = DynamicStreamHandler()
    handler.setFormatter(CLIFormatter(show_timestamps=show_timestamps, use_colors=use_colors))

    level = logging.DEBUG if verbose else logging.INFO

    root = logging.getLogger()
    for existing in list(root.handlers):
        if isinstance(existing, DynamicStreamHandler):
            root.removeHandler(existing)
    third_party = DynamicStreamHandler()
    third_party.setFormatter(handler.formatter)
    third_party.addFilter(lambda record: not record.name.startswith("geoparquet_io"))
    root.addHandler(third_party)

    logger.setLevel(level)
    logger.handlers.clear()
    logger.addHandler(handler)
    # Keep propagate True for pytest log capture compatibility
    # Our handler will still output to stdout
    logger.propagate = True


def get_logger(name: str | None = None) -> logging.Logger:
    """Get the logger for a module name, or the root package logger for None."""
    if name is None:
        return logger
    return logging.getLogger(name)


def _bootstrap_default_handler(verbose: bool) -> None:
    """Attach a default handler for non-CLI usage without hijacking the host's.

    With root handlers present, attach only a NullHandler: a stream handler would print twice.
    """
    if logging.getLogger().handlers:
        logger.addHandler(logging.NullHandler())
        return

    handler = DynamicStreamHandler()
    handler.setFormatter(CLIFormatter(show_timestamps=False, use_colors=False))
    logger.addHandler(handler)
    if logger.level == logging.NOTSET:
        logger.setLevel(logging.DEBUG if verbose else logging.INFO)


def configure_verbose(verbose: bool) -> None:
    """Raise the package logger to DEBUG for a verbose call, attaching a handler if none exists.

    Never lower the level: a nested ``verbose=False`` call would cut an outer ``--verbose`` run.
    """
    # Ensure at least a basic handler exists for non-CLI usage (e.g., tests, library usage)
    if not logger.handlers:
        _bootstrap_default_handler(verbose)
    if verbose:
        logger.setLevel(logging.DEBUG)


# The helpers clean messages for host handlers too. Token redaction is idempotent with the
# CLI formatter's own cleaning.


def success(message: str) -> None:
    """
    Log a success message (displayed in green in CLI).

    Use for: Completed operations, passed validations, successful writes.
    """
    logger.info(f"[SUCCESS]{clean_error_text(message)}")


def warn(message: str) -> None:
    """Log a warning message (displayed in yellow in CLI).

    For non-critical issues, recommendations and deprecation notices.
    """
    logger.warning(clean_error_text(message))


def error(message: str) -> None:
    """
    Log an error message (displayed in red in CLI).

    Use for: Failed operations, validation failures, critical issues.
    """
    logger.error(clean_error_text(message))


def info(message: str) -> None:
    """
    Log an info message (displayed in cyan in CLI).

    Use for: Informational details, tips, context about operations.
    """
    logger.info(f"[INFO]{clean_error_text(message)}")


def debug(message: str) -> None:
    """
    Log a debug message (only shown when verbose=True).

    Use for: Detailed diagnostic output, internal state, SQL queries.
    """
    logger.debug(clean_error_text(message))


def progress(message: str) -> None:
    """
    Log a progress message (no special formatting).

    Use for: Progress updates, status messages, general output.
    """
    logger.info(clean_error_text(message))
