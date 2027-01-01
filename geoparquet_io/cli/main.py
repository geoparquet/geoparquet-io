import atexit
import os
import sys
from importlib import import_module
from importlib.metadata import entry_points
from typing import NoReturn

import click
from click_plugins import with_plugins

from geoparquet_io.cli.decorators import (
    ErrorBoundaryGroup,
)
from geoparquet_io.cli.exception_handler import click_error_for
from geoparquet_io.core.geoarrow_compat import wait_for_arrow_threads
from geoparquet_io.core.logging_config import setup_cli_logging

_GROUP_HELP = {
    "add": "Commands for enhancing GeoParquet files in various ways.",
    "benchmark": "Benchmark GeoParquet performance.",
    "check": "Check GeoParquet files for best practices.",
    "convert": "Convert between formats and coordinate systems.",
    "extract": "Extract data from files and services to GeoParquet.",
    "inspect": "Inspect GeoParquet files and show metadata, previews, or statistics.",
    "partition": "Commands for partitioning GeoParquet files.",
    "pmtiles": "PMTiles generation commands.",
    "process": "Transform or reduce GeoParquet data (aggregate, overview, ...).",
    "publish": "Commands for publishing GeoParquet data (STAC metadata, cloud uploads).",
    "sort": "Commands for sorting GeoParquet files.",
}


def __getattr__(name):
    if name in _GROUP_HELP:
        return cli.commands[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


class _LazyCommands(dict):
    """Keep Click's command mapping introspectable while deferring imports."""

    def __getitem__(self, name):
        command = super().__getitem__(name)
        if command is None:
            module = import_module(f"geoparquet_io.cli.commands.{name}")
            command = self[name] = getattr(module, name)
        return command

    def get(self, name, default=None):
        return self[name] if name in self else default

    def items(self):
        return ((name, self[name]) for name in self)

    def values(self):
        return (self[name] for name in self)


class LazyGroup(ErrorBoundaryGroup):
    """Load selected groups only; root help uses their first help paragraph."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.commands = _LazyCommands({**dict.fromkeys(_GROUP_HELP), **self.commands})

    def format_commands(self, ctx, formatter):
        # Click's implementation calls get_command for every row, loading all groups.
        commands = []
        for name in self.list_commands(ctx):
            assert isinstance(self.commands, _LazyCommands)
            command = dict.get(self.commands, name)
            if command is None:
                command = click.Command(name, help=_GROUP_HELP[name])
            if not command.hidden:
                commands.append((name, command))
        if commands:
            limit = formatter.width - 6 - max(len(name) for name, _ in commands)
            rows = [(name, command.get_short_help_str(limit)) for name, command in commands]
            with formatter.section("Commands"):
                formatter.write_dl(rows)


@with_plugins(entry_points(group="gpio.plugins"))
@click.group(cls=LazyGroup)
@click.version_option(prog_name="geoparquet-io")
@click.option("--timestamps", is_flag=True, help="Show timestamps in output messages")
@click.option(
    "--s3-endpoint",
    default=None,
    help="Custom S3-compatible endpoint (e.g., 'minio.example.com:9000')",
)
@click.option(
    "--s3-region",
    default=None,
    help="S3 region for custom endpoints",
)
@click.option(
    "--s3-no-ssl",
    is_flag=True,
    default=False,
    help="Disable SSL for S3 endpoint (use HTTP instead of HTTPS)",
)
@click.option(
    "--aws-profile",
    default=None,
    help="AWS profile name for S3 operations",
)
@click.pass_context
def cli(ctx, timestamps, s3_endpoint, s3_region, s3_no_ssl, aws_profile):
    """Fast I/O and transformation tools for GeoParquet files."""
    # Ensure stdout/stderr can emit UTF-8 even on Windows, where the default
    # codec (cp1252) raises UnicodeEncodeError on non-ASCII GeoJSON content.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass
    ctx.ensure_object(dict)
    ctx.obj["timestamps"] = timestamps
    ctx.obj["s3_endpoint"] = s3_endpoint
    ctx.obj["s3_region"] = s3_region
    ctx.obj["s3_no_ssl"] = s3_no_ssl
    ctx.obj["aws_profile"] = aws_profile
    # Setup logging for CLI output (default level INFO, verbose commands will set DEBUG)
    setup_cli_logging(verbose=False, show_timestamps=timestamps)


# Skills command (for LLM integration)
@cli.command()
@click.option("--show", is_flag=True, help="Print skill content to stdout")
@click.option("--copy", "copy_to", type=click.Path(), help="Copy skill to directory")
@click.option("--name", default="geoparquet", help="Skill name (default: geoparquet)")
def skills(show: bool, copy_to: str | None, name: str):
    """List and access LLM skills for gpio.

    Skills are markdown files that help LLMs (ChatGPT, Claude, etc.) work
    effectively with the gpio CLI tool.

    \b
    Examples:
      gpio skills              # List available skills
      gpio skills --show       # Print skill to stdout (for piping to LLM)
      gpio skills --copy .     # Copy skill to current directory

    \b
    Using with LLMs:
      # Paste skill content into a conversation
      gpio skills --show | pbcopy

      # Or save a file for your LLM to read
      gpio skills --copy .
    """
    from geoparquet_io.skills import SKILLS_DIR, get_skill_content, list_skills

    try:
        if show:
            # Print content to stdout
            click.echo(get_skill_content(name))
        elif copy_to:
            # Copy skill to directory
            from pathlib import Path

            dest_dir = Path(copy_to)
            if not dest_dir.is_dir():
                raise click.ClickException(f"Not a directory: {copy_to}")
            if dest_dir.samefile(SKILLS_DIR):
                raise click.ClickException(
                    f"{copy_to} holds gpio's own skill templates. Choose another directory."
                )

            dest = dest_dir / f"{name}.md"
            dest.write_text(get_skill_content(name), encoding="utf-8")
            click.echo(f"Copied skill to: {dest}")
        else:
            # List available skills
            available = list_skills()
            click.echo("Available gpio skills:\n")
            for skill_name in available:
                click.echo(f"  {skill_name}")
            click.echo("\nUsage:")
            click.echo("  gpio skills --show       # Print to stdout")
            click.echo("  gpio skills --copy .     # Copy to current directory")
    except FileNotFoundError as e:
        raise click_error_for(e) from e


def _process_status(code: object) -> int:
    """The exit status CPython gives a ``SystemExit`` carrying ``code``."""
    if code is None:
        return 0
    if isinstance(code, int):
        return code
    # CPython prints a non-integer SystemExit argument and exits 1.
    print(code, file=sys.stderr)
    return 1


def _leave_process(status: int) -> NoReturn:
    """End the process on *status*, skipping the native teardown that can abort a finished run.
    Not on Windows: there ``os._exit`` access-violates while DuckDB's threads still run.
    """
    if os.environ.get("GPIO_INTERPRETER_EXIT") or sys.platform == "win32":
        sys.exit(status)
    # It protects the interpreter's teardown, which this exit skips.
    atexit.unregister(wait_for_arrow_threads)
    atexit._run_exitfuncs()
    for stream in (sys.stdout, sys.stderr):
        if stream is None:
            continue
        try:
            stream.flush()
        except (BrokenPipeError, ValueError):
            # A downstream that stopped reading (``| head``), or a stream that
            # was closed: nothing left to say, and gpio's status stands.
            pass
        except OSError as exc:
            # A full disk is not a success. CPython exits 120 on the same failure.
            if sys.__stderr__ is not None:
                sys.__stderr__.write(
                    f"gpio: failed to flush {getattr(stream, 'name', '?')}: {exc}\n"
                )
            status = 120
    os._exit(status)


def main() -> NoReturn:
    """The ``gpio`` console script: run the root group, then end on the status Click chose.
    Only this ends the process, never ``cli``. ``GPIO_INTERPRETER_EXIT=1`` exits normally.
    """
    try:
        cli.main()
    except SystemExit as exc:
        status = _process_status(exc.code)
    else:  # pragma: no cover - Click's standalone main always raises SystemExit
        status = 0
    _leave_process(status)


if __name__ == "__main__":
    main()
