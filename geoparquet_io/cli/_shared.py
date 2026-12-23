"""CLI helpers used by more than one command group, kept here so no group imports ``cli.main``.
Reusable Click options and ``cls=`` command classes go in :mod:`geoparquet_io.cli.decorators`.
"""

from contextlib import contextmanager

import click

from geoparquet_io.cli.exception_handler import click_error_for
from geoparquet_io.core.logging_config import setup_cli_logging


def init_group_context(ctx: click.Context) -> None:
    """Prime ``ctx.obj`` and set up CLI logging for a ``gpio`` subgroup.
    A group invoked on its own never runs the root callback, so ``ctx.obj`` is None there.
    """
    ctx.ensure_object(dict)
    setup_cli_logging(verbose=False, show_timestamps=ctx.obj.get("timestamps", False))


#: The root ``gpio`` group's remote-access flags, as ``cli/main.py`` stores them in
#: ``ctx.obj``. Read them back only in this module.
_ROOT_REMOTE_KEYS = ("aws_profile", "s3_endpoint", "s3_region", "s3_no_ssl")


def root_remote_options(ctx):
    """The root ``gpio`` group's ``--aws-profile``/``--s3-*`` as one ``RemoteOptions``.
    Primes ``ctx.obj``, which is None when a group is invoked without the root callback.
    """
    from geoparquet_io.core.remote import RemoteOptions

    ctx.ensure_object(dict)
    return RemoteOptions.from_cli(**{key: ctx.obj.get(key) for key in _ROOT_REMOTE_KEYS})


@contextmanager
def activate_remote(ctx, remote=None):
    """Activate the root group's remote access, with *remote*'s own fields winning one by one.
    Yields the resolved S3 config dict. The profile never goes in ``os.environ``.
    """
    with root_remote_options(ctx).merge(remote).activate() as config:
        yield config


def prepare_output(output_path: str | None, any_extension: bool) -> None:
    """Check the output before any work: ``None`` on a terminal, or a non-``.parquet`` extension.
    Raises ``click.ClickException`` or ``InvalidParameterError``.
    """
    from geoparquet_io.core.file_utils import validate_parquet_extension
    from geoparquet_io.core.streaming import StreamingError, validate_output

    try:
        validate_output(output_path)
    except StreamingError as e:
        raise click_error_for(e) from None

    # ``validate_parquet_extension`` is annotated ``str``, so handle None here.
    if output_path is not None:
        validate_parquet_extension(output_path, any_extension)


def create_default_group(default_subcommand: str, description: str) -> type:
    """Create a click.Group subclass that runs *default_subcommand* when none is given.
    *description* becomes the class docstring.
    """

    class _DefaultGroup(click.Group):
        def parse_args(self, ctx, args):
            # Handle --help for group
            if "--help" in args and (not args or args[0] not in self.commands):
                return super().parse_args(ctx, [a for a in args if a != "--help"] + ["--help"])

            # If first arg is a known subcommand, use it
            if args and not args[0].startswith("-") and args[0] in self.commands:
                return super().parse_args(ctx, args)

            # Default to configured subcommand
            return super().parse_args(ctx, [default_subcommand] + args)

    _DefaultGroup.__doc__ = description
    return _DefaultGroup
