"""Helper functions for check --fix CLI commands."""

import itertools
import os
import shutil
from collections.abc import Sequence

import click

from geoparquet_io.core.file_utils import atomic_write, handle_output_overwrite, is_same_file_path
from geoparquet_io.core.geo_metadata import BBOX_REWRITE_HINT
from geoparquet_io.core.remote import is_remote_url

_FILES_LISTED = 20


class NoBackupConfirmation:
    """The one ``--no-backup`` prompt a whole ``--fix`` run gets, and the files it lists.
    It is asked on the first file about to be rewritten in place, so later ones may need no fix.
    """

    def __init__(self, no_backup: bool, files: Sequence[str] = ()):
        self.no_backup = no_backup
        self.files = list(files)
        self._asked = False

    def ensure(self, parquet_file: str, output_path: str) -> None:
        """Confirm, once, before the first in-place rewrite of a local file."""
        if not self.no_backup or self._asked:
            return
        if not is_same_file_path(output_path, parquet_file) or is_remote_url(parquet_file):
            return

        self._asked = True
        target = f"the original file {parquet_file}"
        if len(self.files) > 1:
            left = self.files[self.files.index(parquet_file) :]
            target = f"up to {len(left)} original file{'s' if len(left) > 1 else ''}"
            click.echo("\nFiles this may overwrite:")
            for path in left[:_FILES_LISTED]:
                click.echo(f"  - {path}")
            if len(left) > _FILES_LISTED:
                click.echo(f"  ... and {len(left) - _FILES_LISTED} more")
        click.confirm(f"This will overwrite {target} without backup. Continue?", abort=True)


def validate_remote_file_modification(parquet_file, fix_output, overwrite):
    """Refuse an existing output without --overwrite; return whether *parquet_file* is remote.
    An in-place fix of a remote file also needs --overwrite, and has no backup.
    """
    if fix_output and not is_same_file_path(fix_output, parquet_file):
        handle_output_overwrite(fix_output, overwrite, parquet_file)
    is_remote = is_remote_url(parquet_file)
    if not is_remote or fix_output:
        return is_remote

    click.echo(
        click.style(
            "⚠ Warning: Modifying remote files in-place cannot create .bak backups.",
            fg="yellow",
        )
    )
    handle_output_overwrite(parquet_file, overwrite, parquet_file)

    click.echo("Proceeding with remote file overwrite (no backup will be created)...")
    return is_remote


def _free_backup_path(parquet_file: str) -> str:
    """The first of ``<file>.bak``, ``<file>.bak.1``, ... that does not exist."""
    numbered = (f"{parquet_file}.bak" + (f".{n}" if n else "") for n in itertools.count())
    return next(path for path in numbered if not os.path.lexists(path))


def create_backup_if_needed(
    parquet_file, output_path, no_backup, is_remote, verbose, quiet: bool = False
):
    """Back up a local input an in-place fix is about to rewrite; return the path, or ``None``.
    Takes the first free ``.bak``, ``.bak.1``, ... so a second fix keeps the original's backup.
    """
    if (
        not no_backup
        and is_same_file_path(output_path, parquet_file)
        and os.path.exists(parquet_file)
        and not is_remote
    ):
        backup_path = _free_backup_path(parquet_file)
        if verbose:
            click.echo(f"\nCreating backup: {backup_path}")
        with atomic_write(backup_path, mode_from=parquet_file) as staged:
            shutil.copy2(parquet_file, staged)
        if not quiet:
            click.echo(click.style(f"✓ Created backup: {backup_path}", fg="green"))
        return backup_path
    return None


def failing_checks(structure: dict, spatial: object, spec) -> list[tuple[str, list[str]]]:
    """The name and issues of each structure, spatial or spec check that does not pass."""
    from geoparquet_io.core.check_verdict import spec_result

    names = {
        "row_groups": "Row Groups",
        "bbox": "Bbox/Metadata",
        "covering": "Covering",
        "compression": "Compression",
    }
    results = [(names.get(key, key), result) for key, result in structure.items()]
    results += [("Spatial Ordering", spatial), ("Spec Validation", spec_result(spec))]
    return [
        (name, result.get("issues", []))
        for name, result in results
        if isinstance(result, dict) and not result.get("passed", False)
    ]


def verify_fixes(
    output_path,
    check_structure_impl,
    check_spatial_impl,
    check_spec_impl,
    random_sample_size,
    limit_rows,
    quiet: bool = False,
):
    """Re-run checks to verify fixes were successful; returns whether they all pass.

    ``quiet`` (a multi-file run) prints nothing: the run's summary names what still fails.
    """
    if not quiet:
        click.echo("\nRe-validating after fixes...")
        click.echo("=" * 60)

    final_structure_results = check_structure_impl(
        output_path, verbose=False, return_results=True, quiet=quiet
    )
    final_spatial_result = check_spatial_impl(
        output_path, random_sample_size, limit_rows, verbose=False, return_results=True, quiet=quiet
    )

    failing = failing_checks(
        final_structure_results, final_spatial_result, check_spec_impl(output_path)
    )
    all_passed = not failing

    if quiet:
        return all_passed

    if all_passed:
        click.echo(click.style("\n✓ All checks passed after fixes!", fg="green", bold=True))
    else:
        click.echo(click.style("\n⚠️  Some issues remain after fixes:", fg="yellow", bold=True))
        for check_name, issues in failing:
            if issues:
                for issue in issues:
                    click.echo(click.style(f"   - {check_name}: {issue}", fg="yellow"))
            else:
                click.echo(click.style(f"   - {check_name}: check did not pass", fg="yellow"))

    return all_passed


def handle_fix_error(e, no_backup, output_path, parquet_file, backup_path):
    """Put a failed in-place fix back the way it was, and remove the ``.bak``.
    The caller reports the failure itself.
    """
    if (
        not no_backup
        and is_same_file_path(output_path, parquet_file)
        and backup_path
        and os.path.exists(backup_path)
    ):
        click.echo("Restoring from backup...")
        shutil.copy2(backup_path, parquet_file)
        os.remove(backup_path)


def handle_fix_common(
    parquet_file,
    fix_output,
    fix_func,
    verbose=False,
    overwrite=False,
    profile=None,
    *,
    confirmation: NoBackupConfirmation,
    quiet: bool = False,
):
    """Back up, prompt and apply one fix; return ``(output_path, backup_path or None)``.
    Share one *confirmation* across the run; ``quiet`` drops the per-file backup line.
    """
    no_backup = confirmation.no_backup
    validate_remote_file_modification(parquet_file, fix_output, overwrite)

    output_path = fix_output or parquet_file

    # Confirm overwrite without backup for local files -- once per run.
    confirmation.ensure(parquet_file, output_path)

    # `--fix-output ./same.parquet` is an in-place fix: create_backup_if_needed compares resolved
    # paths.
    created_backup = create_backup_if_needed(
        parquet_file,
        output_path,
        no_backup,
        is_remote_url(parquet_file),
        verbose=False,
        quiet=quiet,
    )

    # A failed fix, Ctrl-C (a BaseException) included, puts the backup back and removes it, so
    # no orphan .bak is left.
    try:
        fix_func(parquet_file, output_path, verbose, profile)
    except BaseException as e:
        handle_fix_error(e, no_backup, output_path, parquet_file, created_backup)
        raise

    return output_path, created_backup


def apply_check_all_fixes(
    file_path,
    all_results,
    fix_output,
    overwrite,
    verbose,
    profile,
    check_structure_impl,
    check_spatial_impl,
    check_spec_impl,
    random_sample_size,
    limit_rows,
    *,
    confirmation: NoBackupConfirmation,
    quiet: bool = False,
):
    """Apply every fix ``check all`` found; return ``(output_path, backup_path or None)``.
    Returns ``None`` when the file needed no fixes.
    """
    from geoparquet_io.core.check_fixes import _batch_sort_wanted, apply_all_fixes

    no_backup = confirmation.no_backup

    # A withheld spatial verdict still offers its fix to `check spatial --fix`, but `check all
    # --fix` applies it only when the measured efficiency is under the bar.
    def _fix_wanted(key: str, result: object) -> bool:
        if not isinstance(result, dict) or not result.get("fix_available", False):
            return False
        return _batch_sort_wanted(result) if key == "spatial" else True

    needs_fixes = any(_fix_wanted(key, result) for key, result in all_results.items())

    if not needs_fixes:
        problem = (all_results.get("bbox") or {}).get("covering_problem")
        if problem:
            click.echo(
                click.style(
                    f"\n⚠ Nothing --fix can repair here - {problem}. {BBOX_REWRITE_HINT}",
                    fg="yellow",
                )
            )
        elif not quiet:
            click.echo(click.style("\n✓ No fixes needed - file is already optimal!", fg="green"))
        return None

    # Handle remote files
    is_remote = validate_remote_file_modification(file_path, fix_output, overwrite)

    # An aliased --fix-output (`./in.parquet` for `in.parquet`) is an in-place fix: comparing raw
    # strings here would overwrite the input with no backup or prompt.
    output_path = fix_output or file_path
    fixing_in_place = is_same_file_path(output_path, file_path)

    # Confirm overwrite without backup for local files -- once per run.
    confirmation.ensure(file_path, output_path)

    # Create backup if needed (only for local files)
    backup_path = create_backup_if_needed(
        file_path, output_path, no_backup, is_remote, verbose, quiet=quiet
    )

    # Apply fixes
    if not quiet:
        click.echo("\n" + "=" * 60)
        click.echo("Applying fixes...")
        click.echo("=" * 60)

    try:
        fixes_summary = apply_all_fixes(file_path, output_path, all_results, verbose, profile)

        if not quiet:
            click.echo("\n" + "=" * 60)
            click.echo("Fixes applied:")
            for applied_fix in fixes_summary["fixes_applied"]:
                click.echo(click.style(f"  ✓ {applied_fix}", fg="green"))
            click.echo("=" * 60)

        # Re-run checks to verify
        verify_fixes(
            output_path,
            check_structure_impl,
            check_spatial_impl,
            check_spec_impl,
            random_sample_size,
            limit_rows,
            quiet=quiet,
        )

        if not quiet:
            click.echo(f"\nOptimized file: {output_path}")
            if not no_backup and fixing_in_place and backup_path and os.path.exists(backup_path):
                click.echo(f"Backup: {backup_path}")

    except BaseException as e:  # Ctrl-C too, so an interrupted fix leaves no .bak
        handle_fix_error(e, no_backup, output_path, file_path, backup_path)
        raise

    return output_path, backup_path
