"""Every option that names a column rejects an empty or whitespace-only value.

The callback of :func:`geoparquet_io.cli.decorators.column_name_option` fires before any work.
"""

from __future__ import annotations

import click
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.decorators import _validate_column_name
from geoparquet_io.cli.main import cli

# Options that carry the shared Click-layer guard, by command path. Decide membership by tracing
# the value into ``quote_identifier()`` or the ``geo`` block, never by the flag's spelling.
GUARDED_OPTIONS = {
    ("process", "simplify"): "--geometry-column",
    ("add", "bbox"): "--bbox-name",
    ("add", "bbox-metadata"): "--bbox-name",
    ("add", "h3"): "--h3-name",
    ("add", "a5"): "--a5-name",
    ("add", "s2"): "--s2-name",
    ("add", "kdtree"): "--kdtree-name",
    ("add", "quadkey"): "--quadkey-name",
    ("partition", "h3"): "--h3-name",
    ("partition", "a5"): "--a5-name",
    ("partition", "s2"): "--s2-name",
    ("partition", "kdtree"): "--kdtree-name",
    ("partition", "string"): "--column",
    ("partition", "quadkey"): "--quadkey-column",
    ("sort", "quadkey"): "--quadkey-name",
    ("sort", "hilbert"): "--geometry-column",
    ("sort", "str"): "--geometry-column",
}

# Options the sweep matches that deliberately carry no guard. Add one only after tracing where
# its value goes.
REVIEWED_UNGUARDED = {
    # A GDAL layer name, not a SQL identifier: emitted as a string *literal*
    # through _escape_sql_string() in core/format_writers.py.
    ("convert", "geopackage"): ["--layer-name"],
    # Checked against the CSV's header before use: an empty value falls back to auto-detection, and
    # a blank one reports "column '   ' not found in CSV".
    ("convert", "geoparquet"): ["--lat-column", "--lon-column", "--wkt-column"],
    # Resolved against the BigQuery table's schema first, so a blank value
    # reports "Column '   ' not found in table" (core/extract_bigquery.py).
    ("extract", "bigquery"): ["--geography-column"],
    # A GeoJSON property key handed to tippecanoe, not SQL. A name the data does
    # not carry yields a single "_unknown" layer (core/pmtiles.py).
    ("pmtiles", "create"): ["--layer-by-column"],
    # Checked for membership in the input schema before it is quoted
    # (core/process/aggregate/grid_common.py).
    ("process", "aggregate", "a5"): ["--bbox-column"],
    ("process", "aggregate", "admin"): ["--bbox-column"],
    ("process", "aggregate", "h3"): ["--bbox-column"],
    # Same shape: "column '   ' not found in the input"
    # (core/process/overview/detect.py).
    ("process", "overview"): ["--cell-column"],
    # A skill lookup key on disk, never SQL; an unknown name already reports
    # cleanly.
    ("skills",): ["--name"],
    # Raster column names are Arrow field names the output table is created with; --value-column
    # never reaches SQL.
    ("process", "polygonize"): ["--value-column"],
    ("process", "contour"): ["--max-column", "--min-column"],
}

# Options that should carry the guard and do not yet; the [[G13.options]] entries pin the same
# fact. Once one gets column_name_option(), move it to GUARDED_OPTIONS and drop its G13 entry.
PENDING_GUARD: dict[tuple[str, ...], list[str]] = {}


def _positional_args(path: tuple[str, ...], tmp_path) -> list[str]:
    """Return the positional arguments for one command under test.

    Every required one is supplied, because a missing one is itself a usage error.
    """
    source = "tests/data/places_test.parquet"
    # `add bbox-metadata` edits one file in place and takes no destination; an extra positional
    # would be its own usage error. The guard fires before the file is read.
    if path == ("add", "bbox-metadata"):
        return [source]
    destination = "out_dir" if path[0] == "partition" else "out.parquet"
    return [source, str(tmp_path / destination)]


def _iter_options(command: click.Command, path: tuple[str, ...]):
    """Yield ``(path, option)`` for every option in the command tree."""
    if isinstance(command, click.Group):
        for name, sub in command.commands.items():
            yield from _iter_options(sub, (*path, name))
        return
    for param in command.params:
        if isinstance(param, click.Option):
            yield path, param


def _column_name_options():
    """Every option in the tree whose flag looks like it names a column or table.

    Matches accumulate per command, so a second option cannot hide the first; booleans are skipped.
    """
    found: dict[tuple[str, ...], list[str]] = {}
    for path, option in _iter_options(cli, ()):
        if option.is_flag:
            continue
        flags = [opt for opt in option.opts if opt.startswith("--")]
        if any(flag.endswith(("-name", "-column")) for flag in flags):
            found.setdefault(path, []).extend(flags)
    return {path: sorted(flags) for path, flags in found.items()}


class TestGuardCoverage:
    """The declared family matches the live command tree."""

    def test_every_column_name_option_is_guarded(self):
        """Each option in GUARDED_OPTIONS carries the shared validator."""
        for path, flag in GUARDED_OPTIONS.items():
            command = cli
            for part in path:
                command = command.commands[part]
            option = next(opt for opt in command.params if flag in opt.opts)
            assert option.callback is _validate_column_name, (
                f"{' '.join(path)} {flag} must be declared with column_name_option()"
            )

    def test_no_unreviewed_name_option_appeared(self):
        """A newly added column-naming option must be guarded or excluded here."""
        reviewed = {path: sorted(flags) for path, flags in REVIEWED_UNGUARDED.items()}
        for path, flags in PENDING_GUARD.items():
            reviewed.setdefault(path, []).extend(flags)
        for path, flag in GUARDED_OPTIONS.items():
            reviewed.setdefault(path, []).append(flag)
        assert _column_name_options() == {path: sorted(f) for path, f in reviewed.items()}

    @pytest.mark.parametrize(
        ("path", "flag"), [(p, f) for p, flags in PENDING_GUARD.items() for f in flags]
    )
    def test_a_pending_option_is_still_unguarded(self, path, flag):
        """Once its track adds the guard, move it to GUARDED_OPTIONS."""
        command = cli
        for part in path:
            command = command.commands[part]
        option = next(opt for opt in command.params if flag in opt.opts)
        assert option.callback is not _validate_column_name, (
            f"{' '.join(path)} {flag} is guarded now: move it from PENDING_GUARD to "
            "GUARDED_OPTIONS and delete its [[G13.options]] entry"
        )


class TestEmptyColumnNameIsRejected:
    """An empty or blank value is a usage error, and nothing is written."""

    @pytest.mark.parametrize("path,flag", sorted(GUARDED_OPTIONS.items()))
    @pytest.mark.parametrize("value", ["", "   ", "\t"])
    def test_blank_value_is_a_usage_error(self, path, flag, value, tmp_path):
        runner = CliRunner()
        result = runner.invoke(cli, [*path, *_positional_args(path, tmp_path), flag, value])

        assert result.exit_code == 2, result.output
        assert flag in result.output
        assert "cannot be empty" in result.output
        # Refused during parameter processing: no output file was produced.
        assert not list(tmp_path.iterdir())

    def test_a_real_name_still_passes_the_guard(self):
        """The guard returns the value untouched for a normal column name."""
        param = click.Option(["--bbox-name"])
        assert _validate_column_name(None, param, "bbox") == "bbox"

    def test_none_is_passed_through(self):
        """An option left unset reaches the command as ``None``."""
        param = click.Option(["--bbox-name"])
        assert _validate_column_name(None, param, None) is None
