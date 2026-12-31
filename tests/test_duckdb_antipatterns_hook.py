"""Self-tests for the ``duckdb-antipatterns`` hook's hand-rolled-quoting arm.

Column names come from untrusted files, so only ``core/duckdb_utils.py`` may be exempt.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

from tests._precommit_hook import (
    REPO_ROOT,
    core_tree,
    hook_entry,
    hook_script,
    needs_bash,
    run_hook_script,
)

HOOK_ID = "duckdb-antipatterns"

# The one module the hook may exempt: quote_identifier() and _escape_sql_string() live there.
FACTORY_MODULE = "geoparquet_io/core/duckdb_utils.py"

# Every rejection test below plants its source at this path, so an exclusion for it fails them.
FORMERLY_EXEMPT_MODULE = "extract_bigquery.py"


_NEEDS_BASH = needs_bash


def _hook_entry() -> dict:
    """The duckdb-antipatterns hook's own YAML entry."""
    return hook_entry(HOOK_ID)


def _hook_script() -> str:
    """The duckdb-antipatterns script from .pre-commit-config.yaml, exactly as
    pre-commit invokes it."""
    return hook_script(HOOK_ID)


# Each spelling the rule has to catch. The escaped-quote one sits mid-f-string, so the pattern
# must stay unanchored.
MANUAL_QUOTE_SPELLINGS = {
    "f_string_quotes": "def build(col):\n    return f'\"{col}\"'\n",
    "escaped_mid_string": (
        'def build(col, wkt):\n    return f"ST_Intersects(\\"{col}\\", \'{wkt}\')"\n'
    ),
    "replace_doubling": "def build(col):\n    return '\"' + col.replace('\"', '\"\"') + '\"'\n",
}


@_NEEDS_BASH
class TestHookRejectsManualQuoting:
    """The rule must fire on every spelling, in every module."""

    def _run_hook(self, cwd: Path) -> subprocess.CompletedProcess[str]:
        return run_hook_script(_hook_script(), cwd)

    def _workspace(self, tmp_path: Path, files: dict[str, str]) -> Path:
        """An isolated ``geoparquet_io/`` tree, so these tests never mutate the
        real repo tree -- the suite runs under pytest-xdist."""
        return core_tree(tmp_path, files)

    @pytest.mark.parametrize("spelling", sorted(MANUAL_QUOTE_SPELLINGS))
    def test_rejected_in_the_formerly_exempt_module(self, tmp_path, spelling):
        """Hand-rolled quoting in core/extract_bigquery.py must fail the hook."""
        workspace = self._workspace(
            tmp_path, {FORMERLY_EXEMPT_MODULE: MANUAL_QUOTE_SPELLINGS[spelling]}
        )

        result = self._run_hook(workspace)

        assert result.returncode != 0, result.stdout + result.stderr
        output = result.stdout + result.stderr
        assert "Do not hand-roll SQL identifier quoting" in output
        assert FORMERLY_EXEMPT_MODULE in output

    @pytest.mark.parametrize("spelling", sorted(MANUAL_QUOTE_SPELLINGS))
    def test_rejected_in_an_ordinary_module(self, tmp_path, spelling):
        """Control: the same source in an ordinary module fails too."""
        workspace = self._workspace(tmp_path, {"some_module.py": MANUAL_QUOTE_SPELLINGS[spelling]})

        result = self._run_hook(workspace)

        assert result.returncode != 0, result.stdout + result.stderr

    def test_a_clean_module_passes(self, tmp_path):
        """The rejections above must come from the manual quoting, not from
        anything else in the fixture tree."""
        workspace = self._workspace(
            tmp_path,
            {FORMERLY_EXEMPT_MODULE: "def build(col):\n    return quote_identifier(col)\n"},
        )

        result = self._run_hook(workspace)

        assert result.returncode == 0, result.stdout + result.stderr

    def test_the_factory_module_stays_exempt(self, tmp_path):
        """quote_identifier()'s own body is the quoting, so core/duckdb_utils.py
        cannot satisfy the rule and is exempt by design."""
        workspace = self._workspace(
            tmp_path, {"duckdb_utils.py": MANUAL_QUOTE_SPELLINGS["f_string_quotes"]}
        )

        result = self._run_hook(workspace)

        assert result.returncode == 0, result.stdout + result.stderr

    def test_a_nested_duckdb_utils_is_not_exempt(self, tmp_path):
        """The exemption names one path, not any file called duckdb_utils.py."""
        workspace = self._workspace(
            tmp_path, {"partition/duckdb_utils.py": MANUAL_QUOTE_SPELLINGS["f_string_quotes"]}
        )

        result = self._run_hook(workspace)

        assert result.returncode != 0, result.stdout + result.stderr

    def test_the_allow_manual_quote_escape_hatch_is_honoured(self, tmp_path):
        """A deliberate exception stays possible -- per line, and visible in the
        diff that introduces it, which is what a file-scoped exclusion is not."""
        workspace = self._workspace(
            tmp_path,
            {
                FORMERLY_EXEMPT_MODULE: (
                    "def build(col):\n    return f'\"{col}\"'  # allow-manual-quote (#932)\n"
                )
            },
        )

        result = self._run_hook(workspace)

        assert result.returncode == 0, result.stdout + result.stderr


class TestManualQuoteRuleHasNoPathExemptions:
    """No filter may exempt a module: the arm's pipeline stages are pinned as a whitelist.

    A blacklist of exclusion spellings would miss the shapes nobody listed.
    """

    #: Every stage of the manual-quote pipeline, in order, normalised for whitespace: the search,
    #: the helper-module exemption, the per-line escape hatch, a comment filter, and `grep .`.
    _EXPECTED_STAGES = (
        "grep -rnE",
        "grep -v '^geoparquet_io/core/duckdb_utils.py:'",
        "grep -v 'allow-manual-quote'",
        "awk -F: '$3 !~ /^[[:space:]]*#/'",
        "grep .",
    )

    @staticmethod
    def _manual_quote_stages() -> list[str]:
        """The pipeline stages of the manual-quote arm, and only that arm."""
        script = _hook_script()
        marker = "Do not hand-roll SQL identifier quoting."
        assert marker in script, (
            "The manual-quote arm's error message has changed, so this test can "
            "no longer find the arm it is meant to pin. Update the marker rather "
            "than deleting the test."
        )
        # The arm is the `if <pipeline>; then` immediately above its message.
        head = script[: script.index(marker)]
        condition = head[head.rindex("if ") :]
        condition = condition[: condition.index("; then")]
        condition = condition[len("if ") :]
        # Undo the shell's backslash-newline line continuations.
        condition = condition.replace("\\\n", " ")
        # Split on pipeline pipes only. The grep pattern itself contains `|`
        # alternations, but those are never surrounded by whitespace.
        return [" ".join(stage.split()) for stage in re.split(r"\s\|\s", condition)]

    def test_the_manual_quote_arm_has_exactly_the_expected_stages(self):
        stages = self._manual_quote_stages()

        assert len(stages) == len(self._EXPECTED_STAGES), (
            "The manual-quote arm gained or lost a pipeline stage. A new stage "
            "is how a whole-module exemption gets in -- that is what #939 did to "
            f"core/{FORMERLY_EXEMPT_MODULE}, unnoticed until #946. Silence one "
            "line with a trailing '# allow-manual-quote' instead.\n"
            f"Expected {len(self._EXPECTED_STAGES)} stages, found {len(stages)}:\n"
            + "\n".join(f"  {stage}" for stage in stages)
        )
        for found, expected in zip(stages, self._EXPECTED_STAGES, strict=True):
            assert found.startswith(expected), (
                f"Manual-quote pipeline stage changed.\n  expected: {expected}\n  found:    {found}"
            )

    def test_the_only_path_the_arm_exempts_is_the_factory_module(self):
        """Read as a path question rather than a stage-list one, for the message."""
        # Stage 0 is the search itself, which names `geoparquet_io/` as its
        # root; only the filter stages after it can exempt anything.
        exempted = [
            stage
            for stage in self._manual_quote_stages()[1:]
            if ".py" in stage and FACTORY_MODULE not in stage
        ]

        assert not exempted, (
            "The manual-quote arm names a module other than "
            f"{FACTORY_MODULE}, which is the only path that may ever be exempt "
            "(it implements the helpers the rule points at). A file-scoped "
            "exclusion switches the whole rule off over that module.\n"
            + "\n".join(f"  {stage}" for stage in exempted)
        )

    def test_the_hook_is_not_narrowed_by_a_files_or_exclude_key(self):
        """`files:`/`exclude:` in the YAML would silence the hook above the script."""
        hook = _hook_entry()

        narrowing = {key: hook[key] for key in ("files", "exclude") if key in hook}

        assert not narrowing, (
            "The duckdb-antipatterns hook declares a files/exclude key. The "
            "script scans geoparquet_io/ itself (pass_filenames: false), so "
            "these do not narrow what is scanned -- but a 'files' pattern that "
            "matches nothing turns the whole hook into a skip. Leave both unset "
            f"so the hook always runs. Found: {narrowing}"
        )

    def test_the_real_extract_bigquery_module_needs_no_exemption(self):
        """extract_bigquery.py quotes identifiers per dialect.

        In GoogleSQL ``"..."`` is a string literal, so it needs _quote_bigquery_identifier().
        """
        source = (REPO_ROOT / "geoparquet_io" / "core" / FORMERLY_EXEMPT_MODULE).read_text(
            encoding="utf-8"
        )

        assert "quote_identifier(geom_col)" in source
        assert "_quote_bigquery_identifier(geom_col)" in source
        assert "allow-manual-quote" not in source


# One banned call per arm that must exempt a commented-out line and nothing else.
CRASHING_CALLS = (
    'con.execute("SELECT 1").fetch_arrow_table()',
    'con.execute("SELECT 1").to_arrow_table()',
    'con.execute("SELECT 1").fetch_record_batch(10)',
    'con.sql("SELECT TRY_CAST(wkt AS GEOMETRY) FROM t")',
)


@_NEEDS_BASH
def test_only_a_commented_out_crashing_call_is_exempt(tmp_path):
    """A trailing comment must not hide the call in front of it, whatever it says."""
    calls = [f"{call}  # ok under DuckDB 1.5 instead of 2.0" for call in CRASHING_CALLS]
    commented_out = [f"    # {call}" for call in CRASHING_CALLS]
    source = "\n".join([*calls, *commented_out, ""])

    result = run_hook_script(_hook_script(), core_tree(tmp_path, {"some_module.py": source}))

    reported = [
        line.split(":", 2)[2]
        for line in result.stdout.splitlines()
        if line.startswith("geoparquet_io/")
    ]
    assert sorted(reported) == sorted(calls), result.stdout + result.stderr
    assert result.returncode != 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
