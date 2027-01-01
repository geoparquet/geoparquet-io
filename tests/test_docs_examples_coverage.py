"""Prove no skipped fence is hiding commands that would pass.

Runs each statement of every skipped local bash fence; one that exits 0 must not be skipped.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from tests.docs_examples.collector import BASH, split_statements
from tests.docs_examples.parser import iter_fences
from tests.docs_examples.seeder import seed_workdir

GUIDE_DIR = Path(__file__).resolve().parent.parent / "docs" / "guide"
DOCS_ROOT = GUIDE_DIR.parent
GUIDE_PAGES = sorted(GUIDE_DIR.glob("*.md"))

#: Fences this check cannot judge: they need the network, credentials, a plugin or a tool. The
#: installers and --clear-cache must stay here, because the audit runs candidates for real.
UNJUDGEABLE = re.compile(
    r"s3://|gs://|az://|r2://|https?://|bigquery|carto|arcgis|wfs|source\.coop"
    r"|docker|xclip|tippecanoe|fiboa|myplugin|pyproject|Set-Clipboard|uv (pip|add|init)"
    r"|pbcopy|--clear-cache|uv tool|pipx|pip (install|uninstall)|sudo|brew|apt(-get)? ",
    re.I,
)

PER_COMMAND_TIMEOUT = 120


def statement_groups(source: str) -> list[list[str]]:
    """Split a fence into statements with the collector's :func:`split_statements`.

    It drops comment-only groups, on which bash would exit 0 like a passing command.
    """
    return [statement.split("\n") for statement in split_statements(source)]


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + env.get("PATH", "")
    env["NO_COLOR"] = "1"
    env["COLUMNS"] = "100"
    return env


def _passes(statement: str, setups: tuple[str, ...]) -> bool:
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        seed_workdir(work)
        try:
            for command in setups:
                subprocess.run(
                    [BASH, "-c", f"set -euo pipefail\n{command}"],
                    cwd=work,
                    env=_env(),
                    capture_output=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=PER_COMMAND_TIMEOUT,
                    check=False,
                )
            script = work / "statement.sh"
            script.write_text(f"set -euo pipefail\n{statement}\n", encoding="utf-8")
            done = subprocess.run(
                [BASH, str(script)],
                cwd=work,
                env=_env(),
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                timeout=PER_COMMAND_TIMEOUT,
                check=False,
            )
        except subprocess.TimeoutExpired:
            # A hung setup or statement cannot be judged; err on the side of
            # "does not pass" so the fence's skip stands.
            return False
        return done.returncode == 0


def _candidate_fences(page: Path):
    for block in iter_fences(page, DOCS_ROOT):
        directives = block.directives
        if block.lang != "bash" or not directives.skip:
            continue
        if directives.demonstrates_error or UNJUDGEABLE.search(block.source):
            continue
        groups = statement_groups(block.source)
        # Single-command fences count too: one may quietly start to pass while the fence claims it
        # cannot.
        if groups:
            yield block, groups


@pytest.mark.slow
@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_no_skipped_fence_hides_a_working_command(page: Path):
    """A skipped fence must not contain a command that passes on its own."""
    if BASH is None:
        pytest.skip("no usable bash (the Windows WSL stub is not a shell)")
    offenders = []
    for block, groups in _candidate_fences(page):
        passing = [
            "\n".join(g).strip() for g in groups if _passes("\n".join(g), block.directives.setup)
        ]
        if passing:
            offenders.append(
                f"{page.name}:{block.line} — {len(passing)} of {len(groups)} commands pass\n"
                f"      reason given: {block.directives.skip_reason!r}\n"
                + "".join(f"      passes: {p.splitlines()[-1][:88]}\n" for p in passing[:3])
            )
    assert not offenders, (
        "Skipped fence(s) hiding commands that work:\n"
        + "".join(offenders)
        + "\nSplit the fence so the working commands run (use `menu` when they are\n"
        "alternatives writing the same output), and leave the skip on the rest.\n"
        "If the fence deliberately shows a command failing, add `demonstrates-error`."
    )
