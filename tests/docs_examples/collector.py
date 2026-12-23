"""Pytest glue: turn each fenced block in ``docs/guide/*.md`` into a test item.

An example passes when it exits zero; nothing here inspects what it wrote.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from tests.docs_examples.parser import Block, iter_blocks, strip_prompts
from tests.docs_examples.seeder import seed_workdir

#: Wall-clock ceiling for a single example. Generous — it exists to stop a
#: prompting or hanging command from wedging CI, not to police runtimes.
BLOCK_TIMEOUT_SECONDS = 120

#: Seconds for a ``network``-marked example, which has to finish a real download first (up to
#: ~724 MB for GAUL).
NETWORK_BLOCK_TIMEOUT_SECONDS = 600


def find_bash() -> str | None:
    """Locate a bash that can actually run scripts, or ``None``.

    Prefers Git Bash on Windows, where ``bash`` on ``PATH`` is usually the System32 WSL stub.
    """
    if sys.platform != "win32":
        return shutil.which("bash")
    for env_var in ("ProgramFiles", "ProgramFiles(x86)"):
        candidate = Path(os.environ.get(env_var, "")) / "Git" / "bin" / "bash.exe"
        if candidate.is_file():
            return str(candidate)
    found = shutil.which("bash")
    if found and "system32" not in found.lower():
        return found
    return None


#: Resolved once at import: every bash example in a run uses the same shell.
BASH = find_bash()


class DocExampleFile(pytest.File):
    """A guide page. Collects one item per executable fenced block."""

    def collect(self):
        docs_root = Path(str(self.path)).parent.parent
        for block in iter_blocks(Path(str(self.path)), docs_root):
            yield DocExampleItem.from_parent(self, name=block.test_id, block=block)


class DocExampleItem(pytest.Item):
    """One ``bash`` or ``python`` example from a guide page."""

    def __init__(self, *, block: Block, **kwargs):
        super().__init__(**kwargs)
        self.block = block
        self._apply_marks()

    def _apply_marks(self) -> None:
        directives = self.block.directives
        self.add_marker(pytest.mark.docs_example)
        if directives.network:
            self.add_marker(pytest.mark.network)
            # The network job caps a test at 180 s; a network block's own
            # subprocess budget is longer, so pytest must outlast it.
            self.add_marker(pytest.mark.timeout(NETWORK_BLOCK_TIMEOUT_SECONDS + 60))
        # Whole-pipeline examples are slow, including fast directives; their jobs pass
        # --timeout=600.
        self.add_marker(pytest.mark.slow)
        if directives.skip:
            reason = directives.skip_reason or "marked skip by a doctest directive"
            self.add_marker(pytest.mark.skip(reason=reason))
        platform_reason = directives.skipped_here(sys.platform)
        if platform_reason:
            self.add_marker(pytest.mark.skip(reason=f"{sys.platform}: {platform_reason}"))
        if directives.needs_tippecanoe and shutil.which("tippecanoe") is None:
            self.add_marker(pytest.mark.skip(reason="tippecanoe not installed"))
        if directives.needs_ogr and shutil.which("ogr2ogr") is None:
            self.add_marker(pytest.mark.skip(reason="ogr2ogr not installed"))
        if self.block.lang == "bash" and BASH is None:
            self.add_marker(
                pytest.mark.skip(reason="no usable bash (the Windows WSL stub is not a shell)")
            )

    def runtest(self) -> None:
        source = strip_prompts(self.block.source)
        if self.block.directives.prelude:
            source = self.block.directives.prelude + "\n" + source
        if self.block.directives.menu:
            refusal = menu_refusal_reason(self.block.lang, source, self.block.directives)
            if refusal:
                pytest.fail(refusal)
            for statement in split_statements(source):
                self._run_in_fresh_dir(statement)
            return
        self._run_in_fresh_dir(source)

    def _run_in_fresh_dir(self, source: str) -> None:
        workdir = seed_workdir(self._tmp_base() / "work")
        for command in self.block.directives.setup:
            self._run("bash", command, workdir, phase="setup")
        self._run(self.block.lang, source, workdir, phase="block")

    def _tmp_base(self) -> Path:
        slug = self.block.test_id.replace("/", "_").replace(":", "_").replace("[", "_")
        # _tmp_path_factory is private pytest API; fall back to tempfile if a pytest bump renames
        # it.
        factory = getattr(self.config, "_tmp_path_factory", None)
        if factory is not None:
            return factory.mktemp(slug.rstrip("]")[:30], numbered=True)
        return Path(tempfile.mkdtemp(prefix=slug.rstrip("]")[:30]))

    def _run(self, lang: str, source: str, workdir: Path, *, phase: str) -> None:
        script = workdir / (".doctest_block.sh" if lang == "bash" else ".doctest_block.py")
        script.write_text(
            source if lang == "python" else f"set -euo pipefail\n{source}\n",
            encoding="utf-8",
        )
        argv = [BASH, str(script)] if lang == "bash" else [sys.executable, str(script)]
        try:
            completed = subprocess.run(
                argv,
                cwd=workdir,
                env=_subprocess_env(),
                capture_output=True,
                encoding="utf-8",
                errors="replace",
                timeout=block_timeout(self.block),
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise DocExampleFailure(
                self.block, phase, source, -1, "", f"timed out after {exc.timeout}s"
            ) from None
        if completed.returncode != 0:
            raise DocExampleFailure(
                self.block, phase, source, completed.returncode, completed.stdout, completed.stderr
            )

    def repr_failure(self, excinfo, style=None):  # noqa: ARG002
        if isinstance(excinfo.value, DocExampleFailure):
            return str(excinfo.value)
        return super().repr_failure(excinfo)

    def reportinfo(self):
        # The 0-based line pytest wants; points at the opening fence.
        return self.path, self.block.line - 1, self.block.test_id


class DocExampleFailure(Exception):
    """A documentation example that exited non-zero.

    Formats itself as the doc location, the source that ran, and the output.
    """

    def __init__(
        self, block: Block, phase: str, source: str, returncode: int, stdout: str, stderr: str
    ):
        super().__init__(block.test_id)
        self.block, self.phase = block, phase
        self.source, self.returncode = source, returncode
        self.stdout, self.stderr = stdout, stderr

    def __str__(self) -> str:
        where = f"{self.block.path}:{self.block.line}"
        header = f"{self.block.lang} example failed (exit {self.returncode}) at {where}"
        if self.phase == "setup":
            header = f"doctest setup= command failed (exit {self.returncode}) for {where}"
        parts = [header, "", _indent(self.source, "  | ")]
        if self.stdout.strip():
            parts += ["", "--- stdout ---", _tail(self.stdout)]
        if self.stderr.strip():
            parts += ["", "--- stderr ---", _tail(self.stderr)]
        parts += ["", *self._advice()]
        return "\n".join(parts)

    def _advice(self) -> list[str]:
        """Closing lines: what the reader should do about this failure.

        A failed network block is usually a download that did not happen, not a documentation error.
        """
        if not self.block.directives.network:
            return [
                "Fix the example, or mark it in the doc with an HTML comment on the",
                'line above the fence, e.g. <!-- doctest: skip="needs credentials" -->.',
            ]
        return [
            "This block is marked <!-- doctest: network -->: it needs the internet",
            "and a real download (the boundary datasets run to hundreds of MB), so",
            "it runs only in the network lane and only against live third-party",
            "services. A failure here usually means the download was slow, blocked",
            "or unavailable — not that the documented command is wrong. Check the",
            "network before editing the doc, and note that the whole docs lane is",
            'meant to be run as -m "docs_example and not network".',
        ]


#: Shell syntax that makes "one line, one independent command" untrue. A menu
#: block containing any of it is refused rather than mis-split.
_NOT_A_MENU = re.compile(r"^\s*(for|while|if|case|function)\b|<<|\$\(|`|^\s*\w+=", re.M)


def split_statements(source: str) -> list[str]:
    """Split a menu block into its individual commands, each with the comments that introduce it.

    A statement starts at a non-indented line and continues past a trailing backslash, |, && or ||.
    """
    statements: list[str] = []
    pending: list[str] = []
    continuing = False
    for line in source.split("\n"):
        stripped = line.strip()
        if not stripped and not continuing:
            continue
        starts_new = not continuing and not line[:1].isspace()
        if starts_new and any(not ln.strip().startswith("#") for ln in pending):
            statements.append("\n".join(pending))
            pending = []
        pending.append(line)
        continuing = stripped.endswith(("\\", "|", "&&", "||"))
    if pending and any(not ln.strip().startswith("#") for ln in pending):
        statements.append("\n".join(pending))
    return statements


def menu_refusal_reason(lang: str, source: str, directives) -> str | None:
    """Why this block may not be treated as a menu, or ``None`` if it may."""
    if not directives.menu:
        return None
    if lang != "bash":
        return "the menu directive only applies to bash blocks"
    if directives.prelude:
        # Combined, the prelude line would be split off as its own alternative and run alone.
        return "menu and prelude cannot be combined (menu is bash, prelude is Python)"
    problem = check_menu_is_splittable(source)
    return f"menu directive refused: {problem}" if problem else None


def check_menu_is_splittable(source: str) -> str | None:
    """Return why ``source`` may not be treated as a menu, or ``None``."""
    match = _NOT_A_MENU.search(source)
    if match:
        return (
            f"contains shell syntax that is not a standalone command "
            f"({match.group(0).strip()!r}); the lines are a script, not a menu"
        )
    return None


def block_timeout(block: Block) -> int:
    """Seconds this block gets before it is killed."""
    if block.directives.network:
        return NETWORK_BLOCK_TIMEOUT_SECONDS
    return BLOCK_TIMEOUT_SECONDS


def _subprocess_env() -> dict[str, str]:
    """Environment for an example: the project's venv first on ``PATH``."""
    env = dict(os.environ)
    venv_bin = str(Path(sys.executable).parent)
    env["PATH"] = venv_bin + os.pathsep + env.get("PATH", "")
    env["NO_COLOR"] = "1"
    env["COLUMNS"] = "100"
    # Examples must never inherit the harness's own coverage instrumentation.
    env.pop("COV_CORE_SOURCE", None)
    return env


def _indent(text: str, prefix: str) -> str:
    return "\n".join(prefix + line for line in text.rstrip("\n").split("\n"))


def _tail(text: str, limit: int = 40) -> str:
    lines = text.rstrip("\n").split("\n")
    if len(lines) <= limit:
        return _indent(text, "  ")
    return _indent(
        "\n".join([f"... {len(lines) - limit} earlier lines ...", *lines[-limit:]]), "  "
    )
