"""Cap docstrings and comment blocks at 2 lines and ban history in them.

Usage: ``python scripts/check_comments.py FILE...``. The exit status is 1 on any finding.
"""

from __future__ import annotations

import ast
import os
import re
import sys
import textwrap
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CAP = 2
MONTHS = "january|february|march|april|may|june|july|august|september|october|november|december"
HISTORY = re.compile(
    rf"(?<![\w&/])#\d+\b|(?i:\b(used to|no longer|previously|formerly)\b)"
    rf"|\b20\d\d-\d\d-\d\d\b|(?i:\b({MONTHS})\s+20\d\d\b)"
)
# scripts/coverage_floor.py rewrites this dated figure in pyproject.toml.
MEASURED = re.compile(r"\(\d+\.\d+% on \d{4}-\d{2}-\d{2},")
PRAGMA = re.compile(
    r"#!|#\s*(noqa|type:|pragma|fmt:|pyright:|mypy:|nosec|zizmor:|codespell:|pylint:|ruff:)"
)
# A YAML quoted value, blanked so a "#" inside it is not a comment. A word apostrophe opens no quote.
QUOTED = re.compile(r"\"(?:\\.|[^\"\\])*\"|(?<!\w)'[^']*'")
TRAILING = re.compile(r"(?:^|\s)(#.*)$")
COVERED = re.compile(
    r"(^|/)([^/]+\.toml|\.pre-commit-config\.yaml|\.github/workflows/[^/]+\.yml|[^/]+\.py)$"
)
FIXTURES = re.compile(r"^tests/(data|fixtures)/")
API = "geoparquet_io/api/"
SECTION = re.compile(r"(Args|Returns|Raises|Yields|Attributes):\s*$")
DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)

Node = ast.Module | ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef


def _hist(text: str) -> bool:
    return "://" not in text and bool(HISTORY.search(text))


def _comments(lines: list[tuple[int, str, bool]]) -> list[tuple[int, str]]:
    """Check ``(row, text, alone)`` comments for block length and history."""
    found: list[tuple[int, str]] = []
    run, last = 0, -1
    for row, text, alone in lines:
        if _hist(text):
            found.append((row, "COM-HIST history in a comment"))
        if alone and not PRAGMA.match(text):
            run, last = (run + 1 if row == last + 1 else 1), row
            if run == CAP + 1:
                found.append((row, f"COM-LEN comment block over {CAP} lines"))
    return found


def _toml_comment(row: str, state: str) -> tuple[int, str]:
    """The column of the comment on a TOML line, or -1, and the string still open at its end."""
    i = 0
    while i < len(row):
        if state:
            if row.startswith(state, i):
                # A multiline string may end in up to two extra quotes before its delimiter.
                run = len(row[i : i + 5]) - len(row[i : i + 5].lstrip(state[0]))
                i, state = i + (run if len(state) == 3 else 1), ""
            else:
                i += 2 if state[0] == '"' and row[i] == "\\" else 1
            continue
        delim = next((d for d in ('"""', "'''", '"', "'") if row.startswith(d, i)), "")
        if delim:
            i, state = i + len(delim), delim
        elif row[i] == "#":
            return i, state
        else:
            i += 1
    return -1, state if len(state) == 3 else ""


def _config_comments(rows: list[str], toml: bool) -> list[tuple[int, str, bool]]:
    """``(row, text, alone)`` for each comment of a TOML or YAML file, outside quoted values."""
    found: list[tuple[int, str, bool]] = []
    state = ""
    for n, row in enumerate(rows, 1):
        if toml:
            start, state = _toml_comment(row, state)
        else:
            hit = TRAILING.search(QUOTED.sub(lambda m: "x" * len(m[0]), row))
            start = hit.start(1) if hit else -1
        if start >= 0:
            found.append((n, row[start:].strip(), not row[:start].strip()))
    return found


def _is_click(node: Node) -> bool:
    decorators = getattr(node, "decorator_list", [])
    funcs = [d.func if isinstance(d, ast.Call) else d for d in decorators]
    return any(isinstance(f, ast.Attribute) and f.attr in {"command", "group"} for f in funcs)


def _too_long(doc: str, sections: bool) -> bool:
    """Whether a docstring breaks the cap; ``sections`` allows one-line Google section entries."""
    head, *rest = doc.splitlines()
    lines = [head.strip(), *textwrap.dedent("\n".join(rest)).splitlines()]
    cut = next((i for i, line in enumerate(lines) if SECTION.match(line)), len(lines))
    if sum(1 for line in lines[: cut if sections else None] if line.strip()) > CAP:
        return True
    body = [len(s) - len(s.lstrip()) for s in lines[cut:] if s.strip() and not SECTION.match(s)]
    return sections and any(indent != body[0] or not indent for indent in body)


def _definitions(tree: ast.Module) -> list[tuple[Node, bool]]:
    """Every node that can hold a docstring, with whether its whole path is public."""
    found: list[tuple[Node, bool]] = [(tree, True)]
    stack: list[tuple[ast.AST, bool]] = [(tree, True)]
    while stack:
        parent, public = stack.pop()
        for child in ast.iter_child_nodes(parent):
            shown = public
            if isinstance(child, DEFS):
                shown = public and (child.name.startswith("__") or not child.name.startswith("_"))
                found.append((child, shown))
            stack.append((child, shown))
    return found


def _docstrings(tree: ast.Module, rel: str) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node, public in _definitions(tree):
        doc = ast.get_docstring(node, clean=False)
        # A Click docstring is the --help text, so neither rule applies to it.
        if not doc or _is_click(node):
            continue
        start = node.body[0].lineno
        found += [
            (start + n, "DOC-HIST history in a docstring")
            for n, line in enumerate(doc.split("\n"))
            if _hist(line)
        ]
        if _too_long(doc, public and rel.startswith(API)):
            found.append((start, f"DOC-LEN docstring over {CAP} lines or off the section format"))
    return found


def check(path: Path, root: Path) -> list[str]:
    """Return the findings for one file as ``path:line: CODE message`` lines."""
    try:
        rel = Path(os.path.relpath(path.resolve(), root.resolve())).as_posix()
    except ValueError:  # Windows: the file is on another drive than the repo.
        rel = path.as_posix()
    if FIXTURES.match(rel):
        return []
    # str.splitlines would also break on form feeds and separators inside string literals.
    rows = path.read_text(encoding="utf-8").split("\n")
    if rel == "pyproject.toml":
        rows = [MEASURED.sub("(", row) for row in rows]
    if path.suffix != ".py":
        found = _comments(_config_comments(rows, path.suffix == ".toml"))
    else:
        with path.open("rb") as handle:
            toks = [t for t in tokenize.tokenize(handle.readline) if t.type == tokenize.COMMENT]
        found = _comments(
            [(t.start[0], t.string, rows[t.start[0] - 1].lstrip()[:1] == "#") for t in toks]
        )
        found += _docstrings(ast.parse(path.read_bytes()), rel)
    return [f"{path}:{row}: {msg}" for row, msg in sorted(found)]


def main(argv: list[str] | None = None) -> int:
    """Check the given files and print one line per finding."""
    args = sys.argv[1:] if argv is None else argv
    files = [Path(a) for a in args if COVERED.search(Path(a).as_posix())]
    findings = [line for f in files for line in check(f, ROOT)]
    if findings:
        print("\n".join(findings))
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
