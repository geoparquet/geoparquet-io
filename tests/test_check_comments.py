"""The docstring and comment gate, ``scripts/check_comments.py``."""

import pytest

from scripts.check_comments import check, main

LONG_DOC = '"""One.\n\nTwo.\nThree.\n"""\n'
HELP = '@cli.command()\ndef f():\n    """One.\n\n    Two since #12.\n    Three.\n    """\n'
SECTIONS = 'def {name}(a):\n    """One.\n\n    Args:\n        a: The input.\n{extra}    """\n'
WRAPPED = "            More about it.\n"


def _codes(root, rel, text):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return [line.rsplit(": ", 1)[1].split()[0] for line in check(path, root)]


@pytest.mark.parametrize(
    ("rel", "text", "codes"),
    [
        ("m.py", '"""One.\n\nTwo.\n"""\n', []),
        ("m.py", LONG_DOC, ["DOC-LEN"]),
        ("m.py", "# a\n# b\nx = 1\n# c\n", []),
        ("m.py", "# a\n# b\n# c\n", ["COM-LEN"]),
        ("m.py", "#: a\n#: b\n#: c\nx = 1\n", ["COM-LEN"]),
        ("m.py", "# a\n# b\n# noqa: E501\n", []),
        ("m.py", "x = 1  # fixed in #12\n", ["COM-HIST"]),
        ("m.py", "# see https://github.com/o/r/issues/12 #12\n", []),
        ("m.py", '"""This no longer applies."""\n', ["DOC-HIST"]),
        ("m.py", "# Measured 2026-01-02\n", ["COM-HIST"]),
        ("m.py", "if x:\n    def f():\n        " + LONG_DOC, ["DOC-LEN"]),
        ("m.py", 'x = "a\x0cb\x1cc"\n', []),
        ("m.py", HELP, []),
        ("geoparquet_io/api/t.py", SECTIONS.format(name="f", extra=""), []),
        ("geoparquet_io/api/t.py", SECTIONS.format(name="f", extra=WRAPPED), ["DOC-LEN"]),
        ("geoparquet_io/api/t.py", SECTIONS.format(name="_f", extra=""), ["DOC-LEN"]),
        ("geoparquet_io/core/t.py", SECTIONS.format(name="f", extra=""), ["DOC-LEN"]),
        ("tests/data/gen.py", LONG_DOC, []),
        ("pyproject.toml", 'a = "x # 1"\nb = """\n# 1\n# 2\n# 3\n"""\n', []),
        ("pyproject.toml", "a = 1  # since #12\n", ["COM-HIST"]),
        (".github/workflows/t.yml", "a: 'issue #12'\n# a\n# b\n# c\n", ["COM-LEN"]),
    ],
)
def test_check(tmp_path, rel, text, codes):
    assert _codes(tmp_path, rel, text) == codes


def test_main_exit_status_and_file_filter(tmp_path, capsys):
    bad = tmp_path / "bad.py"
    bad.write_text(LONG_DOC, encoding="utf-8")
    notes = tmp_path / "notes.md"
    notes.write_text("# a\n# b\n# c\n", encoding="utf-8")
    assert main([str(notes)]) == 0
    assert main([str(bad), str(notes)]) == 1
    assert "bad.py:1: DOC-LEN" in capsys.readouterr().out
