"""The docstring and comment gate, ``scripts/check_comments.py``."""

import pytest

from scripts.check_comments import check, main

LONG_DOC = '"""One.\n\nTwo.\nThree.\n"""\n'
CLICK = '@cli.command()\ndef f():\n    """One.\n\n    Two since #12.\n    Three.\n    """\n'
API = 'def {name}(a):\n    """One.\n\n    Args:\n        a: The input.\n{extra}    """\n'
PUBLIC = API.format(name="f", extra="")
WRAPPED = API.format(name="f", extra="            More about it.\n")
PROSE = API.format(name="f", extra="\n    More prose.\n")
EXAMPLE = API.format(name="f", extra="\n    Example:\n        f(1)\n")
FLOOR = "# floor (89.2% on 2026-01-02, combined)\n"
STRINGS = 'a = "x # 1"\nb = """\n# 1\n# 2\n# 3\n"""\n'


def _codes(root, rel, text):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return [line.rsplit(": ", 1)[1].split()[0] for line in check(path, root)]


@pytest.mark.parametrize(
    ("rel", "code", "good", "bad"),
    [
        (
            "m.py",
            "DOC-LEN",
            ['"""One.\n\nTwo.\n"""\n', 'x = "a\x0cb\x1cc"\n', CLICK],
            [LONG_DOC, "if x:\n    def f():\n        " + LONG_DOC],
        ),
        ("m.py", "DOC-HIST", ['"""See https://x.org/1 #12."""\n'], ['"""No longer so."""\n']),
        (
            "m.py",
            "COM-LEN",
            ["# a\n# b\nx = 1\n# c\n", "# a\n# b\n# noqa: E501\n"],
            ["# a\n# b\n# c\n", "#: a\n#: b\n#: c\nx = 1\n"],
        ),
        (
            "m.py",
            "COM-HIST",
            ["# https://x.org/12 #12\n"],
            [FLOOR, "x = 1  # fixed in #12\n", "# Measured 2026-01-02\n", "# In May 2026\n"],
        ),
        (
            "geoparquet_io/api/t.py",
            "DOC-LEN",
            [PUBLIC],
            [WRAPPED, PROSE, EXAMPLE, API.format(name="_f", extra="")],
        ),
        ("geoparquet_io/core/t.py", "DOC-LEN", [], [PUBLIC]),
        ("tests/data/gen.py", "DOC-LEN", [LONG_DOC], []),
        ("pyproject.toml", "COM-HIST", [STRINGS, FLOOR], ["a = 1  # since #12\n"]),
        (".github/workflows/t.yml", "COM-LEN", ["a: 'issue #12'\n"], ["# a\n# b\n# c\n"]),
    ],
)
def test_check(tmp_path, rel, code, good, bad):
    assert [_codes(tmp_path, rel, text) for text in good] == [[]] * len(good)
    assert [_codes(tmp_path, rel, text) for text in bad] == [[code]] * len(bad)


def test_main_exit_status_and_file_filter(tmp_path, capsys):
    bad = tmp_path / "bad.py"
    bad.write_text(LONG_DOC, encoding="utf-8")
    notes = tmp_path / "notes.md"
    notes.write_text("# a\n# b\n# c\n", encoding="utf-8")
    assert main([str(notes)]) == 0
    assert main([str(bad), str(notes)]) == 1
    assert "bad.py:1: DOC-LEN" in capsys.readouterr().out
