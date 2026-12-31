"""Guard the docs-as-tests harness against silent opt-outs.

Every example must be reachable; ratchets hold the skipped and the executed counts.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.docs_examples.parser import (
    EXECUTABLE_LANGUAGES,
    INERT_LANGUAGES,
    Block,
    DirectiveSyntaxError,
    iter_fences,
    strip_prompts,
)

GUIDE_DIR = Path(__file__).resolve().parent.parent / "docs" / "guide"
DOCS_ROOT = GUIDE_DIR.parent

#: Ratchets on the skipped and executed block counts. Moving either needs a justification in the
#: pull request, such as an example that needs credentials or DuckDB >= 2.0.
MAX_SKIPPED_BLOCKS = 262
MIN_EXECUTED_BLOCKS = 217

#: Looks like a command rather than prose or sample output.
_COMMAND_LIKE = re.compile(r"^\s*(gpio\s|import geoparquet_io|from geoparquet_io\s)")

#: Commands that mutate the real machine. The harness runs fences unconfined, so an unskipped one
#: would install, uninstall or escalate for whoever runs the suite.
_MUTATES_ENVIRONMENT = re.compile(
    r"^\s*(sudo\s"
    r"|pipx\s+(install|uninstall|inject|uninject)\s"
    r"|pip\s+(install|uninstall)\s"
    r"|uv\s+tool\s"
    r"|brew\s+(install|uninstall)\s"
    r"|apt(-get)?\s+(install|remove)\s"
    r"|rm\s+-[a-z]*rf?\s+[~/])"
)

#: Lines that need the internet, per fence language; the largest downloads 724 MB. Installing a
#: DuckDB extension (h3, s2, a5) is not listed: it is small, happens once, and CI does it first.
_SOURCE_COOP = re.compile(r"\bdata\.source\.coop\b")
# `gpio` at the start of a line or after a pipe, past any VAR=value and global options.
_GPIO = r"(?:^|[|;&])\s*(?:\w+=\S*\s+)*gpio\s+(?:--?[\w-]+(?:[= ]\S+)?\s+)*"
_NEEDS_NETWORK = {
    "bash": {
        # Downloads GAUL/Overture administrative boundaries to tag each row.
        "gpio add admin-divisions": re.compile(_GPIO + r"add\s+admin-divisions\b"),
        # Same download, then splits the file by the boundaries it fetched.
        "gpio partition admin": re.compile(_GPIO + r"partition\s+admin\b"),
        # Aggregates into Overture administrative regions; fetches them first.
        "gpio process aggregate admin": re.compile(_GPIO + r"process\s+aggregate\s+admin\b"),
        # Names the remote boundary dataset for any of the commands above.
        "--dataset gaul/overture": re.compile(r"--dataset[= ]\s*(gaul|overture)\b"),
        "gpio extract <service>": re.compile(
            _GPIO + r"extract\s+(arcgis|bigquery|carto|wfs)(\s|$)"
        ),
        "source.coop": _SOURCE_COOP,
        # The upstream Overture CLI, which streams from their S3 bucket.
        "overturemaps": re.compile(r"\boverturemaps\b"),
    },
    "python": {
        "add_admin_divisions": re.compile(r"\badd_admin_divisions\s*\("),
        "partition_by_admin": re.compile(r"\bpartition_by_admin\s*\("),
        "aggregate_admin": re.compile(r"\baggregate_admin\s*\("),
        "from_<service>": re.compile(
            r"\b(extract_arcgis|read_bigquery|from_(arcgis|bigquery|carto|wfs|wfs_layers))\s*\("
        ),
        "source.coop": _SOURCE_COOP,
    },
}

GUIDE_PAGES = sorted(GUIDE_DIR.glob("*.md"))


def _all_fences():
    for page in GUIDE_PAGES:
        yield from iter_fences(page, DOCS_ROOT)


def test_guide_pages_are_present():
    """A collection bug that finds no pages would make every test below vacuous."""
    assert len(GUIDE_PAGES) >= 20


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_every_fence_uses_a_known_language(page: Path):
    """No aliases. ```sh and ```py look runnable but would never run."""
    known = set(EXECUTABLE_LANGUAGES) | set(INERT_LANGUAGES)
    unknown = [
        f"{block.path.name}:{block.line} uses ```{block.lang}"
        for block in iter_fences(page, DOCS_ROOT)
        if block.lang not in known
    ]
    assert not unknown, (
        "Unknown fence language(s):\n  "
        + "\n  ".join(unknown)
        + f"\nUse one of {sorted(known)}. Executable ones are {list(EXECUTABLE_LANGUAGES)}; "
        "anything else is treated as inert prose and never runs."
    )


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_every_fence_marker_belongs_to_a_block(page: Path):
    """No stray ``` markers: every one opens or closes a block the parser found.

    One stray marker shifts the pairing of every later fence, so a real block is never collected.
    """
    lines = page.read_text(encoding="utf-8").split("\n")
    markers = {i for i, line in enumerate(lines, start=1) if line.strip().startswith("```")}
    paired = set()
    for block in iter_fences(page, DOCS_ROOT):
        paired.add(block.line)
        paired.add(block.end_line)
    stray = sorted(markers - paired)
    # The first unpaired marker is the one that broke the pairing; the rest are
    # usually its downstream fallout, so lead with it.
    assert not stray, (
        f"{page.name}: first stray ``` is on line {stray[0]}; unpaired marker(s) "
        f"on line(s) {stray} do not open or close any "
        "block the parser can pair. A stray marker silently swallows the next "
        "real code block — delete it, or close the fence it belongs to."
    )


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_directives_parse(page: Path):
    """A typo'd directive must fail here, not quietly leave a block unguarded."""
    try:
        list(iter_fences(page, DOCS_ROOT))
    except DirectiveSyntaxError as exc:
        pytest.fail(f"{page.name}: {exc}")


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_opting_out_requires_a_reason(page: Path):
    """``skip`` with no reason is an unexplained hole in the coverage."""
    unexplained = [
        f"{block.path.name}:{block.line}"
        for block in iter_fences(page, DOCS_ROOT)
        if block.executable and block.directives.skip and not block.directives.skip_reason.strip()
    ]
    assert not unexplained, (
        "Blocks skipped without a reason:\n  "
        + "\n  ".join(unexplained)
        + '\nWrite <!-- doctest: skip="why" --> so the next reader knows.'
    )


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_commands_are_not_hidden_in_inert_fences(page: Path):
    """A command in an inert fence escapes the harness, so it must be a stated decision."""
    hidden = [
        f"{block.path.name}:{block.line} (```{block.lang or 'text'})"
        for block in iter_fences(page, DOCS_ROOT)
        if not block.executable
        and _COMMAND_LIKE.match(block.source.lstrip("\n"))
        and not block.directives.present
    ]
    assert not hidden, (
        "Command-like content in a fence the harness cannot run:\n  "
        + "\n  ".join(hidden)
        + "\nEither fence it as ```bash/```python so it is executed, or mark it"
        ' <!-- doctest: skip="why this cannot run" -->.'
    )


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_no_runnable_fence_mutates_the_real_environment(page: Path):
    """A fence that installs, uninstalls or escalates must carry a ``skip`` directive."""
    offenders = [
        f"{block.path.name}:{block.line}: {line.strip()}"
        for block in iter_fences(page, DOCS_ROOT)
        if block.executable and block.directives.runs and block.lang == "bash"
        for line in block.source.split("\n")
        if _MUTATES_ENVIRONMENT.match(line)
    ]
    assert not offenders, (
        "Runnable fence(s) contain commands that mutate the real environment:\n  "
        + "\n  ".join(offenders)
        + '\nMark the fence <!-- doctest: skip="..." --> so the harness never runs it.'
    )


def _lines_that_run(block: Block) -> Iterator[tuple[str, str]]:
    """``(language, line)`` for the fence and what its directives add to it."""
    for command in block.directives.setup:
        yield "bash", command
    for source in (block.directives.prelude, strip_prompts(block.source)):
        for line in source.split("\n"):
            yield block.lang, line


def _unmarked_network_lines(page: Path) -> list[str]:
    """Lines that need the internet in a fence marked neither ``network`` nor ``skip``."""
    return [
        f"{block.path.name}:{block.line}: matched {name!r} in {line.strip()!r}"
        for block in iter_fences(page, DOCS_ROOT)
        if block.executable and not (block.directives.network or block.directives.skip)
        for lang, line in _lines_that_run(block)
        for name, pattern in _NEEDS_NETWORK[lang].items()
        if pattern.search(line)
    ]


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_network_fences_carry_the_network_directive(page: Path):
    """A fence that needs the internet must be deselected by ``-m "not network"``, or skipped."""
    offenders = _unmarked_network_lines(page)
    assert not offenders, (
        "Fence(s) needing the network but not marked for the network lane:\n  "
        + "\n  ".join(offenders)
        + "\nPut <!-- doctest: network --> on the line above the fence so it runs"
        ' only in the network CI lane, or <!-- doctest: skip="why" --> if it'
        " cannot run at all."
    )


@pytest.mark.parametrize(
    ("fence", "name"),
    [
        ("python\ntable.partition_by_admin('out/', dataset='gaul')", "partition_by_admin"),
        ("python\ngpio.extract_arcgis('https://example.com/FeatureServer/0')", "from_<service>"),
        (
            "bash\n$ gpio add bbox in.parquet | TMPDIR=/tmp gpio -v add admin-divisions - out.parquet",
            "gpio add admin-divisions",
        ),
    ],
)
def test_the_network_guard_sees_an_unmarked_fence(tmp_path: Path, fence: str, name: str):
    page = tmp_path / "page.md"
    page.write_text(f"```{fence}\n```\n", encoding="utf-8")
    assert [f"matched {name!r}" in line for line in _unmarked_network_lines(page)] == [True]

    page.write_text(f"<!-- doctest: network -->\n```{fence}\n```\n", encoding="utf-8")
    assert _unmarked_network_lines(page) == []

    setup = '<!-- doctest: setup="gpio extract carto URL t in.parquet" -->'
    page.write_text(f"{setup}\n```python\nread('in.parquet')\n```\n", encoding="utf-8")
    assert ["gpio extract" in line for line in _unmarked_network_lines(page)] == [True]


def test_opt_outs_do_not_creep():
    """Ratchet: opting a block out has to stay unusual enough to notice."""
    skipped = [b for b in _all_fences() if b.executable and b.directives.skip]
    assert len(skipped) <= MAX_SKIPPED_BLOCKS, (
        f"{len(skipped)} guide blocks are skipped, over the agreed ceiling of "
        f"{MAX_SKIPPED_BLOCKS}. Make the example runnable instead, or raise the "
        "ceiling in this test and say why in the pull request."
    )


def test_most_examples_actually_run():
    """Ratchet the other way: the suite must keep executing real examples."""
    executed = [b for b in _all_fences() if b.executable and b.directives.runs]
    assert len(executed) >= MIN_EXECUTED_BLOCKS, (
        f"only {len(executed)} guide blocks execute, below the floor of "
        f"{MIN_EXECUTED_BLOCKS}; the docs-as-tests harness is being hollowed out."
    )
