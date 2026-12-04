"""Guard the docs-as-tests harness against silent opt-outs.

The point of running the guides' examples is that a broken example turns CI red.
That only holds if every example is *reachable* by the harness. There are four
ways a block can slip out of reach, and one test here for each:

1. It is fenced with a language the harness does not execute (```sh, ```py,
   ```console) — collected by nobody, noticed by nobody.
2. A stray ``` marker upstream shifts the fence pairing, so the block is
   swallowed into the body of a phantom one. This was live in benchmarks.md and
   hid a real bash block; nothing about the rendered page looked wrong.
3. It carries a directive the parser cannot read, or opts out with no stated
   reason.
4. It is fenced as prose (```text) while actually containing commands.

Plus ratchets in both directions: opt-outs may not creep up, and the number of
blocks that actually execute may not quietly fall.

These are cheap string checks, so they live in the fast suite where they gate
every pull request.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.docs_examples.parser import (
    EXECUTABLE_LANGUAGES,
    INERT_LANGUAGES,
    DirectiveSyntaxError,
    iter_fences,
)

GUIDE_DIR = Path(__file__).resolve().parent.parent / "docs" / "guide"
DOCS_ROOT = GUIDE_DIR.parent

#: Ratchets, set ~15 blocks either side of the current counts (228 skipped, 232
#: executed - review moved 17 fences to skip: illustrative WFS endpoints that
#: could only fail, plus install/uninstall commands that mutate the real
#: environment). The headroom keeps ordinary doc edits from tripping them while
#: still catching a drift of any size; moving either number is a deliberate act
#: that shows up in a diff and needs a justification in the pull request.
# 243 -> 244: the --simplify-crs guide example (#1197) needs the optional
# simplify extra AND an unseeded per-UTM-zone input file, so it cannot run.
# 244 -> 249: merging main (new convert/extract guide examples,
# #1189/#1182) makes both sides' skipped blocks count together with the new
# process-simplify/raster guide pages; neither side alone passed its ceiling.
# 249 -> 251: the `add bbox-metadata --bbox-name` pair in add.md. Its whole
# premise is a bbox struct ANOTHER tool wrote under a name gpio will not vouch
# for, so the input cannot be seeded with gpio commands: every gpio write that
# produces such a column also declares it, which is the case the example is not
# about. Same reason as the `file_with_bbox.parquet` block above it.
# 251 -> 253: the `extract bigquery --sql` CLI/Python pair in extract.md. It
# runs a GoogleSQL query job, which needs BigQuery credentials and a billing
# project; there is no local stand-in for bigquery_query().
# 253 -> 255: the spherical-edges repair-skip CLI/Python pair in convert.md
# (#1287). It needs an input whose geo metadata declares `edges: spherical`;
# no gpio command writes that declaration onto the seeded sample data, and
# hand-building one inline would drown the two-line example it illustrates.
# tests/test_skip_planar_repair_spherical_edges.py runs the real thing.
# 255 -> 256: the `RemoteOptions` CLI example in remote-files.md (#1436). It
# names an AWS profile, an S3-compatible endpoint and a bucket, so it needs
# cloud credentials; its Python twin is runnable, because building the value is
# the half of the pair that has no store in it.
# 256 -> 259: the "Apache Iceberg Output" CLI/Python pair and the "sort first"
# tip in convert.md (Iceberg output, Task 3). All three run `gpio convert
# iceberg`, which refuses outright on DuckDB < 2.0 -- the runtime floor
# `tests/test_convert_iceberg_cli.py` and `tests/test_iceberg.py` already pin
# with a fake and a real DuckDB 2.0.1; the docs harness has no matching
# version-gated skip.
# 259 -> 261: the `--location` CLI/Python pair in convert.md (Iceberg output,
# Task 4). Same reason as the pair above: both run `gpio convert iceberg`,
# which needs DuckDB >= 2.0; `tests/test_iceberg.py`'s
# `test_relocate_then_read_from_new_path` and
# `test_convert_iceberg_cli.py::test_location_relocates_the_written_table`
# already run it for real under a pinned DuckDB 2.0.1.
# 261 -> 262: the "File layout and compression" Python example in convert.md
# (Iceberg output review). Its CLI twin replaces the old "sort first" tip's
# single block rather than adding one, so the pair costs one net block; both
# run `gpio convert iceberg`, which needs DuckDB >= 2.0 for the same reason as
# every entry above, and `tests/test_iceberg.py` runs the real thing
# (`test_target_file_size_splits_files_and_keeps_the_input_order`).
MAX_SKIPPED_BLOCKS = 262
MIN_EXECUTED_BLOCKS = 217

#: Looks like a command rather than prose or sample output.
_COMMAND_LIKE = re.compile(r"^\s*(gpio\s|import geoparquet_io|from geoparquet_io\s)")

#: Commands that reach outside the seeded temp directory and mutate the real
#: machine. The harness runs fences unconfined as the developer, so an
#: unskipped fence with one of these does not test a doc example - it
#: installs, uninstalls, or escalates on whoever runs the suite. This already
#: happened three times before the guard existed (pipx installs from PyPI and
#: a uv tool uninstall of the developer's global gpio).
_MUTATES_ENVIRONMENT = re.compile(
    r"^\s*(sudo\s"
    r"|pipx\s+(install|uninstall|inject|uninject)\s"
    r"|pip\s+(install|uninstall)\s"
    r"|uv\s+tool\s"
    r"|brew\s+(install|uninstall)\s"
    r"|apt(-get)?\s+(install|remove)\s"
    r"|rm\s+-[a-z]*rf?\s+[~/])"
)

#: Commands that cannot run without the internet. Each downloads a boundary
#: dataset or reads a remote object; the largest is a 724 MB GAUL fetch, so an
#: unmarked one does not fail fast — it sits in the default lane until the
#: block timeout fires, and reads as a flaky doc error rather than as "this
#: needs the network lane" (#894).
#:
#: Matching is per line of a bash fence, against the same source the harness
#: would execute.
_NEEDS_NETWORK = {
    # Downloads GAUL/Overture administrative boundaries to tag each row.
    "gpio add admin-divisions": re.compile(r"^\s*gpio\s+add\s+admin-divisions\b"),
    # Same download, then splits the file by the boundaries it fetched.
    "gpio partition admin": re.compile(r"^\s*gpio\s+partition\s+admin\b"),
    # Aggregates into Overture administrative regions; fetches them first.
    "gpio process aggregate admin": re.compile(r"^\s*gpio\s+process\s+aggregate\s+admin\b"),
    # Resolves ISO country codes against the remote boundary dataset.
    "--country-codes": re.compile(r"--country-codes\b"),
    # Names the remote boundary dataset for any of the commands above.
    "--dataset gaul/overture": re.compile(r"--dataset[= ]\s*(gaul|overture)\b"),
    # Reads a hosted GeoParquet over https/S3 (Source Cooperative).
    "source.coop": re.compile(r"\bdata\.source\.coop\b"),
    # The upstream Overture CLI, which streams from their S3 bucket.
    "overturemaps": re.compile(r"\boverturemaps\b"),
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

    This is the totality guard the language check cannot give. A single stray
    marker does not look like an error — the page still renders — but it shifts
    the pairing of every fence after it, so a real ```bash block downstream gets
    swallowed into the body of a phantom one and is never collected. That is a
    silent hole in the coverage, which is exactly what this harness exists to
    prevent. (One such stray was live in benchmarks.md and hid a real block.)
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
    """A command fenced as prose escapes the harness. Say so with a directive.

    Some genuinely belong in an inert fence — the PowerShell variant of a bash
    example, say — but that has to be a stated decision, not an accident.
    """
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
    """A fence the harness will execute must stay inside its seeded directory.

    Showing an install command in the docs is fine; running one is not. Any
    fence that installs, uninstalls, or escalates must carry a ``skip``
    directive so the harness never executes it.
    """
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


@pytest.mark.parametrize("page", GUIDE_PAGES, ids=lambda p: p.name)
def test_network_fences_carry_the_network_directive(page: Path):
    """A fence that downloads boundaries must be deselected by ``-m "not network"``.

    Without the directive the block runs in the default lane, where it has 120
    seconds to fetch hundreds of megabytes. It cannot, so it fails — and the
    number of such failures drifts run to run with the state of the boundary
    cache, which makes the whole docs lane read as flaky (#894). ``skip`` also
    satisfies this: a block that never runs cannot download anything.
    """
    offenders = [
        f"{block.path.name}:{block.line}: matched {name!r} in {line.strip()!r}"
        for block in iter_fences(page, DOCS_ROOT)
        if block.lang == "bash" and not (block.directives.network or block.directives.skip)
        for line in block.source.split("\n")
        for name, pattern in _NEEDS_NETWORK.items()
        if pattern.search(line)
    ]
    assert not offenders, (
        "Fence(s) needing the network but not marked for the network lane:\n  "
        + "\n  ".join(offenders)
        + "\nPut <!-- doctest: network --> on the line above the fence so it runs"
        ' only in the network CI lane, or <!-- doctest: skip="why" --> if it'
        " cannot run at all."
    )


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
