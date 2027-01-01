# Development

Use this guide to set up geoparquet-io, run the tests and checks, and cut a release. To propose a change, read the [contributing guide](contributing.md) first.

**Start from a reproducible example.** A failing test that demonstrates a
bug is a better bug report than any amount of prose. If you hit a bug, try
to capture it as a small test case first. From there, an AI
coding assistant can often help you reach a working PR. You must read, understand,
and be able to explain everything you submit: see the [AI policy](https://github.com/geoparquet/geoparquet-io/blob/main/AI_POLICY.md)
and the [contributing guide](contributing.md).

**The CI is strict on purpose.** Every gate described below exists so that
maintainers don't have to manually re-verify each change. AI-assisted PRs are
held to the same bar as any other PR.

## What a finished PR looks like

Before you ask for a merge, check that your PR clears this bar:

- [ ] **Tests run against real data.** This project reads and writes real
      GeoParquet files, so tests should too. Use actual (small) files
      rather than mocks or toy fixtures wherever that's feasible.
- [ ] **Integration tests for anything that crosses a boundary.** If your
      change spans modules, file formats, or an external service, add a
      test that exercises the whole path — unit tests alone aren't enough.
- [ ] **At least one adversarial review.** Someone (or something) whose job
      is to *break* the change: feed it wrong data, hit the edge cases,
      probe the failure modes. An AI review counts, but it has to be
      adversarial in intent, not a rubber stamp.
- [ ] **All CI checks green.** The required checks are the contract. A red
      check blocks the merge, by design — fix it rather than working around
      it.
- [ ] **CodeRabbit comments addressed.** Every automated review comment is
      either fixed or answered with a reason. Silence isn't an answer.
- [ ] **Docs updated** if you changed user-facing behavior (guides, CLI
      reference, Python API docs).

## Prerequisites

- Python 3.11+
- [uv](https://docs.astral.sh/uv/)

## Setup

```bash
git clone https://github.com/geoparquet/geoparquet-io.git
cd geoparquet-io
uv sync --all-extras
uv run pre-commit install
```

## Tests

The collected-count ratchet in `tests/test_suite_budget.py` limits the fast suite using
`tests/suite_budget.toml`; its numbers only go down, and raising one needs a reason in the PR.
The per-test time cap is `timeout = 60` in `pyproject.toml`, with explicit timeout marks
ratcheted by `max_timeout_marks` in `tests/suite_budget.toml`.
The duplicate-body gate in `tests/test_duplicate_tests.py` checks test bodies and their
execution context to prevent identical tests from growing back.

```bash
uv run pytest                                              # Full suite
uv run pytest tests/test_yourfile.py -v                   # Single file
uv run pytest -m "not slow and not network and not meta"  # Fast tests only
uv run pytest -m meta                                     # Repo tooling checks
uv run pytest --cov=geoparquet_io --cov-report=term-missing --cov-fail-under=0  # With coverage
```

Local runs are **not** instrumented for coverage — pass `--cov` yourself when you
want a report. Instrumenting every run slowed single-file runs by 39-49%, and a
partial run can never clear a whole-suite floor, so the default invocation used to
exit 1 on a gate that measured nothing. Both gates below still run in CI.

Add `--cov-fail-under=0` when you opt in on a subset: `[tool.coverage.report]`
sets `fail_under = 92`, so coverage re-arms the floor on any `--cov` run even
though `addopts` no longer requests one.

Branch coverage is on (`[tool.coverage.run] branch = true`), so that floor is
measured against the combined line+branch figure, not the line figure.

CI runs five test tiers:

- **Fast tests** (`not slow and not network and not meta`) — **block
  merging**. A PR runs three cells: Ubuntu on Python 3.11 (with coverage),
  Ubuntu on 3.13, and Windows on 3.13. After merge and nightly, macOS on 3.13
  joins them. `test-duckdb-2` runs the fast tests on 3.12 for every PR.
- **Docs examples** (`docs_example and not network`) — the guide's fenced
  examples, run on every PR on one ubuntu runner with GDAL and tippecanoe
  installed so the `needs-ogr`/`needs-tippecanoe` fences execute instead of
  skipping. It blocks merging, through `all-checks`. Network-marked fences
  stay in the network tier below.
- **Slow tests** (`(slow or meta) and not network`) — run on Ubuntu and
  Windows after merge to main, and on macOS too nightly; opt in on a PR by
  adding the `run-slow-tests` label.
- **Repo-tooling tests** (`meta`) — **block merging**. The `lint` job runs them
  on every PR, and the slow tier runs them on every system. They cover
  codespell, commitizen, mypy, validate-claude-md, the release notes and the
  security tools. Most re-check something pre-commit runs, except commitizen (a
  `commit-msg`-stage hook, which `pre-commit run --all-files` never runs),
  where `uv run pytest -m meta` is the only local check.
- **Network tests** (`network`) — hit live third-party services (ArcGIS, WFS,
  Carto, ...). They are **non-blocking**: failures open/update a tracking issue
  instead of failing CI, because a remote server's behavior is not something a
  PR author can fix. They run on two xdist workers with per-test timeouts and
  retries; a test that hangs or crashes costs that worker, not the run.

Coverage gates (both enforced in CI):

- Global floor: `[tool.coverage.report] fail_under` in `pyproject.toml` (92 at the time of writing), measured as combined line+branch coverage.
  It trails the measured figure by two points, rounded down, and is never lowered to admit a
  regression. `uv run python scripts/coverage_floor.py --apply` raises it.
- **Changed lines: 90%** — `diff-cover` checks that the lines your PR touches
  are covered *by fast tests*. New code ships with tests that run on every PR,
  not only in the post-merge slow suite.

### Test Markers

`uv run pytest --markers` lists them. They are defined in `pyproject.toml`.

### Documentation examples are tests

Every fenced `bash` and `python` block in `docs/guide/*.md` is collected as a
test and executed against a seeded scratch directory, so an example you add to
a guide runs in CI. If a block cannot run, mark it in the doc with an HTML
comment on the line above the fence — `<!-- doctest: skip="why" -->`,
`network`, `setup="…"`, `needs-tippecanoe`, and friends. The reason is
mandatory and has to be true of the whole fence.

**[`tests/docs_examples/README.md`](https://github.com/geoparquet/geoparquet-io/blob/main/tests/docs_examples/README.md)
is the reference**: the full directive vocabulary, how the seeding works, what
the meta-test rejects, and how to write a reason that will still mean something
to the next person.

```bash
uv run pytest docs/guide -n 4 -m "not network"   # run the guides' examples
```

Keep the `-m "not network"`. Without it the run also picks up the blocks
marked `network`, each of which downloads hundreds of megabytes of
administrative boundaries from a live service; they belong to the network CI
lane, and locally they mostly just time out.

### Proving a refactor is byte-identical

A change that moves write-path code without meaning to change output proves it
with `scripts/byte_identity.py`. It runs one command matrix (every `convert`,
`sort`, `extract`, `add`, `check bbox --fix`, `process` and `partition` write
path, plus `Table.write` with each strategy, over the fixtures in `tests/data/`)
in two checkouts, each through its own `.venv`, and compares the outputs byte
for byte. Check out the base in a second worktree with its own environment, then:

```bash
uv run python scripts/byte_identity.py --base ../base --branch . --out report.md
uv run python scripts/byte_identity.py --base ../base --branch . --out report.md --only sort_hilbert,extract_where
uv run python scripts/byte_identity.py --list   # the case names
```

The report has a summary table (identical, differs, same-error or skipped per
case) and, for every Parquet output that differs, a footer-level diff: codec and
compressed size per column, row groups, the KV key set, the `geo` block as a
JSON diff, the schema, and whether the data tables are equal. An intended
change should be the only line in that diff. The script exits 1 when any case
differs. Run a checkout against itself (`--base . --branch .`) to confirm a
clean run is all-identical on your machine before reading a difference as real.

## Code Quality

`.pre-commit-config.yaml` is the **single source of truth** for every quality
rule. CI runs the exact same hooks (`pre-commit run --all-files`, plus the
pre-push stage), so a check can never pass locally and fail in CI for a
different rule set — and skipping local hook install just moves the same
failure to CI.

```bash
uv run pre-commit run --all-files                        # commit-stage hooks
uv run pre-commit run --all-files --hook-stage pre-push  # deptry, vulture,
                                                         # xenon, mypy,
                                                         # import-linter
```

### Docstrings and comments

A docstring has at most two non-blank lines, and so does a run of comment-only lines.
Neither holds history: no issue numbers, dates, "used to", "no longer", "previously", or
"formerly". Rationale and history go in the commit message and the pull request body.

`scripts/check_comments.py` enforces this on Python files, TOML files,
`.pre-commit-config.yaml`, and the workflows. Five exceptions apply:

- A line with a URL can name an issue. Record an upstream bug as one line with its URL.
- Click command and group docstrings are the `--help` text and have no limits.
- Public names in `geoparquet_io/api/` can add `Args:`, `Returns:`, `Raises:`, `Yields:`, or
  `Attributes:` sections with one line per entry.
- Test data in `tests/data/` and `tests/fixtures/` is not checked.
- The dated coverage figure in `pyproject.toml` stays, because `scripts/coverage_floor.py`
  rewrites it.

### CVE ignores

One ignore file gates quality over time:

- `.pip-audit-ignores` — self-expiring CVE ignore list shared by the CI
  security job and the daily security audit. Each entry needs an expiry date
  and a reason; expired entries automatically re-fail CI.

## How the CI is set up (and why)

Merging to `main` requires two status checks to pass:

- `all-checks` — the last job in `.github/workflows/tests.yml`. It waits for
  every other job in that workflow (`lint`, `security`, `embeddable-import`,
  the `test` matrix, `test-duckdb-2`, `notebooks`, `docs-examples`,
  `slow-tests`, `network-tests`) and fails if any of them failed, was
  cancelled, or was skipped. Only `slow-tests` and `network-tests` may be
  skipped, because they do not run on every pull request. A job added to
  `tests.yml` must be added to its `needs:` list, and
  `tests/test_ci_wiring.py` fails until it is.
- `pr-title` — `.github/workflows/pr-title.yml` checks that the pull-request
  title follows the commit convention. It is its own workflow so that editing
  the title reruns it without rerunning the suite.

That list lives in code — `scripts/apply_branch_protection.sh` declares the
required checks and review rules as GitHub rulesets, and an admin re-runs it
whenever the list changes. If your PR is blocked on a check, that's the system
working as intended: fix the check.

One check runs only on demand and is not required: the **Benchmark** workflow, started
with the `benchmark` label, compares wall time with the base branch. On every pull request
the fast tests already count connections, statements and footer reads per command
([counter gates](guide/benchmarks.md#counter-gates)).

The repository also maintains itself where it can:

- The **daily security audit** opens an automated fix PR when a dependency
  vulnerability has a clean upgrade path.
- **Renovate** opens dependency updates every Monday. Minor and patch updates
  auto-merge once all required checks pass, and major updates wait for a review.
  The policy is in `.github/renovate.json5`.

Bot-opened PRs go through the exact same required checks as human ones.
That's the deal across the board: nothing merges without the checks, and
because of that, a lot can merge without a human bottleneck.

## Documentation

```bash
uv run zensical serve
```

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org/): `type(scope): message`

Types: `feat`, `fix`, `docs`, `refactor`, `test`, `chore`

## Architecture

New CLI commands need corresponding Python API:

1. Core logic in `geoparquet_io/core/<feature>.py`
2. CLI wrapper in `geoparquet_io/cli/commands/<group>.py`, registered in
   `geoparquet_io/cli/main.py` with `cli.add_command()`. Where a helper goes: shared by
   many groups → `cli/_shared.py`; a reusable option or `cls=` command class →
   `cli/decorators.py`; used by one group only → it travels with that group's module.
3. Python API in `geoparquet_io/api/table.py` and `api/ops.py`

See `CLAUDE.md` for full architecture details.

### Owner guards

Each concept (writing a file, the memory ceiling, the `geo` block, CRS checks, HTTP
retries, ...) has one owner module, and these checks fail a new copy of it:

- **G1, banned calls** — ruff `TID251` bans `pyarrow.parquet.write_table`/`ParquetWriter`,
  `psutil`, `os.sysconf`, `requests`, `httpx` and `urllib.request` outside their owners
  (the message names the owner); `tests/test_owner_guards.py` walks the AST, through
  import aliases and simple constants, for a `json.loads` of the `geo` key (also when the
  key was fetched an assignment or two earlier), `SET`/`PRAGMA memory_limit` or a
  `memory_limit` connection config, hand-rolled SQL escapes, `/sys/fs/cgroup`, reading
  DuckDB's version, private HTTP retry policy (a request plus a wait in a loop, also via a
  helper the loop calls, or in a recursive call; retry, tries, backoff and attempt
  constants at any level, or a `*_TIMEOUT` restating the owner's default; retry-named
  parameter defaults that are not `None` or an owner constant; retryable statuses as
  literals, names, `HTTPStatus` members, `range()` or comparisons; `Retry-After` reads;
  short wrappers, lambdas, `functools.partial` or policy literals around an owner
  function) and `json.dumps`/`json.dump` in `cli/` and `core/` (modules that only
  serialize metadata are allowed per file).
- **G2, owner-only definitions** — `scripts/check_owner_defs.py` (the
  `owner-only-defs` hook): a `def` named like `is_geographic*`, `resolve_*version*`,
  `parse_size*`, `atomic_write`, ... (a leading underscore does not matter, and
  `[G2.known_copies]` names renamed copies) lives only in its owner, per the
  `[G2.owners]` table.
- **G3, near-duplicate functions** — `scripts/check_duplicates.py` (the `check-duplicates`
  hook) renames identifiers by first occurrence in the body (the signature does not
  count) and fails a new pair of functions with 8 or
  more statements at 0.90 similarity or above; the pairs that exist are in
  `scripts/duplicate_pairs_baseline.txt`, which only falls (`--update` drops a gone pair).
  pylint `R0801` (8 similar lines) runs at both hook stages through
  `scripts/check_pylint_duplicates.py`, held to the blocks pinned under `[G3.pylint]` (the
  module and function on each side, so swapping one copy for another still fails).
- **G6, public-API snapshot** — `tests/data/snapshots/public_api.json` pins the public names
  of `api`, `api.ops`, `api.table` and every owner module. A rename, move or deletion is a
  diff to it: re-record with `GPIO_UPDATE_SNAPSHOT=1 uv run pytest tests/test_api.py -k
  public_api_matches` and review the diff.
- **G13, shared options** — `tests/test_cli_shared_options.py` walks the Click tree: an
  option name on several commands has one type, default, callback and `multiple`/`is_flag`.
  Declare a shared option once in `cli/decorators.py`; the differences that exist are
  pinned under `[G13]`. It also fails a `cli/` function that parses a bbox itself
  (`float()` over `.split(",")`) instead of calling `parse_bbox`.
- **G4, dead code** — vulture at `min_confidence = 60`, the package on its own (a test
  calling a name is not a use; baseline `scripts/vulture_whitelist.py`) and the tests on
  their own (the `vulture-tests` hook; `scripts/vulture_whitelist_tests.py`). Each
  whitelist line is tagged `dynamic: <how>`; no dead-code allowances remain.
- **G5, `core/common.py`** — `tests/test_common_split_guards.py` pins its public and
  private names and its size, both ways: shrinking it fails until the pin is lowered.

Every exemption lives in `scripts/owner_exemptions.toml` with a reason, and
`tests/test_owner_guards.py` pins how many each check has and fails on an entry whose
`count` no longer matches the tree. A failure means: call the owner. When you delete a
copy, delete its entry and lower the count in the same commit. Never add an entry to make
new code pass.

A G1 failure prints `path:line`, the enclosing function, the offending expression
and the arm (for example `geo_parse` or `staging`). Read that arm's docstring in
`tests/test_owner_guards.py` to find the owner and the forbidden shape, then route
the caller to the owner. A `TID251` import diagnostic names the owner directly.
A stale-exemption failure means the recorded copy disappeared: remove the entry
and lower `EXPECTED_COUNTS` in the same change.

All guards block: G1/G2/G4/G5/G12 run in the fast suite; `owner-only-defs`,
`check-duplicates`, `pylint-duplicates`, `vulture` and `vulture-tests` return failure
at both hook stages. G6–G10 and G13 assert their contracts in pytest/CI. The AST
duplicate baseline is empty. A disappeared historical duplicate may be removed
with `--update`; this never admits a new pair.

An exemption is justified only for a reviewed semantic false positive, such as a
benchmark measuring pyarrow itself, a scratch spool rather than a final write,
or dynamic Click dispatch. Record the exact site, count and enduring reason in
`scripts/owner_exemptions.toml`; dynamic vulture entries explain their dispatch
beside the whitelist name. Review the source before keeping an allowance. An issue
name or a promise to fix a copy later is not a permanent justification. Counts
only go down; never raise a baseline or add an exemption to make a new copy pass.

### External extractors

Extractors that page through a remote service (`wfs`, `arcgis`, `carto`, `bigquery`) keep
re-discovering the same edge cases. Reuse the shared schema helpers in `core/arrow_types.py`
(`_compute_unified_schema`, `_cast_table_to_schema`, `_promote_numeric_type`) rather than
hand-rolling schema reconciliation — the `owner-only-defs` pre-commit hook
enforces this. Known edge cases to handle:

- **Pagination**: detect server `startIndex`/page-size limits; supply a stable sort
  (`sortBy`/`orderByFields`) for layers without a primary key.
- **Schema across pages**: never trust the first page's inferred schema. Where a source has an
  authoritative schema (ArcGIS layer metadata), cast each page to it via `_cast_table_to_schema`.
  Where it does not (WFS), unify with `_compute_unified_schema` (handles int/float/decimal mixes,
  uint64 overflow).
- **Empty/null responses**: handle empty result sets and null properties without crashing.
- **CRS/SR**: normalize WKID/SR; resolve native WKT → EPSG; unset CRS for unresolvable codes; honor
  `--output-crs` by reprojecting when the server returns a different CRS.
- **Network**: retry transient errors; surface upstream stderr.

**Testing an extractor.** Drive it through `tests/http_transport.py` rather than a
`mock.patch` on the request function. `FakeTransport.install(monkeypatch)` swaps the
shared `httpx` client for one built on `httpx.MockTransport`, records every request
(merged query string, form body, per-request timeout) and captures `time.sleep`, so a
test asserts what was *sent* and how long the retry would have waited — not that a
mock was called. Unrouted requests fail loudly, so an offline test cannot reach the
internet by accident. `tests/test_arcgis_transport.py` and `tests/test_wfs_transport.py`
are the pattern; tests that need a live service carry `@pytest.mark.network` and run in
the network lane only.

## Design notes

These notes explain designs that are too long for a code comment. Update them when you change the code they describe.

### Composing the geo block

`compose_geo_block` in `core/geo_metadata.py` builds every `geo` block that gpio writes. It never changes its source. The steps run in this order:

1. Sanitize and copy the block the input carries.
2. Set `version` and `primary_column`, and add entries for the primary and secondary geometry columns.
3. Set the primary's `encoding`. The writer's own answer comes first.
4. Set `edges`. A request for spherical edges also sets `orientation`. A request that contradicts the data's edges raises `ValueError`.
5. Set `crs`. A written block omits the default CRS.
6. Apply `custom_metadata`. A `covering` merges into the primary's entry by entry, and other keys go to the top level.
7. Fill in other declared keys, such as `epoch`, where the entry has none.
8. Apply `bbox` and `geometry_types`: declared values first, then measured ones. A GeoArrow column with no measured types gets its type from the encoding.
9. Add the bbox covering that the caller asked for or that the schema shows.
10. Drop coverings if the version is older than 1.1.
11. Drop covering entries that refer to a column the output lacks.
12. Drop bbox coverings whose column has a structure the spec forbids.
13. Drop any covering that has no `bbox` member.

Steps 10 to 13 are gates. They always run, and they run last because carried metadata and earlier steps can add a covering. With `describe=True`, or with no version, the block describes a table: it keeps the carried version and records the CRS and edges as declared.

### The bbox parameter in WFS requests

Users always give a bbox in x,y order. `_build_bbox_param` in `core/wfs.py` decides the order and the CRS label to send. Servers disagree on the axis order of a short `EPSG:<code>` label when the CRS lists north first, so those CRSs get a URN label by default.

- WFS 1.0.0: send x,y with no label. `--axis-order` has no effect.
- WFS 1.1.0 and 2.0.0 with `auto`:
  - WGS84 longitude/latitude: send x,y with the `CRS84` URN.
  - Any other north-first EPSG CRS: send north first with the `urn:ogc:def:crs:EPSG::<code>` label.
  - Any other CRS, including one that pyproj cannot read: send x,y with its own label.
- `latlon`: send every north-first EPSG CRS, EPSG:4326 included, north first with the URN. ArcGIS needs this because it reads every EPSG:4326 bbox as latitude, longitude whatever the label.
- `xy`: always send x,y. Use it for a server that mishandles the URN.

The name of the first axis decides whether a CRS is north-first. Direction alone fails for polar stereographic CRSs, where both axes point north or south.

### The 2.0 fast path

For GeoParquet 2.0, DuckDB can write the file and its `geo` block in one `COPY`. Its own block has no `covering`, `epoch`, or `orientation`, and it omits an unknown CRS. `_fast_path_geo_decision` in `core/write_funnels.py` picks one of three outcomes:

- **Keep DuckDB's block.** This applies to other versions, to output with no geometry column, and when the carried block says nothing that DuckDB would leave out.
- **Write the carried block verbatim.** This applies when the carried block says more and still has `encoding`, `bbox`, and `geometry_types`.
- **Take the slower metadata rewrite.** This applies when the carried block says more but its statistics were invalidated. It also applies when there is no usable block and the output has a bbox column or an unknown CRS.

An input of several files counts as having no usable block. Its metadata comes from the first file, so carried statistics would cover too little and make readers skip rows.

The carried block is composed before it is judged. Composing removes a default CRS and declares a bbox column, and both change the answer.

### The geoarrow patches

Some `geoarrow-types` releases misread a Parquet CRS of the form `srid:<n>`, and `pq.read_table` then crashes the process. `install` in `core/geoarrow_compat.py` runs when `geoparquet_io.core` is imported and patches three places:

- `TypeSpec.from_extension_metadata` reads `crs_type: "srid"` as the text `srid:<n>`.
- `StringCrs.__geoarrow_crs_json_values__` keeps a bare number as text.
- `crs.create` accepts a number.

A probe runs first, and a patch applies only if the probe finds the bug. The last two share one probe.

`install` also registers `wait_for_arrow_threads`, which is not about `srid:<n>` and must stay when the patches go. A read returns before pyarrow's worker thread has freed the GeoArrow type in the file's schema. If the interpreter finalizes first, the finished process aborts or hangs, so the exit waits for both pyarrow thread pools, for at most five seconds (without a limit on Python 3.12.0 to 3.12.2, which start no thread at exit).

### The CRS of a GeoArrow type

pyarrow before 27 writes a GeoArrow type that names no CRS to Parquet as OGC:CRS84. pyarrow 27 writes it as `srid:0` (unknown), and also reads `srid:0` back as a type that names no CRS. gpio works the same on both because it never depends on that mapping:

- A type gpio builds states its CRS. Use `native_wkb_type` or `with_stated_crs` in `core/geoarrow_encoding.py`. Before a raw `pq.write_table` of a table gpio did not build, use `with_stated_type_crs` in `core/arrow_geo_metadata.py`.
- After pyarrow reads a Parquet file, `with_parquet_crs` puts `srid:0` back from the Parquet type.
- A type in memory that names no CRS means OGC:CRS84.

DuckDB also drops `srid:0` from its Arrow output. `RegisteredArrow.restore_types` gives a passed-through column its type back.

### Chunked PMTiles

The scratch space that tippecanoe needs grows with the number of features. `core/pmtiles_chunks.py` splits the input into a grid, tiles each cell, and joins the archives with `tile-join`.

- One partitioned `COPY` splits the input. Do not filter the input once per cell instead: that scans it once per cell, and `gpio extract` holds its selection in memory.
- A feature belongs to the cell that holds its centroid. Assigning by intersection would duplicate features in the join.
- `--max-zoom` is required, because tippecanoe would otherwise guess a different zoom for each cell.

Parts live in `<output>.parts`, which is also the resume state. An archive gets its final name only when it is complete, so a new run reuses every archive it finds. `manifest.json` records the input, grid, filters, and tiling options, and whether the split finished. An unfinished split starts again. A run whose options differ from the manifest is refused, because joining parts from two grids duplicates features. The directory is removed after a successful join.

### Iceberg output

`write_iceberg_table` in `core/iceberg.py` checks everything it can before it touches an existing table. It refuses:

- a remote output directory, standard input, a directory as input, or an input inside the output directory
- an invalid codec or size, a relative `--location`, or a `--location` without `fastavro`
- an existing output without `--overwrite`, or a non-empty directory that is not an Iceberg table
- DuckDB older than 2.0, which writes an invalid table without an error, or a DuckDB that cannot load the `iceberg` extension
- an input with no geometry column or with non-planar edges

The `COPY` then runs while the old table is set aside. If the `COPY` fails, the old table comes back. The same happens if DuckDB declares OGC:CRS84 for data in another CRS, which gpio can check only after the write.

With `--location`, a second phase rewrites the absolute paths in the metadata. It rewrites manifests first, then manifest lists, which record the new manifest sizes, and `metadata.json` last. The root in `metadata.json` marks the rewrite as done, so a run that stops early can be repeated. A new root inside the old one is refused, because a repeat would add the prefix twice.

## Releasing

(Maintainers only)

Uses commitizen + automated CI workflow:

```bash
# 1. Create bump PR (updates versions only, the changelog section is reviewed first)
uv run cz bump --yes
git push origin HEAD

# 2. Open PR, merge to main
# 3. CI automatically: creates tag, publishes to PyPI, creates GitHub Release
```

**Recovery** (if release fails after merge). Do not delete the tag. The upload is the last step, so nothing is half-published. Fix the cause on `main`, then re-run:
```bash
gh workflow run publish.yml --ref main
```
