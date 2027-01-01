# Claude Code Instructions for geoparquet-io

## Project Overview

geoparquet-io (`gpio`) is a Python CLI for GeoParquet I/O. Entry point: `geoparquet_io/cli/main.py`
(root group, global options, group registration). The commands themselves live in
`geoparquet_io/cli/commands/`, one module per group.

---

## Package Management

**uv only.** See `pyproject.toml` for dependencies.
```bash
uv sync --all-extras        # Install
uv run pytest               # Run commands
uv tool install geoparquet-io  # Global install
```

---

## Before Writing Code

1. Search for existing patterns (`grep -r "pattern"`)
2. Check the owner module for the question you are answering (table below) and
   `cli/decorators.py` first. `core/common.py` is the stage-C residue of a split
   (#1083), not a place to look for or put shared helpers
3. Review tests for the area you're modifying

---

## Test-Driven Development (MANDATORY)

**WRITE TESTS FIRST.** Unless user says "skip tests":
1. Write failing test → 2. Implement → 3. Verify pass → 4. Add edge cases

---

## Architecture

```
geoparquet_io/
├── cli/main.py        # Root group, global options, group registration
├── cli/commands/      # One module per command group (thin wrappers)
├── cli/_shared.py     # Group-neutral plumbing (S3 activation, default-group factory)
├── cli/decorators.py  # Reusable Click options and cls= command classes
├── core/              # Business logic
│   ├── duckdb_utils.py   # connections, quote_identifier, sql_path - CHECK FIRST
│   ├── geo_metadata.py   # the geo block: parse, sanitize, versions, type codes
│   ├── write_funnels.py  # write_parquet_with_metadata / write_geoparquet_table
│   ├── parquet_writer.py # the write facade (row groups, output version, geo key)
│   └── common.py         # stage-C residue only (#1083); nothing new goes here
└── api/               # Python API (table.py, ops.py)
```

**Enforced rules** (see `.pre-commit-config.yaml`):
- `no-click-echo`: Use logger in `core/`, not `click.echo()`
- `duckdb-antipatterns`: Blocks `.fetch_arrow_table()`, `.to_arrow_table()`, `TRY_CAST.*GEOMETRY`
- `import-linter`: Core cannot import Click; API cannot import CLI; `cli/commands/`
  cannot import `cli.main` and its group modules cannot import each other
- `check-api-for-cli`: Reminds to add Python API for new CLI commands

### Commands and modules

```bash
uv run gpio --help                         # command groups
uv run gpio <group> --help                 # subcommands
grep -m1 '"""' geoparquet_io/core/*.py     # what each core module does
```

### Key Patterns

1. **CLI/Core Separation**: CLI commands are thin wrappers; business logic in `core/`
2. **Shared helpers live with their question**, not in `core/common.py`. The
   split (#1010, #1066, #1083) put them here: connections and SQL escaping in
   `duckdb_utils`; the `geo` block (parse, sanitize, versions, WKB type codes)
   in `geo_metadata`; the block for an in-memory Arrow table in
   `arrow_geo_metadata`, for a written file in `derive_geo_from_file`; bbox
   column/covering detection in `bbox_structure`; file-type detection in
   `file_type`; Arrow type promotion in `arrow_types`; compression validation
   in `compression`; byte sizes in `sizing`; the two write funnels in
   `write_funnels`. Import from the owner: the `core-common-split-layers`
   import-linter contract and `tests/test_common_split_guards.py` fail the
   build on a new import *through* `common.py`, and on a new public name in it.
3. **Shared Decorators**: Use existing decorators from `cli/decorators.py`
4. **Error Handling**: Use `ClickException` for user-facing errors
5. **The write facade**: `core/parquet_writer.py` owns the three facts every write
   path used to decide for itself — the row-group row count
   (`resolve_row_group_rows`, default `DEFAULT_ROW_GROUP_ROWS` = 49,152), the
   auto-mode output version (`resolve_output_geoparquet_version`), and whether a
   `geo` key is written at all (`apply_output_kv_metadata`). A new write path
   calls those; it must not re-derive a row-group number, re-implement auto
   version detection, or copy a table's schema metadata through verbatim. A
   path that cuts its own row groups also calls
   `write_funnels.ensure_located_row_groups` once the file is written, so no
   group holds only null or empty geometry while the file has located rows
   (#1146) — both funnels and `process simplify`'s streamed pass do.
6. **One memory policy**: `core/memory_limits.py` owns the cgroup-aware memory
   ceiling and the share of it DuckDB gets (`default_memory_limit`, 50%).
   `get_duckdb_connection` applies that default to every connection, so work
   with no statement to wrap is bounded; a statement that is a write wraps
   itself in `scoped_write_memory_limit` (`pinned=` for settings it must force,
   such as duckdb-kv's `threads=1`), and an analysis query that materializes
   client-side opens through `open_bounded_connection` when it needs an independent
   lifetime. Sequential eager reads and statistics use `scoped_bounded_connection`
   to restore shared settings and reuse the spatial load. Precedence: explicit
   `--write-memory` > a stricter limit the caller set on their connection >
   gpio's default > DuckDB's own. Never add a second ceiling detector or
   default (#1156, #1174, #1179).
7. **One spatial-extension load per process. This has regressed repeatedly.**
   A new DuckDB database loads spatial again, verifying its signature by
   hashing about 100 MB with a thread per MiB. On a 4-core CI runner this
   caused the hour-long fast leg (#1402), fixed by one load per process
   (#1425). #1457 reintroduced it with an isolated database per statistics
   scan and per eager read: Ubuntu 3.13 fast-lane time rose from 393 s to
   948 s with no new tests, so the collected-count ratchet did not see it.
   Get connections from `get_duckdb_connection`, which returns cursors on
   the shared database. Bound shared work with `scoped_write_memory_limit`
   or `scoped_bounded_connection`; use `open_bounded_connection` only where
   an independent lifetime is needed. Measure all geometry columns in one
   scan. The guard in `tests/test_duckdb_shared_database.py`,
   `test_factory_and_command_chains_load_spatial_once`, has no allow-list:
   it permits one database and one spatial load across representative local
   writes, eager conversion, read chains and check fixes. Do not create a new
   database with `duckdb.connect()` or `isolated=True` for those operations.
   A PR touching connection creation states spatial loads per command before
   and after, and compares its CI leg minutes with main before merge; a green
   run taking twice as long is a regression.

### Critical Rules

- **Never use `click.echo()` in `core/` modules** - Use logging helpers instead
- **Every CLI command needs a Python API** - Add to `api/table.py` (methods) and `api/ops.py` (functions),
  and register it in `tests/parity_registry.py`; `tests/test_parity_registry.py` enforces it
- **All documentation needs CLI + Python examples** - Use tabbed format

---

## Key Imports

```python
from geoparquet_io.core.duckdb_utils import get_duckdb_connection
from geoparquet_io.core.remote import needs_httpfs
from geoparquet_io.core.logging_config import success, warn, error, info, debug
from pathlib import Path  # Prefer over os.path
```

### DuckDB 1.5 / 2.0 Patterns

**Enforced by `duckdb-antipatterns` pre-commit hook** and, for the result-API
and lambda rows, by `tests/test_duckdb2_result_api_guard.py` (an AST walk of
`geoparquet_io/` and `tests/`). Violations fail the build. Code must run on
both DuckDB 1.5.x and 2.0.

| Old (crashes) | Correct |
|---------------|---------|
| `duckdb.__version__` | `duckdb_capabilities()` |
| `.fetch_arrow_table()` | `con.sql(q).arrow().read_all()` |
| `.to_arrow_table()` | `con.sql(q).arrow().read_all()` |
| `con.execute(q).arrow()` (gone in 2.0) | `con.sql(q).arrow().read_all()` (`params=` for parameters) |
| `con.execute(q).fetch_record_batch(n)` (gone in 2.0) | `con.sql(q).to_arrow_reader(batch_size=n)` |
| `con.execute(q).fetchone()` / `.fetchmany(n)` (2.0 leaves the result open) | `fetch_one(con.execute(q))`; drain a multi-row read |
| `con.sql(q).fetchone()` / `.fetchmany()` (gone in 2.0) | `fetch_one(con.execute(q))` / `.fetchall()` |
| `list_transform(l, x -> x + 1)` (2.0 rejects `->`) | `list_transform(l, lambda x: x + 1)` |
| `TRY_CAST(x AS GEOMETRY)` | `TRY(ST_GeomFromText(x))` |
| `f'"{col}"'` / `col.replace('"', '""')` | `quote_identifier(col)` |
| `WHERE path = '{value}'` | `sql_literal(value)` |
| `FROM '{path}'` | `FROM {sql_path(path)}` |

Never hand-roll SQL escaping. `quote_identifier()` is for **identifiers**
(column/table names — doubles embedded `"`); `sql_literal()` is for SQL
**string literals** (doubles embedded `'`); `sql_path()` is for a **file path**
and returns the quotes too, so a call site cannot forget the escape. All three
live in `core/duckdb_utils.py` and take a RAW value — escaping is not
idempotent, so escape exactly once. Column names arrive from a file's own
`geo.primary_column` and from `--column`/`--bbox-name`, so this is an injection
surface, not a style nit.

Escape a raw path exactly once with `sql_path()`. Handing an already-escaped path to a helper that escapes its own
argument, or to a filesystem API, turns `o'brien` into `o''brien` and the file
"disappears" (#718). A function takes a RAW path or a SQL-ready literal, never
ambiguously both. `scripts/check_sql_path_literals.py` ratchets new
`FROM '{path}'` sites out of the tree (`--update` regenerates its baseline).

**DuckDB 2.0 result rules.** An `execute()` result stays open until a fetch
returns no rows, and while it is open `con.sql()`, `con.register()`,
`create_function()` and every relation read on that connection raise
`ResourceInUseException`; `fetch_one` (in `core/duckdb_utils.py`) calls
`complete()` after the row. A streaming reader blocks its connection the same
way until drained, and a connection used from several threads needs a
`con.cursor()` per thread. `to_arrow_reader(batch_size=n)` caps batches at `n`
but does not merge smaller ones, so a writer that turns batches into row groups
re-chunks them first (`regroup` in `core/parquet_writer.py`).

Additional patterns (not yet enforced):
- `ST_Transform(..., always_xy := true)` → `SET geometry_always_xy = true` at session level
  (2.0 refuses `ST_Transform` and a GDAL `SRS` until it is set; `get_duckdb_connection` sets it)
- `apply_crs_to_parquet()` removed → use `_wrap_query_with_crs()`

---

## Testing

The collected-count ratchet in `tests/test_suite_budget.py` limits the fast suite using
`tests/suite_budget.toml`; its numbers only go down, and raising one needs a reason in the PR.
The per-test time cap is `timeout = 60` in `pyproject.toml` (the fast lane's); the slow and
docs-examples jobs pass `--timeout=600`, and explicit timeout marks are ratcheted by
`max_timeout_marks` in `tests/suite_budget.toml`.
`tests/test_counter_gates.py` limits connections, spatial loads, statements and footer reads per
command through `tests/counter_budget.toml`; raising a number needs a reason in the PR.
The duplicate-body gate in `tests/test_duplicate_tests.py` checks test bodies and their
execution context to prevent identical tests from growing back.

Config in `pyproject.toml [tool.pytest.ini_options]`.

The fast lane runs `uv run pytest -n auto -m "not slow and not network and not meta"`;
`integration` tests belong there unless also marked `slow` or `network`.
Whole-pipeline journeys, subprocess pipelines, corpus checks, and all docs
examples are slow by policy (#1402), keeping each fast CI leg under 20 minutes.
Run the slow lane with `uv run pytest -n 4 -m "(slow or meta) and not network"`;
CI runs it on three OS legs: Ubuntu, macOS, and Windows. Run docs locally with
`uv run pytest docs/guide -m "not network"`, and network tests separately with
`uv run pytest -m network`.
The nightly Ubuntu 3.11 fast leg runs in random order and prints its seed, which repeats the order
(`GPIO_TEST_SHUFFLE_SEED=<seed>`) but not which worker gets which test. To repeat a failure, run
the tests the log shows for that `[gwN]` up to the failing one, in that order, with no seed or `-n`.

```bash
uv run pytest -n auto -m "not slow and not network and not meta"  # Fast tests (no coverage)
uv run pytest -m meta                                             # Repo tooling checks
uv run pytest --cov=geoparquet_io --cov-report=term-missing --cov-fail-under=0  # opt into coverage
```

`--cov-fail-under=0` is needed on partial runs: `[tool.coverage.report].fail_under`
re-arms the floor whenever you opt into `--cov`, and a subset never clears it.

Local runs are uninstrumented: `addopts` carries no `--cov`, so a single-file run
is fast and a partial run can't fail a whole-suite gate. The coverage floor (a
trailing ratchet: measured full-fast-suite coverage minus two points, rounded
down) and the 90% diff-cover gate on changed lines are enforced in CI (the
ubuntu/3.11 job in `.github/workflows/tests.yml`). The floor's number lives in
**one** place, `[tool.coverage.report] fail_under` in `pyproject.toml`, which
pytest-cov reads on that leg; `tests/test_coverage_job.py` asserts nothing
overrides it.

`[tool.coverage.run] branch = true`, so the floor measures the **combined**
line+branch figure, several points under the line-only figure (the dated
measurement is in the `fail_under` comment). When you raise the floor,
re-measure the combined number; don't convert from a line percentage.
`uv run python scripts/coverage_floor.py` runs that measurement and proposes
the floor; `--apply` moves `fail_under`, its dated comment and the prose
echoes together (the floor trails the measured figure by two points and is never lowered). The diff-cover gate is passed
`--branch-coverage`, so a partial branch on a changed line counts as
uncovered there too.

The `meta` lane (codespell, commitizen, mypy, validate-claude-md,
security tool checks) is excluded from the fast suite. The required `lint` job
runs it on every PR, and the slow job on every system. Pre-commit covers most of
it locally, but not all: commitizen is a `commit-msg`-stage hook, so
`uv run pytest -m meta` is the only local way to check it.

### Test Markers

`uv run pytest --markers` lists them. They are defined in `pyproject.toml`.

Run the docs lane as `uv run pytest docs/guide -n 4 -m "not network"`. The bare
form also collects the `network` blocks, which each download hundreds of MB
of administrative boundaries from a live service — they belong to the network CI
lane, and locally they time out and read as a flaky docs lane.

---

## One owner per concept

Ask these owners for policy; callers pass explicit inputs instead of keeping local
copies or compatibility wrappers. The guard set is in
`docs/development.md` (owner guards).

| Concept | Owner module | Public entry points |
|---|---|---|
| Final Parquet write policy | `geoparquet_io/core/parquet_writer.py`, `geoparquet_io/core/write_funnels.py`, `geoparquet_io/core/compression.py` | `WriteOptions`, `resolve_output_geoparquet_version`, `resolve_row_group_rows`, `resolve_codec`, `write_parquet_with_metadata`, `write_geoparquet_table`, `located_row_group_layout`, `ensure_located_row_groups` |
| Process-wide keyword deprecation warnings | `geoparquet_io/core/deprecation.py` | `warn_deprecated` |
| Spatial sort orchestration | `geoparquet_io/core/sort_common.py` | `run_sort`, `advised_output_version` |
| Footer patch or rewrite | `geoparquet_io/core/parquet_footer.py` | `patch_or_rewrite` |
| Geo block decoding | `geoparquet_io/core/geo_metadata.py` | `read_raw_geo`, `sanitized_carried_geo`, `declared_version` |
| Geo block composition and covering | `geoparquet_io/core/geo_metadata.py`, `geoparquet_io/core/bbox_structure.py` | `compose_geo_block`, `GeoBlockOptions`, `build_bbox_covering`, `bbox_struct_child_names_match`, `covering_bbox_refs` |
| Geometry statistics and bounds | `geoparquet_io/core/geo_metadata.py` | `geometry_stats_of`, `bounds_of`, `geometry_types_of`, `merged_geometry_stats`, `bbox_xy` |
| Non-planar edges | `geoparquet_io/core/edges.py`, `geoparquet_io/core/geometry_repair.py` | `detect_edges`, `edges_for_version`, `carry_edges`, `representative_point_sql`, `geoarrow_type_edges`, `require_planar_export`, `require_planar_export_file` |
| Geometry identity and read expressions | `geoparquet_io/core/geometry_detection.py` | `primary_geometry_column`, `resolve_geometry_column`, `resolve_geometry_read`, `require_geometry_column`, `create_geometry_view` |
| CRS | `geoparquet_io/core/crs_utils.py` | `crs_of`, `is_geographic`, `is_projected`, `crs_equal`, `projjson_for_label`, `load_crs` |
| Shapes at the date line (±180) | `geoparquet_io/core/date_line.py` | `reproject_sql`, `naming_the_refusal`, `CUT_AT_ANTIMERIDIAN` |
| Memory ceilings and byte sizes | `geoparquet_io/core/memory_limits.py`, `geoparquet_io/core/sizing.py` | `open_bounded_connection`, `scoped_bounded_connection`, `scoped_write_memory_limit`, `parse_size_string`, `format_size`, `format_memory_limit`, `mb_to_bytes` |
| SQL escaping and native type probes | `geoparquet_io/core/duckdb_utils.py`, `geoparquet_io/core/duckdb_metadata.py` | `sql_literal`, `sql_path`, `quote_identifier`, `native_geo_type`, `is_native_geo_column` |
| Paths, remote access, overwrite and staging | `geoparquet_io/core/remote.py`, `geoparquet_io/core/file_utils.py` | `RemoteOptions`, `remote_options_from_keywords`, `is_remote_url`, `has_glob_pattern`, `is_partition_path`, `handle_output_overwrite`, `atomic_write`, `sweep_orphaned_dirs`, `sweep_orphaned_staging_dirs`, `scratch_file`, `scratch_path`, `scratch_dir` |
| Column-name resolution | `geoparquet_io/core/column_selection.py` | `fold`, `find_column`, `matching_columns`, `unique_name`, `exclude_columns`, `resolve_columns_against_schema` |
| Index add and partition workflows | `geoparquet_io/core/index_ops.py` | `IndexSpec`, `add_index_column`, `ensure_index_column`, `index_expression`, `index_point` |
| HTTP retries | `geoparquet_io/core/http_retry.py` | `make_request_with_retry`, `run_with_retry`, `retry_wait`, `parse_retry_after` |
| Offset paging of a remote service | `geoparquet_io/core/paging.py` | `Page`, `fetch_pages`, `check_row_count` |
| CLI options and report formatting | `geoparquet_io/cli/decorators.py`, `geoparquet_io/core/bbox_parse.py`, `geoparquet_io/core/json_output.py`, `geoparquet_io/cli/commands/check.py` | `overwrite_option`, `refuse_together`, `parse_bbox`, `BBox`, `dumps_json`, `MultiFileCheckRunner` |
| What a check looks at and what its fix writes | `geoparquet_io/core/check_options.py` | `CheckOptions`, `check_options_from_keywords`, `FIXABLE_CHECKS` |
| Spatial joins | `geoparquet_io/core/duckdb_utils.py`, `geoparquet_io/core/admin_datasets.py` | `build_spatial_join_condition`, `build_spatial_join_query`, `build_admin_subquery`, `admin_match_order` |
| Query schema and row-group statistics | `geoparquet_io/core/duckdb_utils.py`, `geoparquet_io/core/duckdb_metadata.py` | `query_schema`, `describe_query`, `get_row_group_bbox_stats`, `get_per_row_group_bbox_stats`, `get_row_group_sizes` |
| Error classification and CLI translation | `geoparquet_io/core/exceptions.py`, `geoparquet_io/cli/exception_handler.py` | `classify_failure`, `redact_credentials`, `status_message`, `error_boundary` |
| GDAL format writes | `geoparquet_io/core/format_writers.py` | `write_gdal_format` |
| DuckDB capabilities | `geoparquet_io/core/duckdb_utils.py` | `duckdb_capabilities`, `DuckDBCapabilities`, `complete_without_fetch`, `resolve_load_spatial` |

## Code Quality

**All handled by pre-commit.** See `.pre-commit-config.yaml` for full list.

**Docstrings and comments: two lines at most, no history.** `scripts/check_comments.py`
enforces it; the exceptions (Click help, one-line `Args:` entries in `api/`, lines with a
URL) are in `docs/development.md`. Put rationale and history in the commit and PR body.

| Stage | Hooks |
|-------|-------|
| commit | ruff, ruff-format, codespell, actionlint, zizmor, duckdb-antipatterns, no-click-echo, check-comments, owner-only-defs, check-duplicates, pylint-duplicates, vulture, vulture-tests, no-cwd-change-in-tests, check-api-for-cli, validate-claude-md, sync-dependencies (plus the stock whitespace/YAML/TOML/merge-conflict checks) |
| commit-msg | commitizen |
| pre-push | xenon (complexity), import-linter, deptry, owner-only-defs, check-duplicates, pylint-duplicates, vulture, vulture-tests, mypy, fast-tests |

Complexity guidance: guard clauses, dictionary dispatch, max 30-40 lines/function.

---

## Git Workflow

**Commits**: Enforced by commitizen hook. Format: `type(scope): message`
**PRs**: Update `docs/guide/` and `docs/api/python-api.md` if API changed.

### The PR title is the changelog entry

**Enforced by `.github/workflows/pr-title.yml`** (`cz check` on the title, a
required check). A squash merge uses the PR title as the commit message, and
`scripts/release_notes.py` groups the changelog by the type in that title.

`type(scope): summary`, `!` after the scope for a breaking change. The type
decides the section, so pick it for where the entry should land:

| Type | Changelog section |
|------|-------------------|
| `feat` | Added |
| `fix` | Fixed |
| `perf`, `refactor`, `revert` | Changed |
| `docs` | Documentation |
| `test`, `ci`, `chore`, `style`, `build` | Internal — *counted, not listed* |
| `build(deps...)`, or any bot bump | Dependencies — *counted, not listed* |
| anything with `!` | **Breaking** |

Write the summary as the line a user reads in the changelog, not as a note to
the reviewer: `fix(convert): keep CSV rows whose geometry is NULL`, not
`fix: address review feedback`. A breaking change needs `!` in the *title* — a
squash merge drops the body, so `BREAKING CHANGE:` written there is lost.

A title that cannot be fixed after the fact is not a blocker: rewrite it for the
changelog in `scripts/release_title_overrides.json`, which leaves the PR alone.

---

## Releases

Use the `release` skill (`.claude/skills/release/`). Do not hand-write a
changelog section and do not run `cz bump` on its own.

`CHANGELOG.md` sections are generated from the merged pull requests by
`scripts/release_notes.py`, which asks GitHub for its own release-note list and
groups it into Keep a Changelog sections by conventional-commit type:

```bash
uv run python scripts/release_notes.py 1.4.0 --previous v1.3.0          # preview
uv run python scripts/release_notes.py 1.4.0 --previous v1.3.0 --write  # apply
```

One line per PR — `- <title> by @<author> in #<number>` — in this section order:
Breaking, Added, Changed, Fixed, Documentation, then New Contributors and the Full
Changelog link.

**Internal and dependency work is counted, not listed.** Anything typed `test`,
`ci`, `chore`, `style` or `build` — and every bot bump — is left out, under a
one-line note giving the counts. The compare link and the GitHub release page
still carry them. This is why the type in a PR title matters: it decides whether
the change is published or only counted.

Above them go two to four paragraphs of highlights, written by hand, and the last
one **must name every first-time contributor**, say what they contributed, give
their pull-request count when it is more than one, and thank them. `--contributors` prints each one with every PR they wrote, which is
more than the `### New Contributors` list shows:

```bash
uv run python scripts/release_notes.py 1.4.0 --previous v1.3.0 --contributors
```

`scripts/release_title_overrides.json` rewrites a non-conforming PR title for the
changelog only. Add an entry whenever the generator leaves something in
`### Uncategorized`; that heading must be gone before a release ships.

`update_changelog_on_bump` is off, so `cz bump` writes versions only and leaves
the reviewed section alone. The skill stops for human review before anything is
bumped or tagged.

---

## New Feature Checklist

1. [ ] Core logic in `core/<feature>.py`
2. [ ] CLI wrapper in `cli/commands/<group>.py`, registered in `cli/main.py` with
   `cli.add_command()`. Where a helper goes: shared by many groups → `cli/_shared.py`;
   a reusable option or `cls=` command class → `cli/decorators.py`; used by one group
   only → it travels with that group's module.
3. [ ] Python API in `api/table.py` and `api/ops.py`; register it in `tests/parity_registry.py`
4. [ ] Tests in `tests/`
5. [ ] Docs in `docs/guide/`

---

## Debugging

```bash
gpio inspect summary file.parquet --verbose
gpio inspect meta file.parquet --json
gpio extract input.parquet output.parquet --dry-run --show-sql
```
