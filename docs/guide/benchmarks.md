# Performance Benchmarks

gpio includes a benchmark suite for measuring performance and detecting regressions across versions.

Two CI checks use the seeded inputs in `scripts/profile_matrix/`:

- **Call counters** run on every pull request and can block it. They do not depend
  on machine speed. See [Counter Gates](#counter-gates).
- **Wall time** is compared on demand and never blocks a merge. See
  [Timing Comparison](#timing-comparison).

`gpio benchmark suite` is a separate public command.

## Quick Start

The local profile harness runs seeded inputs in a fresh process for each repetition.
Install the profiling tools and run the full matrix with three repetitions:

<!-- doctest: skip="runs the full performance matrix" -->
```bash
uv sync --extra profile
uv run python -m scripts.profile_command --size full --runs 3 --output matrix.json
```

For a focused run, add `--command sort-str`. The matrix definition is `scripts/profile_matrix/matrix.py`,
the single list of command/workload pairs.

For separate diagnostic runs (DuckDB operators and call counters for every
command, py-spy and native memray for the slowest 20):

<!-- doctest: skip="runs full diagnostic profiling" -->
```bash
uv run python -m scripts.profile_costs matrix.json
```

The diagnostics produce `costs.md`, `costs.json` and raw captures beside the
matrix. Their overhead is excluded from baseline timing. Operator shares use
summed operator CPU; sampled symbols cover the child lifetime. Memray measures
allocation high water, which can include reserved, nonresident memory; it does
not attribute process RSS to symbols. Memray requires Linux or macOS.

`--child --command NAME --work-dir DIR --output ROW.json` runs one command
in-process. Add `--spies`, `--memray CAPTURE.bin`, or `--pyinstrument REPORT.html`
for diagnostics, and `--input-path INPUT` to use a fixture generated outside the
child. `GPIO_DUCKDB_PROFILE=DIR` enables per-query operator JSON.

## Command Coverage

The single profiling matrix is `scripts/profile_matrix/matrix.py`. It covers
CLI import, conversion and GDAL exports, indexes, sorting, partitioning, checks,
inspection, extraction and streaming, aggregate breakdowns, admin joins and
overviews, plus the corresponding eager Table API paths. The stdout producer
and stdin GeoJSON consumer are measured separately, with IPC fixture generation
outside the measured child; simultaneous pipeline RSS is not inferred. Admin variants exercise
WKB without bbox, native geometry and reprojected input. Remote fixtures use a
local HTTP server with range requests; WFS uses a local paginated service.

Select one matrix command with `--command`; omit it for the complete matrix.
The earlier version script's operation and file presets are replaced by these
command IDs and the seeded `small`/`full` workloads below. Existing multi-engine
comparisons remain available through `gpio benchmark suite`.

## Running Benchmarks Locally

### Seeded Profile Workloads

`scripts/profile_matrix/workloads.py` owns the generators. Small inputs are
for harness checks; full inputs are for comparisons. Reuse the same seed and
size on both revisions, and generate outside the timed process.

| Workload | Shape | Full size |
|----------|-------|-----------|
| W1 | Points, ID, category, numeric value | 1,000,000 rows |
| W2 | Small square polygons | 1,000,000 rows |
| W2-skew | Polygons, 95% in a small cluster | 1,000,000 rows |
| W3 | Many tiny Parquet files | 1,000 files × 100 rows |
| W4 | Points over localhost HTTP with byte ranges | 1,000,000 rows |
| W5 | 500 declared WKB geometry columns | 2 rows |
| W6 | Local paginated WFS service | 1,000 features |

=== "CLI"
    <!-- doctest: skip="runs an external profiling script" -->
    ```bash
    uv run python -m scripts.profile_command --command sort-str --size small --runs 3 --output sort-str.json
    ```

=== "Python"
    ```python
    from scripts.profile_matrix.workloads import generate_workload, serve_workload

    path = generate_workload("W4", "profile-inputs", size="small", seed=1368)
    with serve_workload(path) as url:
        print(url)  # Use the URL while this context is open.
    ```

### CLI Benchmark Commands

gpio also includes built-in benchmark commands:

```bash
# Run a focused benchmark suite on a local file
gpio benchmark suite --files input.parquet --operations core --iterations 1

# Compare converter performance on a single file
gpio benchmark compare input.parquet
```

## Profiling Integration

When benchmarks identify performance regressions, profiling helps diagnose which code paths are responsible.

### Enabling Profiling

Add the `--profile` flag to enable cProfile integration:

=== "CLI"
    <!-- doctest: skip="needs path/to/file.parquet, which the harness does not seed" -->
    ```bash
    # Run benchmarks with profiling enabled
    gpio benchmark suite \
      --files path/to/file.parquet \
      --operations core \
      --profile \
      --profile-dir ./profiles

    # Profile specific operations
    gpio benchmark suite \
      --files large.parquet \
      --operations add-bbox,sort-hilbert \
      --profile
    ```

=== "Python"
    <!-- doctest: skip="names a benchmark operation ('extract') the suite does not define" -->
    ```python
    from geoparquet_io.core.benchmark_suite import run_benchmark_suite
    from pathlib import Path

    # Run benchmarks with profiling enabled
    result = run_benchmark_suite(
        input_files=[Path('path/to/file.parquet')],
        operations=['add-bbox', 'extract', 'inspect'],
        iterations=3,
        profile=True,
        profile_dir=Path('./profiles'),
        verbose=True
    )

    # Profile files are saved in ./profiles/
    print(f"Generated {len(result.results)} benchmark results")
    ```

This generates `.prof` files in the specified directory (default: `./profiles/`).

### Analyzing Profile Data

**View profile interactively:**

=== "CLI"
    ```bash
    uv run python -m pstats profiles/add-bbox_large_1.prof
    # Then use commands like:
    # - stats 20  (show top 20 functions)
    # - sort cumtime  (sort by cumulative time)
    # - callers duckdb  (show callers of duckdb functions)
    ```

=== "Python"
    <!-- doctest: skip="passes a str where the benchmark API expects a Path" -->
    ```python
    import pstats

    # Show top 20 slowest functions
    pstats.Stats('profiles/add-bbox_large_1.prof').sort_stats('cumulative').print_stats(20)
    ```

**Sample profile output:**
```
Profile: add-bbox_large_1.prof
================================================================================

Top 20 functions by cumulative time:

   ncalls  tottime  percall  cumtime  percall filename:lineno(function)
        1    0.002    0.002   12.456   12.456 geoparquet_io/core/add_column.py:45(add_bbox_column)
        1    0.001    0.001   11.234   11.234 duckdb.py:123(execute)
      100    5.678    0.057    9.876    0.099 duckdb.py:234(_fetch_arrow)
    10000    2.345    0.000    3.456    0.000 pyarrow.lib:456(cast)
```

### DuckDB Query Profiles

cProfile shows where the Python time goes, but most of a conversion's work
happens inside DuckDB queries. Set the `GPIO_DUCKDB_PROFILE` environment
variable to a directory to turn on DuckDB's own profiler for every connection
gpio opens — any command, no flags or code changes:

=== "CLI"
    ```bash
    GPIO_DUCKDB_PROFILE=profiles gpio convert geoparquet input.parquet output.parquet
    ls profiles
    # gpio-profile-20261015T110948123456-p99396-3fa2c1-c1-q0017.json
    # gpio-profile-20261015T110948123456-p99396-3fa2c1-c1-q0021.json
    ```

=== "Python"
    ```python
    import os

    os.environ["GPIO_DUCKDB_PROFILE"] = "profiles"

    import geoparquet_io as gpio

    gpio.convert("input.parquet").write("output.parquet")
    ```

The value is a **directory path**, not an on/off switch. It is resolved to an
absolute path when each connection opens, so a later change of working
directory does not move it, and it is created if missing. A value that looks
like a flag (`1`, `true`, `yes`, `on`, `0`, `false`, `no`, `off`) is only used
when a directory of that name already exists; otherwise gpio warns and runs
without profiling rather than creating a `./true/` directory. Any other
unusable path also logs a warning and the command runs on without profiling.

Each profile is its own JSON file, named
`gpio-profile-<time>-p<pid>-<token>-c<connection>-q<statement>.json`. The
microsecond time, process ID and random token keep names distinct across
processes (containers often all run as PID 1), and gpio never picks a name
that is already on disk, so one query's file never overwrites another's. Each
file holds the SQL text and an operator tree with per-operator timings, so you
can see which query inside a command is slow. On DuckDB 1.5 the SQL is the
`query_name` key and the tree hangs off `children`; DuckDB 2.0 moves the SQL to
`query.sql` and the tree to `operator`.

**Which statements get a profile.** DuckDB decides, and it writes a profile
only when a statement's result is *fully consumed*: a `COPY ... TO` write, a
`fetchall()`, an Arrow table read to the end. Those are the reads and writes
that move a command's data, so they are the ones you usually want. Several
kinds of statement leave no file, which is why the statement numbers have
gaps:

- `SET`, `CREATE` and other statements DuckDB does not profile;
- on DuckDB 1.5, small lookups gpio reads as a single row (a row count, a
  bounding box, a metadata probe), whose result is never exhausted. DuckDB 2.0
  requires gpio to finish those results, so there they do get a profile;
- a result abandoned when the next statement starts.

A `gpio sort hilbert` run, for example, writes a single profile — for the
`COPY` that writes its output — out of more than a dozen statements. To
profile a statement that leaves no file, take its SQL (`--show-sql` prints it
on the commands that offer it) and run it yourself under `EXPLAIN ANALYZE` in
the DuckDB CLI. Setting DuckDB's `enable_profiling` by hand does not help: it
follows the same fully-consumed rule.

Two further caveats. For code that uses a gpio connection directly, a DuckDB
relation from `con.sql()` runs when it is fetched, not when it is built, so if
another query ran in between, the relation's profile replaces that query's
file. And a profile directory deleted or
made unwritable between statements is re-created, or profiling is switched
off for that connection with a single warning — but one removed (or a disk
that fills) *while* a statement runs fails that statement, because DuckDB
writes the profile as the statement finishes.

### Profiling Overhead

- Profiling adds ~5-15% overhead to benchmark timing
- Profile files are typically 50-500KB each
- Disabled by default to keep benchmarks fast

## Counter Gates

`tests/test_counter_gates.py` runs every matrix command on a small input and on one twice
as large: twice the rows, row groups, files, or geometry columns. It counts connections,
spatial-extension loads, SQL statements, PyArrow footer reads, Parquet writes and Arrow
materializations, and compares them with `tests/counter_budget.toml`. It fails when a
count differs from its budget. Commands that changed by the same amount share one line,
because they usually share one cause:

```
execute +1 at small input, +1 at double, in 7 of 8 commands here: sort-str, add-bbox, ...
```

Remove extra work. If a change is meant, write the new numbers with
`uv run python -m tests.test_counter_gates`, and give the reason in the pull request.
A saving also fails until its lower number is written, so it cannot be lost again. On
DuckDB 2.0 only an increase fails. The counts do not cover work inside one DuckDB
query, such as a slower plan; the timing comparison does.

## Timing Comparison

The **Benchmark** workflow times a base and a head revision on the same GitHub runner,
in turn (base, head, base, head), and compares the least time of each. It is red when a
command is at least 20% slower, but it is not a required check.

- **On a pull request**, add the `benchmark` label. The base is the target branch.
- **Before a release, or for any two revisions**, go to **Actions** → **Benchmark** →
  **Run workflow**, select the branch to measure, and enter the base, such as `v1.8.0`.

With 3 pairs at full size, unchanged code was marked slow in under 1% of trials, and a
real 25% slowdown was missed in 16 to 33%. Use 10 pairs when a result is near the limit.
Small inputs are less reliable: up to 5% false alarms.
These rates were measured on a shared ARM machine, not on a GitHub runner.

Each revision writes its own prepared file for `extract-remote-bbox`, `convert-stdin` and
the other commands that need one. Their times then include a change in how gpio writes it.

The table is in the run summary. It also shows peak memory and whether both revisions
wrote the same bytes ("varies" means one revision's own runs differ). The measurements and logs are kept for 30 days.

To run the same comparison locally (commit first: it measures commits, in git worktrees
inside the output directory):

<!-- doctest: skip="checks out and times two revisions" -->
```bash
bash scripts/run_matrix.sh v1.8.0 HEAD results full 3 sort-hilbert add-bbox
python3 scripts/benchmark_compare.py results sort-hilbert add-bbox
git worktree remove --force results/base-tree
git worktree remove --force results/head-tree
```

## Interpreting Results

### Expected Variance

- **Small files (<10K rows)**: High variance (±20%) due to startup overhead
- **Large files (>100K rows)**: Low variance (±5%), most reliable for comparison
- **CI environment**: May differ from local; compare CI-to-CI results

### Known Performance Characteristics

| Operation | Notes |
|-----------|-------|
| `inspect` | Slower since v0.6.0 due to geometry type detection |
| `add-bbox` | 75x faster since v0.6.0 for large files |
| `extract` with geometry | Slow due to WKB serialization; use `--exclude-cols geometry` if not needed |
| `sort-hilbert` | Scales linearly with row count |

## Pre-Release Checklist

Before releasing a new version, run the **Benchmark** workflow on `main` with the previous
release tag as the base. Explain an intended slowdown in the release notes.
