# geoparquet-io test suite

One test module per command, core module or behavior, named `test_<subject>.py`.
`tests/e2e/` holds whole-pipeline journeys and `tests/docs_examples/` runs the
fenced examples in `docs/guide/`. See the
[development guide](../docs/development.md) for the CI tiers.

## Shared helpers

- `conftest.py` - fixtures, the DuckDB thread cap, and the per-test logger and cache isolation
- `native_geo_probes.py` - paired CRS readers (`geo_block_crs_id` reads only the `geo`
  block, `logical_crs_id` only the Parquet logical type), `spec_failures`/`spec_problems`
  for gpio's own verdict, and native-geo-only fixture builders
- `fix_output_oracle.py` - `assert_fix_output_is_sound`: what every `gpio check --fix`
  output has to satisfy. A test that runs `--fix` hands its output to the oracle.
- `http_transport.py` - the offline transport the WFS/ArcGIS extractor tests run on
- `test_validate_verdict_arms.py` - every FAILED verdict `gpio check spec` can reach,
  reached from a one-defect file, and `FAILED_ARMS`, the ratchet that makes a new
  FAILED-reporting function in `validate.py` fail until a test claims it

## Test Data

The `data/` directory contains test GeoParquet files:
- `places_test.parquet` - 766 rows with place data including bbox column
- `buildings_test.parquet` - 42 rows with building geometries

### geoparquet-testing corpus (submodule)

`data/geoparquet-testing/` is a git submodule vendoring the official
[geoparquet-testing](https://github.com/geoparquet/geoparquet-testing) corpus,
used by `test_geoparquet_corpus.py` (marker: `corpus`). Initialize it with:

```bash
git submodule update --init
```

Without it those tests skip with a hint. The pin is a specific upstream commit;
bump it deliberately, because fixture changes can alter expected results. Judge
each discrepancy against the spec text. In `test_geoparquet_corpus.py`, record a
confirmed gpio bug in `KNOWN_VALIDATION_BUGS` and a corpus bug in
`CORPUS_BUG_FILES`.

## Running Tests

Install the test tools first with `uv sync --all-extras`.

```bash
uv run pytest -n auto -m "not slow and not network and not meta"  # the fast lane
uv run pytest tests/test_check.py                                 # one file
uv run pytest tests/test_check.py -k compression                  # some of its tests
```

Local runs measure no coverage. The CI floor is `[tool.coverage.report] fail_under`
in `pyproject.toml`; `uv run python scripts/coverage_floor.py` re-measures it.

## Adding New Tests

When adding new functionality:
1. Add tests to the appropriate test file
2. Use the fixtures from `conftest.py` for test data and temporary directories
3. Follow the existing test patterns for consistency
4. Ensure tests clean up after themselves (fixtures handle cleanup automatically)

## Test Fixtures

Common fixtures available in all tests:
- `test_data_dir` - Path to test data directory
- `places_test_file` - Path to places test parquet file
- `buildings_test_file` - Path to buildings test parquet file
- `temp_output_dir` - Temporary directory for test outputs (auto-cleaned)
- `temp_output_file` - Temporary output file path (auto-cleaned)
