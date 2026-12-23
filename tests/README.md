# GeoParquet Tools Test Suite

This directory contains the comprehensive test suite for geoparquet-tools.

## Overview

The test suite covers all major commands and functionality:
- **Check commands**: Testing validation and inspection of GeoParquet files
- **Sort commands**: Testing Hilbert curve spatial ordering
- **Add commands**: Testing adding bbox columns and admin divisions
- **Format commands**: Testing bbox metadata formatting
- **Partition commands**: Testing partitioning by string columns and admin boundaries

## Test Files

- `test_check.py` - Tests for check commands (all, spatial, compression, bbox, row-group)
- `test_sort.py` - Tests for sort commands (hilbert)
- `test_add.py` - Tests for add commands (bbox, admin-divisions)
- `test_format.py` - Tests for format commands (bbox-metadata)
- `test_partition.py` - Tests for partition commands (string, admin)
- `conftest.py` - Shared fixtures and configuration

### Shared helpers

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

### Run all tests
```bash
pytest
```

### Run with verbose output
```bash
pytest -v
```

### Run with coverage
```bash
pytest --cov=geoparquet_tools --cov-report=term-missing
```

### Run specific test file
```bash
pytest tests/test_check.py
```

### Run specific test
```bash
pytest tests/test_check.py::TestCheckCommands::test_check_all_places
```

## Coverage

The CI floor is `[tool.coverage.report] fail_under` in `pyproject.toml`, two points under the measured combined line+branch figure recorded in the comment above it (`uv run python scripts/coverage_floor.py` re-measures). The fast suite covers:
- CLI command interfaces
- Core functionality for all major operations
- Error handling for invalid inputs
- Output file verification
- Data preservation checks

## Continuous Integration

The test suite is automatically run on every commit via GitHub Actions (`.github/workflows/tests.yml`).

On a pull request, the fast tests run on Ubuntu (Python 3.11 and 3.13) and
Windows (3.13), and on 3.12 in the DuckDB 2.0 job. After merge and nightly,
macOS (3.13) joins them.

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
