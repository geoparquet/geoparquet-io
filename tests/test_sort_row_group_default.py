"""``gpio sort`` must default to the row-group size it advertises, ``DEFAULT_ROW_GROUP_ROWS``.
gpio snaps a request to whole 2,048-row vectors, so the assertions are exact equalities.
"""

from __future__ import annotations

import io
import json
import logging
import math
import random
import re
import struct
import sys
from unittest import mock

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.check_parquet_structure import SPATIAL_ROW_COUNT_RANGE
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.hilbert_order import hilbert_order
from geoparquet_io.core.parquet_writer import (
    DEFAULT_ROW_GROUP_ROWS,
    SPATIAL_BAND_TOP_ROWS,
    WRITER_VECTOR_ROWS,
    align_to_writer_vector,
    resolve_row_group_rows,
)
from geoparquet_io.core.str_order import DEFAULT_STR_TILE_SIZE

# The fewest rows that tell the layouts apart: more than one default group (49,152) and at most
# one of DuckDB's own 122,880. An explicit 50,000 also needs a full group to show its size.
ROW_COUNT = 60_000

# DuckDB's Parquet writer rounds a ROW_GROUP_SIZE up to a multiple of its vector size.
WRITER_CHUNK_ROWS = 2048


def _writer_ceiling(rows: int) -> int:
    """What the writer itself would make of a request: a strict ceiling to a whole vector.
    Independent of gpio's code, so the alignment tests do not compare gpio with itself.
    """
    return max(1, math.ceil(rows / WRITER_CHUNK_ROWS)) * WRITER_CHUNK_ROWS


def _pseudo_quadkey(value: int, digits: int = 13) -> str:
    """A quadkey-shaped string, so ``sort quadkey`` need not compute a real one."""
    out = []
    for _ in range(digits):
        out.append(str(value % 4))
        value //= 4
    return "".join(reversed(out))


def _write_points(path, n=ROW_COUNT, seed=775):
    """Write a small GeoParquet file of random WKB points as one row group."""
    rng = random.Random(seed)
    geometry = [
        struct.pack("<BIdd", 1, 1, rng.uniform(-180, 180), rng.uniform(-85, 85)) for _ in range(n)
    ]
    table = pa.table(
        {
            "id": pa.array(range(n), pa.int64()),
            "name": pa.array([f"f{i % 997}" for i in range(n)], pa.string()),
            "quadkey": pa.array([_pseudo_quadkey(i) for i in range(n)], pa.string()),
            "geometry": pa.array(geometry, pa.binary()),
        }
    )
    metadata = {
        b"geo": json.dumps(
            {
                "version": "1.1.0",
                "primary_column": "geometry",
                "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
            }
        ).encode("utf-8")
    }
    pq.write_table(table.replace_schema_metadata(metadata), str(path))
    return str(path)


def _row_group_rows(path) -> list[int]:
    parquet_file = pq.ParquetFile(str(path))
    return [parquet_file.metadata.row_group(i).num_rows for i in range(parquet_file.num_row_groups)]


@pytest.fixture(scope="module")
def points_file(tmp_path_factory):
    return _write_points(tmp_path_factory.mktemp("sort_rg") / "points.parquet")


# Every ``gpio sort`` subcommand, with the extra arguments it needs beyond
# input and output.
SORT_COMMANDS = {
    "hilbert": [],
    "str": [],
    "quadkey": [],
    "column": ["id"],
}


def _help_default_rows(command: str) -> int:
    """The row count ``--row-group-size --help`` advertises as its default.
    Parsed from the option's own help string, because Click wraps the rendered block.
    """
    result = CliRunner().invoke(cli, ["sort", command, "--help"])
    assert result.exit_code == 0, result.output
    subcommand = cli.commands["sort"].commands[command]
    option = next(param for param in subcommand.params if "--row-group-size" in param.opts)
    number = re.search(r"default: ([\d,]+)", option.help or "")
    assert number, f"--row-group-size help states no default: {option.help!r}"
    rows = int(number.group(1).replace(",", ""))
    assert "--row-group-size INTEGER" in result.output, result.output
    # Compare the string as written, not a reformatting of it: the help text
    # groups thousands, and Click never breaks a line inside "49,152".
    assert number.group(1) in " ".join(result.output.split()), result.output
    return rows


@pytest.mark.parametrize("command", sorted(SORT_COMMANDS))
def test_help_advertises_the_sort_default(command):
    """Every sort subcommand's help names the default the sort commands use."""
    assert _help_default_rows(command) == DEFAULT_ROW_GROUP_ROWS


# ``sort hilbert``'s default is G7's ``sort_hilbert-row_groups`` cell and
# ``test_sorted_output_lands_on_exactly_the_advertised_default`` below.
@pytest.mark.parametrize("command", sorted(set(SORT_COMMANDS) - {"hilbert"}))
def test_default_row_groups_match_the_advertised_default(command, points_file, tmp_path):
    """A bare ``gpio sort <cmd>`` writes groups of the size ``--help`` promises."""
    output = tmp_path / f"{command}.parquet"
    result = CliRunner().invoke(
        cli, ["sort", command, points_file, str(output), *SORT_COMMANDS[command]]
    )
    assert result.exit_code == 0, result.output

    advertised = _help_default_rows(command)
    ceiling = align_to_writer_vector(advertised)
    groups = _row_group_rows(output)

    assert sum(groups) == ROW_COUNT
    # Every full group is the advertised size (rounded up to a writer chunk);
    # only the trailing remainder group may be smaller.
    assert max(groups) <= ceiling, f"{command}: groups {groups} exceed {ceiling}"
    assert max(groups) > advertised * 0.9, f"{command}: groups {groups} far below {advertised}"
    assert len(groups) == math.ceil(ROW_COUNT / ceiling), f"{command}: groups {groups}"


def test_default_is_inside_the_recommended_spatial_band(points_file, tmp_path):
    """The rows that land on disk sit inside the 10,000-50,000 band ``gpio check`` recommends."""
    spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE
    assert spatial_low <= DEFAULT_ROW_GROUP_ROWS <= spatial_high

    output = tmp_path / "band.parquet"
    result = CliRunner().invoke(cli, ["sort", "hilbert", points_file, str(output)])
    assert result.exit_code == 0, result.output
    assert spatial_low <= max(_row_group_rows(output)) <= spatial_high


def test_explicit_row_group_size_still_wins(points_file, tmp_path):
    """The new default must not shadow an explicit ``--row-group-size``."""
    output = tmp_path / "explicit.parquet"
    result = CliRunner().invoke(
        cli,
        ["sort", "hilbert", points_file, str(output), "--row-group-size", "20000"],
    )
    assert result.exit_code == 0, result.output
    assert max(_row_group_rows(output)) == align_to_writer_vector(20_000)


def test_row_group_size_mb_is_not_overridden_by_the_default(points_file, tmp_path):
    """``--row-group-size-mb`` must still size groups, not collide with the default."""
    output = tmp_path / "mb.parquet"
    result = CliRunner().invoke(
        cli,
        ["sort", "hilbert", points_file, str(output), "--row-group-size-mb", "1MB"],
    )
    assert result.exit_code == 0, result.output
    # A 1MB target on this data is far smaller than 50,000 rows, so the MB path
    # is demonstrably the one that sized the groups.
    assert max(_row_group_rows(output)) < DEFAULT_ROW_GROUP_ROWS


def test_streaming_path_receives_the_resolved_default(points_file, tmp_path, monkeypatch):
    """The streaming branch gets the resolved default, not a bare ``None``.
    The default is resolved before ``hilbert_order`` forks on stdin/stdout.
    """
    with pq.ParquetFile(points_file) as source:
        table = source.read()

    ipc_buffer = io.BytesIO()
    writer = ipc.RecordBatchStreamWriter(ipc_buffer, table.schema)
    writer.write_table(table)
    writer.close()
    ipc_buffer.seek(0)

    mock_stdin = mock.MagicMock()
    mock_stdin.isatty.return_value = False
    mock_stdin.buffer = ipc_buffer
    monkeypatch.setattr(sys, "stdin", mock_stdin)

    output = tmp_path / "streamed.parquet"
    hilbert_order("-", str(output))

    rows = _row_group_rows(output)
    assert sum(rows) == table.num_rows
    assert max(rows) == DEFAULT_ROW_GROUP_ROWS


def test_str_tile_size_tracks_the_sort_default():
    """``sort str``'s in-memory tile size is the sort default, not a stray constant.
    If it drifts, the strips depend on whether ``--row-group-size-mb`` was passed.
    """
    assert DEFAULT_STR_TILE_SIZE == DEFAULT_ROW_GROUP_ROWS


class TestWriterVectorAlignment:
    """gpio snaps a row-group request up to a whole 2,048-row vector, as DuckDB's writer does.
    49,153 to 50,000 snap down to 49,152 instead, to stay in the band ``gpio check`` advises.
    """

    def test_the_writer_rounds_a_request_up_to_a_whole_vector(self, tmp_path):
        """The writer's rounding is a *ceiling*: 3,000 rows becomes 4,096, not the nearer 2,048."""
        import duckdb

        requests = (3_000, 8_193, 9_000, 9_215, 50_000, DEFAULT_ROW_GROUP_ROWS)
        connection = duckdb.connect()
        try:
            connection.execute("CREATE TABLE t AS SELECT i AS id FROM range(60000) tbl(i)")
            measured = {}
            for request in requests:
                out = tmp_path / f"vector_{request}.parquet"
                connection.execute(f"COPY t TO '{out}' (FORMAT PARQUET, ROW_GROUP_SIZE {request})")
                measured[request] = max(_row_group_rows(out))
        finally:
            connection.close()

        assert measured[3_000] == 4_096, measured
        assert measured[50_000] == 51_200, measured
        # The default is a whole number of vectors, so the writer leaves it be.
        assert measured[DEFAULT_ROW_GROUP_ROWS] == DEFAULT_ROW_GROUP_ROWS, measured
        # It is a ceiling at every measured point, never a nearest: 8,193 and
        # 9,000 both land on 10,240 rather than 8,192.
        assert measured == {request: _writer_ceiling(request) for request in requests}, measured

    def test_the_writer_vector_matches_the_one_duckdb_publishes(self):
        """The premise is a DuckDB build constant, so read it rather than trust it."""
        import duckdb

        assert WRITER_VECTOR_ROWS == duckdb.__standard_vector_size__

    def test_the_local_band_top_matches_the_band_check_uses(self):
        """``parquet_writer``'s copy of the band top matches ``SPATIAL_ROW_COUNT_RANGE``.
        It keeps a copy because ``check`` imports it, so importing the band would be a cycle.
        """
        assert SPATIAL_BAND_TOP_ROWS == SPATIAL_ROW_COUNT_RANGE[1]

    def test_the_default_is_a_whole_number_of_writer_vectors(self):
        """The default is the largest whole vector at or below the band's top."""
        spatial_high = SPATIAL_ROW_COUNT_RANGE[1]
        assert DEFAULT_ROW_GROUP_ROWS % WRITER_VECTOR_ROWS == 0
        assert DEFAULT_ROW_GROUP_ROWS <= spatial_high
        assert DEFAULT_ROW_GROUP_ROWS + WRITER_VECTOR_ROWS > spatial_high

    @pytest.mark.parametrize(
        ("requested", "expected"),
        [
            (1, 2_048),  # below one vector: the writer's own minimum
            (2_048, 2_048),
            (3_000, 4_096),  # ceiling, exactly as the writer would
            (8_193, 10_240),  # the window where "nearest" rounded down to 8,192
            (9_000, 10_240),
            (9_215, 10_240),
            (10_000, 10_240),  # the band floor rounds up, so it stays in band
            (20_000, 20_480),
            (49_152, 49_152),
            (49_153, 49_152),  # the only window that snaps down: it would leave the band
            (50_000, 49_152),  # the band top rounds down, so it stays in band
            (50_001, 51_200),  # above the band, the writer's ceiling again
            (51_200, 51_200),
            (100_000, 100_352),
            (200_000, 200_704),
        ],
    )
    def test_alignment_snaps_to_a_whole_vector(self, requested, expected):
        assert align_to_writer_vector(requested) == expected

    def test_alignment_is_the_writers_own_rounding_outside_the_band_top(self):
        """Alignment equals the writer's rounding for every request except 49,153 to 50,000."""
        for requested in range(1, 210_001, 97):
            aligned = align_to_writer_vector(requested)
            if requested <= SPATIAL_BAND_TOP_ROWS < _writer_ceiling(requested):
                assert aligned == DEFAULT_ROW_GROUP_ROWS, requested
            else:
                assert aligned == _writer_ceiling(requested), requested

    def test_no_request_below_the_band_floor_is_rounded_down(self):
        """No request from 1 up to the band's 10,000-row floor is rounded down.
        Nearest-vector rounding would put a 9,000-row request at 8,192, under the floor.
        """
        spatial_low = SPATIAL_ROW_COUNT_RANGE[0]
        for requested in range(1, spatial_low + 1):
            aligned = align_to_writer_vector(requested)
            assert aligned >= requested, requested
            assert aligned == _writer_ceiling(requested), requested

        # The band floor is reached from below without ever dipping under it.
        assert align_to_writer_vector(8_193) == 10_240
        assert align_to_writer_vector(9_000) == 10_240
        assert align_to_writer_vector(9_215) == 10_240

    def test_a_request_is_only_ever_reduced_to_keep_it_inside_the_band(self):
        """gpio may write more rows than asked, but fewer only to stay in band."""
        for requested in range(1, 210_001, 89):
            aligned = align_to_writer_vector(requested)
            if aligned < requested:
                assert aligned == DEFAULT_ROW_GROUP_ROWS, requested
                assert requested <= SPATIAL_BAND_TOP_ROWS, requested

    def test_every_request_inside_the_spatial_band_stays_inside_it(self):
        """Every request inside the 10,000-50,000 band stays inside it."""
        spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE
        assert align_to_writer_vector(spatial_low) >= spatial_low
        assert align_to_writer_vector(spatial_high) <= spatial_high
        for requested in range(spatial_low, spatial_high + 1, 137):
            aligned = align_to_writer_vector(requested)
            assert spatial_low <= aligned <= spatial_high, requested

    def test_alignment_is_monotonic(self):
        """A bigger request may never produce a smaller row group."""
        previous = 0
        for requested in range(1, 120_001, 61):
            aligned = align_to_writer_vector(requested)
            assert aligned >= previous, requested
            previous = aligned

    def test_an_adjusted_explicit_request_is_announced(self, caplog):
        """Changing what the user typed must not be silent."""
        with caplog.at_level(logging.INFO, logger="geoparquet_io"):
            resolved = resolve_row_group_rows(50_000, None)

        assert resolved == 49_152
        assert "50,000" in caplog.text
        assert "49,152" in caplog.text

    def test_an_already_aligned_request_is_left_alone_and_silent(self, caplog):
        """No note when there is nothing to report."""
        with caplog.at_level(logging.INFO, logger="geoparquet_io"):
            resolved = resolve_row_group_rows(20_480, None)

        assert resolved == 20_480
        assert caplog.text == ""

    def test_the_default_needs_no_adjustment_note(self, caplog):
        with caplog.at_level(logging.INFO, logger="geoparquet_io"):
            resolved = resolve_row_group_rows(None, None)

        assert resolved == DEFAULT_ROW_GROUP_ROWS
        assert caplog.text == ""

    def test_sorted_output_lands_on_exactly_the_advertised_default(self, points_file, tmp_path):
        """No rounding left for the writer to do, so equality is exact."""
        output = tmp_path / "exact.parquet"
        result = CliRunner().invoke(cli, ["sort", "hilbert", points_file, str(output)])
        assert result.exit_code == 0, result.output
        assert max(_row_group_rows(output)) == DEFAULT_ROW_GROUP_ROWS

    def test_sorted_output_passes_the_optimization_row_group_factor(self, points_file, tmp_path):
        """``gpio check optimization`` must not fail gpio's own output."""
        from geoparquet_io.core.check_optimization import _check_row_group_size

        output = tmp_path / "scored.parquet"
        result = CliRunner().invoke(cli, ["sort", "hilbert", points_file, str(output)])
        assert result.exit_code == 0, result.output

        factor = _check_row_group_size(str(output))
        assert factor["passed"] is True, factor["detail"]

    # 50,000 is the request whose ceiling (51,200) would leave the band.
    @pytest.mark.parametrize("requested", [50_000])
    def test_an_explicit_in_band_request_is_written_in_band(self, requested, points_file, tmp_path):
        """The band has to hold for a value the user typed, not just for the default."""
        spatial_low, spatial_high = SPATIAL_ROW_COUNT_RANGE
        output = tmp_path / f"explicit_{requested}.parquet"
        result = CliRunner().invoke(
            cli,
            ["sort", "hilbert", points_file, str(output), "--row-group-size", str(requested)],
        )
        assert result.exit_code == 0, result.output
        assert spatial_low <= max(_row_group_rows(output)) <= spatial_high

    def test_a_below_floor_request_still_passes_the_optimization_factor(
        self, points_file, tmp_path
    ):
        """``--row-group-size 9000`` end to end: 10,240-row groups, and a pass."""
        from geoparquet_io.core.check_optimization import _check_row_group_size

        output = tmp_path / "below_floor.parquet"
        result = CliRunner().invoke(
            cli, ["sort", "hilbert", points_file, str(output), "--row-group-size", "9000"]
        )
        assert result.exit_code == 0, result.output
        assert max(_row_group_rows(output)) == 10_240
        assert _check_row_group_size(str(output))["passed"] is True

    @pytest.mark.parametrize("requested", [0, -5])
    def test_a_non_positive_request_is_rejected_rather_than_clamped(self, requested):
        """A garbage row count must not be quietly turned into one vector."""
        with pytest.raises(InvalidParameterError):
            resolve_row_group_rows(requested, None)

    @pytest.mark.parametrize("command", sorted(SORT_COMMANDS))
    def test_every_sort_subcommand_rejects_a_non_positive_request(
        self, command, points_file, tmp_path
    ):
        output = tmp_path / f"negative_{command}.parquet"
        result = CliRunner().invoke(
            cli,
            [
                "sort",
                command,
                points_file,
                str(output),
                *SORT_COMMANDS[command],
                "--row-group-size",
                "-5",
            ],
        )
        assert result.exit_code != 0
        assert not output.exists()
        assert "--row-group-size" in result.output
