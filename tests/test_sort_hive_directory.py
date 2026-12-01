"""A single file under a ``key=value`` directory is one file, not a hive partition.

DuckDB auto-detects hive partitioning from a path. Reading a single file at
``.../quadkey_prefix=12/part.parquet`` without ``hive_partitioning=false`` adds a
``quadkey_prefix`` column whose type is inferred from that one directory name:
``12`` becomes BIGINT while ``03`` stays VARCHAR. A sort rewrote that column into
its output, so the partitions of one dataset disagreed on its type and anything
reading them together (``stac-geoparquet``, ``union_by_name``) failed.
"""

import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli

_POINT = bytes.fromhex("0101000000000000000000F03F0000000000000040")  # POINT(1 2)


def _write(path):
    path.parent.mkdir(parents=True)
    table = pa.table({"id": ["a", "b"], "geometry": [_POINT, _POINT]}).replace_schema_metadata(
        {
            b"geo": json.dumps(
                {
                    "version": "1.1.0",
                    "primary_column": "geometry",
                    "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
                }
            ).encode()
        }
    )
    pq.write_table(table, path)


@pytest.mark.parametrize(
    "command",
    [["hilbert"], ["str"], ["quadkey"], ["column", "id"], ["column", "id", "--allow-schema-diff"]],
    ids=["hilbert", "str", "quadkey", "column", "column-allow-schema-diff"],
)
@pytest.mark.parametrize("value", ["12", "03"])
def test_sort_keeps_the_file_columns_under_a_hive_directory(tmp_path, command, value):
    src = tmp_path / f"quadkey_prefix={value}" / "part.parquet"
    _write(src)
    dst = tmp_path / "out.parquet"
    args = ["sort", command[0], str(src), str(dst), *command[1:]]
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    names = pq.read_schema(dst).names
    assert "quadkey_prefix" not in names, f"hive key from the path leaked into {names}"
    assert {"id", "geometry"} <= set(names)


@pytest.mark.parametrize("command", [["add", "quadkey"], ["add", "h3"]], ids=["quadkey", "h3"])
def test_add_index_keeps_the_file_columns_under_a_hive_directory(tmp_path, command):
    src = tmp_path / "quadkey_prefix=12" / "part.parquet"
    _write(src)
    dst = tmp_path / "out.parquet"
    result = CliRunner().invoke(cli, [*command, str(src), str(dst)])
    assert result.exit_code == 0, result.output
    assert "quadkey_prefix" not in pq.read_schema(dst).names
