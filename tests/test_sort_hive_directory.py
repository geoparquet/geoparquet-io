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


# One test, not a parametrized grid: the fast suite's collected-count budget
# (tests/suite_budget.toml) only goes down.
_SORTS = [
    ["hilbert"],
    ["str"],
    ["quadkey"],
    ["column", "id"],
    ["column", "id", "--allow-schema-diff"],
]


def test_single_file_under_a_hive_directory_keeps_its_own_columns(tmp_path):
    runs = [
        ("sort", *command, value)
        for command in _SORTS
        for value in ("12", "03")  # BIGINT-looking and leading-zero VARCHAR names
    ] + [("add", "quadkey", "12"), ("add", "h3", "12")]
    for i, (group, sub, *rest) in enumerate(runs):
        *options, value = rest
        src = tmp_path / str(i) / f"quadkey_prefix={value}" / "part.parquet"
        _write(src)
        dst = tmp_path / str(i) / "out.parquet"
        args = [group, sub, str(src), str(dst)]
        if options and options[0] == "id":  # sort column takes the column after the paths
            args.append(options.pop(0))
        result = CliRunner().invoke(cli, [*args, *options])
        assert result.exit_code == 0, (args, result.output)
        names = pq.read_schema(dst).names
        assert "quadkey_prefix" not in names, f"{args}: hive key leaked into {names}"
        assert {"id", "geometry"} <= set(names), (args, names)
