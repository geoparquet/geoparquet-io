"""Measure split Iceberg writes and local reads of a small spatial window.

From an environment with gpio and DuckDB 2.0.1 installed, run
`python -m scripts.benchmark_iceberg_order`. All files are temporary.
"""

from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import duckdb

from geoparquet_io.api import ops
from geoparquet_io.core.duckdb_utils import fetch_one, get_duckdb_connection, sql_path
from geoparquet_io.core.iceberg import require_iceberg_write_support
from geoparquet_io.core.memory_limits import scoped_write_memory_limit

# A 16 x 16 window inside a 1024 x 1024 grid. The binary fractions are exact,
# including points on the boundary of the query polygon.
WINDOW = "ST_MakeEnvelope(-123 + 320/1024., 37 + 480/1024., -123 + 335/1024., 37 + 495/1024.)"


def measure_read(table: Path):
    metadata = next((table / "metadata").glob("*.metadata.json"))
    # Each query gets an empty DuckDB file cache and its own I/O log.
    with get_duckdb_connection(isolated=True) as con:
        con.execute("LOAD iceberg")
        con.execute("CALL enable_logging('FileSystem')")
        ids = con.sql(f"""
            SELECT id FROM iceberg_scan({sql_path(metadata)})
            WHERE ST_Intersects(geometry, {WINDOW})
            ORDER BY id
        """).fetchall()
        files, data_bytes = fetch_one(
            con.execute("""
                SELECT count(DISTINCT path), sum(bytes)
                FROM duckdb_logs_parsed('FileSystem')
                WHERE op = 'READ' AND ends_with(path, '.parquet')
            """)
        )
    return ids, files, data_bytes


def benchmark(root: Path):
    source = root / "sorted.parquet"
    with get_duckdb_connection() as con:
        require_iceberg_write_support(con)
        with scoped_write_memory_limit(con, None, False):
            (threads,) = fetch_one(con.execute("SELECT current_setting('threads')"))
        con.execute(f"""
            COPY (
                SELECT y * 1024 + x AS id, md5(id::VARCHAR) AS payload,
                       ST_Point(-123 + x/1024., 37 + y/1024.) AS geometry
                FROM range(1024) xs(x) CROSS JOIN range(1024) ys(y)
                ORDER BY ST_Hilbert(x, y, ST_Extent(ST_MakeEnvelope(0, 0, 1024, 1024)))
            ) TO {sql_path(source)} (FORMAT PARQUET, ROW_GROUP_SIZE 8192)
        """)

    expected = [(y * 1024 + x,) for y in range(480, 496) for x in range(320, 336)]
    print(
        f"DuckDB {duckdb.__version__}, 1,048,576 Hilbert-sorted points, default writer threads: {threads}"
    )
    print("mode       write_s  files_read/total  parquet_bytes_read  matching_ids")
    for mode in ("default", "ordered"):
        table = root / mode
        start = perf_counter()
        ops.convert_to_iceberg(
            source, table, target_file_size_mb=8, row_group_size_mb=1, keep_order=mode == "ordered"
        )
        seconds = perf_counter() - start
        ids, files, data_bytes = measure_read(table)
        if ids != expected:
            raise ValueError(f"{mode}: query returned different feature IDs from the source window")
        total = len(list((table / "data").glob("*.parquet")))
        if not files or not data_bytes:
            raise RuntimeError(f"No Parquet read events recorded for {mode}")
        print(f"{mode:8} {seconds:8.2f} {files:6}/{total:<9} {data_bytes:17,} {len(ids):13}")


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        benchmark(Path(tmp))
