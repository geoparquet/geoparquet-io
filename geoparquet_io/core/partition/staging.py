#!/usr/bin/env python3

"""Shared single-pass partitioning: one partitioned COPY, then a rewrite per partition."""

from __future__ import annotations

import os
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import cached_property
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.column_selection import unique_name
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.duckdb_metadata import (
    get_kv_metadata,
    get_schema_info,
    parse_geometry_logical_type,
)
from geoparquet_io.core.duckdb_utils import sql_path
from geoparquet_io.core.edges import logical_type_edges
from geoparquet_io.core.exceptions import PartitionError
from geoparquet_io.core.file_utils import get_first_parquet_file, output_is_kept, scratch_file
from geoparquet_io.core.geoarrow_encoding import native_wkb_type
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.memory_limits import scoped_write_memory_limit
from geoparquet_io.core.parquet_schema import root_schema_columns
from geoparquet_io.core.parquet_writer import WriteOptions
from geoparquet_io.core.remote import is_remote_url
from geoparquet_io.core.write_funnels import write_parquet_with_metadata

# DuckDB drops the PARTITION_BY column from the written files, so a dedicated alias
# lets callers keep or drop the *original* column.
PARTITION_ALIAS = "__gpio_part"


@dataclass(frozen=True)
class PartitionWriteOptions:
    """Per-partition write settings forwarded to ``write_parquet_with_metadata``.

    Set ``geoparquet_version`` (resolved) and ``input_file`` from the real input: staging lacks geo.
    """

    #: The resolved output version; it replaces ``write.geoparquet_version``
    #: (the request) in every partition write.
    geoparquet_version: str | None = None
    input_file: str | None = None
    #: The run's write options; ``None`` fields take the owners' defaults.
    write: WriteOptions = field(default_factory=WriteOptions)
    extra_kv_metadata: dict[str, str] | None = None

    @cached_property
    def _remote_schema(self) -> pa.Schema:
        assert self.input_file is not None
        source = get_first_parquet_file(self.input_file)
        if source is None:
            raise PartitionError(f"No Parquet file found for witness: {self.input_file}")
        metadata = get_kv_metadata(source)
        # The witness needs declarations, not data types for reading rows.
        # Keep CRS reference keys, but let Arrow regenerate its schema carrier.
        metadata.pop(b"ARROW:schema", None)
        fields = []
        for column in root_schema_columns(get_schema_info(source)):
            native = parse_geometry_logical_type(column.get("logical_type") or "")
            field_type = pa.binary()
            if native is not None:
                edges = logical_type_edges(native) if native["geo_type"] == "Geography" else None
                field_type = native_wkb_type(native.get("crs"), edges)
            fields.append(pa.field(column["name"], field_type))
        return pa.schema(fields, metadata=metadata)

    @contextmanager
    def write_kwargs(self):
        """Keep the cached remote declarations local for the duration of a write."""
        kwargs = {
            **self.write.funnel_kwargs(),
            "geoparquet_version": self.geoparquet_version,
            "input_file": self.input_file,
            "extra_kv_metadata": self.extra_kv_metadata,
        }
        if not is_remote_url(self.input_file):
            yield kwargs
            return
        with scratch_file() as witness:
            pq.write_metadata(self._remote_schema, witness)
            kwargs["input_file"] = witness
            yield kwargs


def make_partition_aliases(count: int, existing_columns) -> list[str]:
    """Return ``count`` PARTITION_BY alias names guaranteed not to collide.

    They must not match a real input column, which would make ``SELECT *, ...`` ambiguous.
    """
    existing = set(existing_columns)
    aliases: list[str] = []
    for i in range(count):
        base = PARTITION_ALIAS if count == 1 else f"{PARTITION_ALIAS}{i}"
        aliases.append(unique_name(base, [*existing, *aliases]))
    return aliases


def check_output_collision(seen_outputs: dict, output_filename: str, partition_value) -> None:
    """Raise if two distinct partition values map to one output file; records the mapping.

    Filename sanitization is lossy (``"a b"`` and ``"a_b"``), so writing both would lose rows.
    """
    prior = seen_outputs.get(output_filename)
    if prior is not None and str(prior) != str(partition_value):
        raise PartitionError(
            f"Partition values {prior!r} and {partition_value!r} both map to the same "
            f"output file {os.path.basename(output_filename)!r} after filename "
            f"sanitization. Rename or pre-process these values to avoid silent data loss."
        )
    seen_outputs[output_filename] = partition_value


def create_staging_dir(output_dir: str) -> str:
    """Create a unique staging directory as a *sibling* of ``output_dir``.

    Not a child: a recursive upload of ``output_dir`` must never include it if cleanup fails.
    """
    parent = os.path.dirname(os.path.abspath(output_dir))
    os.makedirs(parent, exist_ok=True)
    return tempfile.mkdtemp(prefix=".gpio_partition_staging_", dir=parent)


def run_partitioned_copy(con, select_sql, partition_cols, staging_dir, verbose, memory_limit=None):
    """Run a single DuckDB ``COPY ... PARTITION_BY`` into ``staging_dir``, reading the input once.

    The memory limit and ``threads = 1`` cover the COPY only and are restored for the caller.
    """
    part_cols = ", ".join(partition_cols)
    # Staging files are rewritten by finalize, so a fast codec is enough here.
    staging_codec = ", ".join(resolve_codec("SNAPPY", None, context="write").duckdb_copy_options())
    copy_sql = (
        f"COPY ({select_sql}) TO {sql_path(staging_dir)} "
        f"(FORMAT PARQUET, PARTITION_BY ({part_cols}), "
        # Not *.parquet: a killed run leaves these files where a recursive glob can find them.
        f"{staging_codec}, GEOPARQUET_VERSION 'NONE', OVERWRITE_OR_IGNORE, FILE_EXTENSION 'partial')"
    )
    # threads=1: one file per partition (and bounded memory); insertion order
    # is not needed for the split.
    pinned = {"threads": 1, "preserve_insertion_order": False}
    with scoped_write_memory_limit(con, memory_limit, verbose, pinned=pinned):
        if verbose:
            debug("Single-pass partition COPY (one scan of input):")
        con.execute(copy_sql)


def iter_staging_partitions(staging_dir):
    """Yield ``(values, partition_dir)`` for each leaf partition in staging.

    ``values`` holds one decoded value per PARTITION_BY level, from the ``alias=value`` directories.
    """

    def _walk(current_dir, prefix):
        entries = sorted(
            d
            for d in os.listdir(current_dir)
            if "=" in d and os.path.isdir(os.path.join(current_dir, d))
        )
        for entry in entries:
            _, _, enc_value = entry.partition("=")
            value = unquote(enc_value)
            child = os.path.join(current_dir, entry)
            sub = [
                d for d in os.listdir(child) if "=" in d and os.path.isdir(os.path.join(child, d))
            ]
            if sub:
                yield from _walk(child, [*prefix, value])
            else:
                yield [*prefix, value], child

    yield from _walk(staging_dir, [])


def finalize_partition_file(
    con,
    partition_dir,
    output_filename,
    metadata,
    overwrite,
    verbose,
    options: PartitionWriteOptions,
):
    """Rewrite one staging partition into its final file; False if skipped as already existing.

    ``metadata`` describes the whole input: the writer, not this function, invalidates its stats.
    """
    if output_is_kept(output_filename, overwrite):
        if verbose:
            debug(f"Output file {output_filename} already exists, skipping...")
        return False

    # hive_partitioning=false: DuckDB would otherwise detect ``__gpio_part=value/`` in the path
    # and add the dropped alias back as a data column.
    staging_glob = os.path.join(partition_dir, "*.partial")
    query = f"SELECT * FROM read_parquet({sql_path(staging_glob)}, hive_partitioning=false)"
    with options.write_kwargs() as write_kwargs:
        write_parquet_with_metadata(
            con,
            query,
            output_filename,
            original_metadata=metadata,
            invalidate_derived_stats=True,
            verbose=False,
            **write_kwargs,
        )
    if verbose:
        debug(f"Wrote {output_filename}")
    return True
