"""Shared constants for geoparquet-io."""

from geoparquet_io.core.column_selection import has_column
from geoparquet_io.core.common import add_computed_column
from geoparquet_io.core.duckdb_metadata import get_column_names, get_usable_column_names
from geoparquet_io.core.duckdb_utils import uses_aws_profile
from geoparquet_io.core.file_utils import atomic_write
from geoparquet_io.core.parquet_writer import WriteOptions

# Default column name for H3 cell IDs
DEFAULT_H3_COLUMN_NAME = "h3_cell"

# Default column name for A5 cell IDs
DEFAULT_A5_COLUMN_NAME = "a5_cell"

# Default column name for quadkey cells
DEFAULT_QUADKEY_COLUMN_NAME = "quadkey"

# Default resolution (zoom level) for quadkey generation
DEFAULT_QUADKEY_RESOLUTION = 13

# Default column name for S2 cell IDs
DEFAULT_S2_COLUMN_NAME = "s2_cell"

# Default S2 level (comparable to H3 resolution 9, ~1.2 km² cells)
DEFAULT_S2_LEVEL = 13

# Vecorel schema URLs
VECOREL_CORE_SCHEMA = "https://vecorel.org/specification/v0.1.0/schema.yaml"
VECOREL_ADMIN_SCHEMA = "https://vecorel.org/administrative-division-extension/v0.1.0/schema.yaml"
VECOREL_METRICS_SCHEMA = "https://vecorel.org/geometry-metrics-extension/v0.1.0/schema.yaml"


def build_collection_metadata(
    schema_urls: list[str],
    existing_metadata: dict | None = None,
    collection_id: str = "default",
) -> dict[str, str]:
    """Build the Vecorel ``collection`` key, merging schema URLs with the input file's own.

    Always includes the core schema URL. Pass the result as ``extra_kv_metadata``.
    """
    import json

    # Always include the vecorel core schema
    all_urls = [VECOREL_CORE_SCHEMA]
    for url in schema_urls:
        if url not in all_urls:
            all_urls.append(url)

    # Start from existing collection metadata if present
    collection_obj = {}
    if existing_metadata:
        raw = existing_metadata.get("collection") or existing_metadata.get(b"collection")
        if raw:
            try:
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8")
                collection_obj = json.loads(raw)
            except (json.JSONDecodeError, AttributeError):
                pass

    # Preserve existing collection ID if set
    if "collection" in collection_obj:
        collection_id = collection_obj["collection"]
    collection_obj["collection"] = collection_id

    # Merge schema URLs into the correct collection group
    existing_schemas = collection_obj.get("schemas", {})
    existing_urls = existing_schemas.get(collection_id, [])
    for url in all_urls:
        if url not in existing_urls:
            existing_urls.append(url)
    existing_schemas[collection_id] = existing_urls
    collection_obj["schemas"] = existing_schemas

    return {"collection": json.dumps(collection_obj)}


# Vecorel-required non-nullable columns
VECOREL_NON_NULLABLE = {"id", "geometry", "admin:country_code"}


@uses_aws_profile
def ensure_vecorel_columns(
    parquet_file: str,
    verbose: bool = False,
    write: WriteOptions | None = None,
) -> None:
    """Rewrite a file in place with Vecorel's id column, required columns and ms timestamps.

    ``write`` is the options ``parquet_file`` was written with: adding the id is a second write.
    """
    write = write or WriteOptions()
    # Add id column if missing, staged beside the file (file_utils.atomic_write)
    if not has_column(get_usable_column_names(parquet_file), "id"):
        with atomic_write(parquet_file) as staged:
            add_computed_column(
                parquet_file,
                staged,
                column_name="id",
                sql_expression="CAST(row_number() OVER () AS VARCHAR)",
                verbose=verbose,
                **write.funnel_kwargs(),
            )

    # Only mark columns non-nullable if they exist in the file. RAW path:
    # get_column_names escapes its own argument.
    columns = get_column_names(parquet_file)
    non_nullable = [c for c in VECOREL_NON_NULLABLE if c in columns]
    _fix_vecorel_schema(parquet_file, non_nullable, compression_level=write.compression_level)


def _fix_vecorel_schema(
    parquet_file: str, non_nullable_columns: list[str], compression_level: int | None = None
) -> None:
    """Set columns non-nullable and UTC timestamps to milliseconds, one row group at a time.

    Must import ``geoarrow.pyarrow``: without it pyarrow drops native geo types and their CRS.
    """
    import geoarrow.pyarrow  # noqa: F401  -- registers the extension types; see above
    import pyarrow as pa
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(parquet_file)
    schema = pf.schema_arrow

    # The footer lists leaf columns, so a struct shifts them past the schema's own positions.
    leaves = {pf.schema.column(i).path: i for i in range(len(pf.schema))}
    # Check nullability per-column using row-group-level statistics to avoid
    # loading the full file. Fall back to scanning only if stats are missing.
    safe_non_nullable = set()
    for col_name in non_nullable_columns:
        if col_name not in schema.names or not schema.field(col_name).nullable:
            continue
        col_idx = leaves.get(col_name)
        has_nulls = False
        stats_available = col_idx is not None
        for rg_idx in range(pf.metadata.num_row_groups) if stats_available else ():
            rg_col_meta = pf.metadata.row_group(rg_idx).column(col_idx)
            if not rg_col_meta.is_stats_set or rg_col_meta.statistics is None:
                stats_available = False
                break
            if rg_col_meta.statistics.null_count > 0:
                has_nulls = True
                break
        if not stats_available:
            batches = pf.iter_batches(columns=[col_name])
            has_nulls = any(batch.column(0).null_count for batch in batches)
        if not has_nulls:
            safe_non_nullable.add(col_name)

    needs_fix = False
    new_fields = []
    for field in schema:
        new_field = field
        if field.name in safe_non_nullable and field.nullable:
            new_field = new_field.with_nullable(False)
            needs_fix = True
        if (
            pa.types.is_timestamp(field.type)
            and field.type.tz is not None
            and field.type.unit != "ms"
        ):
            new_field = new_field.with_type(pa.timestamp("ms", tz=field.type.tz))
            needs_fix = True
        new_fields.append(new_field)

    if not needs_fix:
        pf.close()
        return

    new_schema = pa.schema(new_fields, metadata=schema.metadata)

    from geoparquet_io.core.compression import codec_from_footer
    from geoparquet_io.core.write_funnels import open_parquet_writer

    # Keep the file's codec. Parquet records no level, so resolve one through the owner:
    # if omitted, pyarrow uses ZSTD level 1. A file with no rows records no codec to keep.
    if pf.num_row_groups:
        codec = codec_from_footer(pf.metadata.row_group(0).column(0).compression, compression_level)
    else:
        codec = codec_from_footer(None, None)

    try:
        with atomic_write(parquet_file) as staged:
            # The funnel's writer keeps the geometry out of the dictionary. The geo block and the
            # geoarrow extension types name the geometry columns.
            with open_parquet_writer(staged, new_schema, codec.pyarrow_kwargs()) as writer:
                for rg_idx in range(pf.metadata.num_row_groups):
                    rg_table = pf.read_row_group(rg_idx)
                    rg_table = rg_table.cast(new_schema)
                    writer.write_table(rg_table, row_group_size=max(rg_table.num_rows, 1))
            # Release the read handle before the staged file replaces the
            # source: Windows refuses to replace a file that is still open.
            pf.close()
    finally:
        pf.close()
