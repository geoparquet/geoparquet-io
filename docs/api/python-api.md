# Python API

gpio provides a fluent Python API for GeoParquet transformations. This API offers the best performance by keeping data in memory as Arrow tables, avoiding file I/O entirely.

`geoparquet_io.cli` is the CLI package. Code that previously imported the Click
group with `from geoparquet_io import cli` must now import it from its owner:

=== "CLI"

    ```bash
    gpio --help
    ```

=== "Python"

    ```python
    from geoparquet_io.cli.main import cli

    cli(["--help"], standalone_mode=False)
    ```


## Installation

=== "CLI"

    ```bash
    uv tool install geoparquet-io
    ```

=== "Python"

    ```bash
    uv add geoparquet-io
    ```

## Type Checking

The package ships a `py.typed` marker, so mypy and other type checkers read
gpio's own annotations instead of treating every name as `Any`. `Table`, the
`ops` functions and the `check_*` functions are type-checked in CI, and the
types travel into your code. This one has no CLI counterpart — the CLI's
contract is its `--help` — so there is a single example:

```python
import geoparquet_io as gpio
from geoparquet_io import Table, WriteOptions

def tidy(src: str, dst: str) -> str:
    table: Table = gpio.read(src)
    rows: int = table.num_rows
    table.add_bbox().sort_hilbert().write(dst, WriteOptions(compression="zstd"))
    return f"{rows} rows, {gpio.check_all(dst).verdict()}"
```

Every path argument accepts `pathlib.Path` as well as `str` — `read()`,
`write()` and the `ops` functions declare `str | Path`, the `check_*`
functions `str | os.PathLike[str]`. Two things still widen to `Any`: pyarrow ships no
type stubs, so a `pa.Table` in or out of the `ops` functions is untyped, and
the modules under `geoparquet_io.core` are not yet annotated throughout.

## One Name Per Operation

A `Table` method and its `ops` function carry the same name, so an operation is
spelled once whichever door you come in by
([#1436](https://github.com/geoparquet/geoparquet-io/issues/1436)). Two were
spelled twice, and the old names are deprecated: they still work and still do
the same thing, warn once per process, and will be removed in the next minor
release. This one has no CLI counterpart — no command name changed — so there
is a single table:

| Deprecated | Use instead |
|---|---|
| `ops.read_bigquery(...)`, `gpio.read_bigquery(...)` | `ops.from_bigquery(...)`, `gpio.from_bigquery(...)` — beside `from_arcgis`, `from_carto`, `from_wfs` and `Table.from_bigquery` |
| `Table.overview(level)` | `Table.create_overviews(level)` — the name its `ops` twin already had |

`Table.create_overviews` rolls the table up to the one level it can hold in
memory; `ops.create_overviews` writes one GeoParquet sibling per coarser level.
Same command, two shapes, one name.

## Quick Start

```python
import geoparquet_io as gpio

# Read, transform, and write in a fluent chain
gpio.read('input.parquet') \
    .add_bbox() \
    .add_quadkey(resolution=12) \
    .sort_hilbert() \
    .write('output.parquet')
```

## Reading Data

Use `gpio.read()` to load a GeoParquet file:

```python
import geoparquet_io as gpio

# Read a file
table = gpio.read('places.parquet')

# Access properties
print(f"Rows: {table.num_rows}")
print(f"Columns: {table.column_names}")
print(f"Geometry column: {table.geometry_column}")
```

### S3-Compatible Storage

Read from MinIO, Cloudflare R2, source.coop, and other S3-compatible services:

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Read from source.coop
    table = gpio.read_partition(
        's3://bucket/data/*.parquet',
        remote=gpio.RemoteOptions(s3_endpoint='data.source.coop'),
    )

    # Read from MinIO (no SSL)
    table = gpio.read_partition(
        's3://bucket/data/',
        remote=gpio.RemoteOptions(
            s3_endpoint='minio.local:9000',
            s3_use_ssl=False,
            profile='minio-dev',
        ),
    )

    # Environment variables also work
    import os
    os.environ['AWS_ENDPOINT_URL'] = 'https://data.source.coop'
    table = gpio.read_partition('s3://bucket/data/')
    ```

=== "CLI"

    ```bash
    # Read from source.coop
    gpio inspect summary s3://bucket/data/*.parquet \
      --s3-endpoint data.source.coop

    # Read from MinIO (no SSL)
    gpio inspect summary s3://bucket/data/ \
      --s3-endpoint minio.local:9000 \
      --s3-no-ssl \
      --aws-profile minio-dev

    # Environment variables also work
    export AWS_ENDPOINT_URL=https://data.source.coop
    gpio inspect summary s3://bucket/data/
    ```

For uploads to S3-compatible storage:

=== "Python"

    ```python
    table.upload(
        's3://bucket/output.parquet',
        s3_endpoint='minio.local:9000',
        s3_use_ssl=False
    )
    ```

=== "CLI"

    ```bash
    gpio publish upload local.parquet s3://bucket/output.parquet \
      --s3-endpoint minio.local:9000 \
      --s3-no-ssl
    ```

### Reading from BigQuery

Use `Table.from_bigquery()` to read directly from BigQuery tables. The `table_id` parameter accepts fully-qualified `"project.dataset.table"` format or `"dataset.table"` when a separate `project` argument is provided (or when using your default gcloud project). When using `bbox`, provide coordinates as `"minx,miny,maxx,maxy"` representing longitude,latitude in EPSG:4326 degrees (e.g., `"-122.52,37.70,-122.35,37.82"`).

```python
import geoparquet_io as gpio

# Basic read
table = gpio.Table.from_bigquery('myproject.geodata.buildings')

# With filtering
table = gpio.Table.from_bigquery(
    'myproject.geodata.buildings',
    where="area_sqm > 1000",
    columns=['id', 'name', 'geography'],
    limit=10000
)

# With spatial filtering (bbox)
table = gpio.Table.from_bigquery(
    'myproject.geodata.buildings',
    bbox="-122.52,37.70,-122.35,37.82"
)

# With explicit credentials
table = gpio.Table.from_bigquery(
    'myproject.geodata.buildings',
    credentials_file='/path/to/service-account.json'
)

# Chain with other operations
gpio.Table.from_bigquery('myproject.geodata.buildings', limit=10000) \
    .add_bbox() \
    .sort_hilbert() \
    .write('output.parquet')
```

**Bbox filtering modes:**

When using `bbox`, control where filtering happens with `bbox_mode`:

```python
# Server-side filtering (best for large tables)
table = gpio.Table.from_bigquery(
    'myproject.geodata.global_buildings',
    bbox="-122.52,37.70,-122.35,37.82",
    bbox_mode="server"
)

# Local filtering (best for small tables)
table = gpio.Table.from_bigquery(
    'myproject.geodata.city_parks',
    bbox="-122.52,37.70,-122.35,37.82",
    bbox_mode="local"
)

# Custom threshold for auto mode (default: 500000)
table = gpio.Table.from_bigquery(
    'myproject.geodata.buildings',
    bbox="-122.52,37.70,-122.35,37.82",
    bbox_threshold=100000  # Use server for tables > 100K rows
)
```

See the [Extract Guide](../guide/extract.md#bbox-filtering-mode-server-vs-local) for detailed tradeoff analysis.

**Running your own SQL:**

`where` can only add a predicate to `SELECT * FROM <table>`. Pass `sql`
instead when the question needs more than that -- a window function, a join,
a `GROUP BY`. It replaces `table_id` as the source and runs as a BigQuery
query job:

```python
table = gpio.Table.from_bigquery(
    sql="""
        SELECT * EXCEPT(rn) FROM (
          SELECT *, ROW_NUMBER() OVER (
            PARTITION BY item_id ORDER BY version DESC) AS rn
          FROM `myproject.geodata.items`
          WHERE acquired_at >= TIMESTAMP('2025-09-01')
        ) WHERE rn = 1
    """,
    project='myproject',
    geography_column='geometry',
)
```

`project` is required with `sql`, because the query job has to be billed
somewhere and there is no `table_id` to take a project from. `sql` is
mutually exclusive with every argument that shapes the query -- `columns`,
`exclude_columns`, `where`, `bbox`, `bbox_mode`, `bbox_threshold`, `limit` --
since the statement already says all of that. The arguments that shape the
output (`geography_column`, `geometry_format`, `edges`, `repair_geometry`)
still apply. The same `sql=` argument is on `ops.from_bigquery()`.

!!! warning "Filter inside the statement"
    A query job materializes its whole result before anything is read, so an
    unfiltered `SELECT *` over a large relation fails with "Response too
    large to return" rather than returning slowly.

!!! note "BigQuery views"
    A view, materialized view or external table is read through a BigQuery
    query job instead of the Storage Read API, detected and retried
    automatically. The job is billed by bytes scanned; the selected columns,
    `where`, `bbox` and `limit` are pushed into it, and on a view `where` runs
    as GoogleSQL (bare column names, plain single-quoted strings, no comments).

!!! warning "BigQuery Limitations"
    - BIGNUMERIC columns are not supported

### Reading from ArcGIS Feature Services

Use `gpio.extract_arcgis()` to download features from ArcGIS REST Feature Services. Server-side filtering is applied for efficient data transfer.

```python
import geoparquet_io as gpio

# Basic read from public service
table = gpio.extract_arcgis(
    'https://services.arcgis.com/.../FeatureServer/0'
)

# With server-side filtering
table = gpio.extract_arcgis(
    'https://services.arcgis.com/.../FeatureServer/0',
    where="STATE_NAME = 'California'",
    bbox=(-122.5, 37.5, -122.0, 38.0),
    include_cols='NAME,POPULATION,STATE_NAME',
    limit=10000
)

# With authentication
table = gpio.extract_arcgis(
    'https://services.arcgis.com/.../FeatureServer/0',
    token='your_arcgis_token'
)

# With username/password authentication
table = gpio.extract_arcgis(
    'https://services.arcgis.com/.../FeatureServer/0',
    username='myuser',
    password='mypassword'
)

# Chain with other operations
gpio.extract_arcgis(
    'https://services.arcgis.com/.../FeatureServer/0',
    limit=10000
).add_bbox().sort_hilbert().write('output.parquet')
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `service_url` | str | ArcGIS Feature Service URL with layer ID |
| `token` | str | Direct authentication token |
| `token_file` | str | Path to file containing token |
| `username` | str | ArcGIS Online/Enterprise username |
| `password` | str | ArcGIS password (requires username) |
| `portal_url` | str | Enterprise portal URL for token generation |
| `where` | str | SQL WHERE clause (default: "1=1" = all) |
| `bbox` | tuple | Bounding box filter (xmin, ymin, xmax, ymax) in WGS84 |
| `include_cols` | str | Comma-separated columns to include |
| `exclude_cols` | str | Comma-separated columns to exclude |
| `limit` | int | Maximum number of features |
| `batch_size` | int | Features per request (default: server's `maxRecordCount`, capped at 2000); lower it for layers the server cannot serialize a full page of |
| `max_workers` | int | Number of parallel fetch workers (default: 1) |
| `output_crs` | str | Output CRS (e.g. `EPSG:25830`) or `native`; default reprojects to WGS84 |
| `max_allowable_offset` | float | Server-side geometry generalization tolerance in output CRS units |
| `timeout` | float | Per-request HTTP timeout in seconds (default: 60); increase for slow, heavy-geometry layers |

!!! note "No automatic Hilbert sorting"
    Unlike the CLI `gpio extract arcgis` command, the Python API does NOT apply Hilbert sorting by default. Chain `.sort_hilbert()` explicitly if you want spatial ordering.

### Reading from WFS Services

Use `Table.from_wfs()` to read from OGC Web Feature Services. WFS is widely used by government agencies and organizations for publishing geospatial data.

#### Table.from_wfs()

Create a Table from a WFS layer:

```python
from geoparquet_io.api import Table

table = Table.from_wfs(
    'https://geo.example.com/wfs',
    'cities',
    version='auto',       # WFS version (auto, 2.0.0, 1.1.0, 1.0.0)
    bbox=(-122.5, 37.5, -122.0, 38.0),  # Optional filter
    limit=1000,           # Max features
    max_workers=2,        # Parallel requests
    axis_order='auto',    # Bbox axis order (auto, xy, latlon)
)
```

#### ops.from_wfs()

Functional API returning PyArrow Table:

```python
from geoparquet_io.api import ops

table = ops.from_wfs('https://geo.example.com/wfs', 'cities', limit=100)
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `service_url` | str | WFS service URL |
| `typename` | str | Layer name to extract |
| `version` | str | WFS version: `auto` (default), `2.0.0`, `1.1.0`, `1.0.0`. Auto tries 2.0.0 first. |
| `bbox` | tuple | Bounding box filter (xmin, ymin, xmax, ymax), x,y, in the CRS requested from the layer (`output_crs`, else EPSG:4326, else the layer's default CRS). Not reprojected. When it looks like lon/lat on a projected layer, or matches nothing, a warning prints the box reprojected into the layer CRS as a hint. |
| `limit` | int | Maximum number of features |
| `max_workers` | int | Number of parallel fetch workers (default: 1) |
| `page_size` | int | Features per WFS request page (default: 100000) |
| `axis_order` | str | Bbox axis order: `auto` (default), `xy`, `latlon`. Pass the bbox x,y. `auto` picks the form from the layer CRS (CRS84 for lon/lat, lat,lon with the EPSG URN for other lat,lon CRSs). `xy` always sends x,y with the short `EPSG:<code>` label (CRS84 for lon/lat). `latlon` also sends a lon/lat bbox lat,lon. Ignored on WFS 1.0.0. |
| `auto_tile` | bool | Auto-subdivide bbox when server caps response (default: True) |
| `sort_by` | str | Attribute to order pages by. Name a unique one if a download fails on repeated features (default: the first attribute) |
| `strict_crs` | bool | Fail when the server returns a different CRS than requested (default: False, warns and uses the server's actual CRS instead). gpio trusts the CRS the server declares in its GeoJSON response and never guesses from coordinates. |

!!! note "No automatic Hilbert sorting"
    Like other Python API extraction methods, `from_wfs()` does NOT apply Hilbert sorting by default. Chain `.sort_hilbert()` explicitly if needed.

#### ops.aggregate_a5()

Functional API for A5 grid aggregation. Returns a PyArrow Table.

```python
from geoparquet_io.api import ops
import pyarrow.parquet as pq

table = pq.read_table('fields.parquet')
result = ops.aggregate_a5(
    table,
    resolution=8,
    metric="sum:area_ha,avg:yield",
    breakdown="crop_type",
)
```

`metric` also takes `pct_cell:<column>`, where `<column>` holds each feature's
area in m². It writes `pct_<column>` — the percent of the cell's own area that
column adds up to — plus the `sum_<column>` an overview rollup recomputes it
from. A5 cells are equal-area per resolution and H3 cells are measured
individually; admin regions have no cell area, so `ops.aggregate_admin()`
refuses it. See
[Percent of the cell covered](../guide/process-aggregate.md#percent-of-the-cell-covered-pct_cell).

#### ops.aggregate_h3()

Functional API for H3 grid aggregation (resolution 0–15). Returns a PyArrow Table.

```python
from geoparquet_io.api import ops
import pyarrow.parquet as pq

table = pq.read_table('fields.parquet')
result = ops.aggregate_h3(
    table,
    resolution=8,
    metric="sum:area_ha",
    breakdown="crop_type",
)
```

#### ops.aggregate_admin()

Functional API for admin region aggregation. Returns a PyArrow Table.

```python
from geoparquet_io.api import ops
import pyarrow.parquet as pq

table = pq.read_table('fields.parquet')
result = ops.aggregate_admin(table, level="country", metric="sum:area_ha")
```

#### ops.from_wfs_layers()

Extract multiple WFS layers in parallel to a directory:

```python
from geoparquet_io.api import ops

results = ops.from_wfs_layers(
    'https://geo.example.com/wfs',
    ['cities', 'roads', 'buildings'],
    './output/',
    parallel_layers=3,
    max_workers=2
)
# Returns: {'cities': Path('output/cities.parquet'), ...}
```

**Parameters:**

| Parameter | Type | Description |
|-----------|------|-------------|
| `service_url` | str | WFS service URL |
| `typenames` | list[str] | Layer names to extract |
| `output_dir` | str \| Path | Output directory for parquet files |
| `parallel_layers` | int | Concurrent layer extraction (default: 1) |
| `max_workers` | int | Parallel fetch workers per layer (default: 1) |
| `page_size` | int | Features per page (default: 100000) |
| `auto_tile` | bool | Auto-subdivide bbox when server caps (default: True) |
| `sort_by` | str | Attribute to order pages by. Name a unique one if a download fails on repeated features (default: the first attribute) |

## Table Class

The `Table` class wraps a PyArrow Table and provides chainable transformation methods.

### Properties

| Property | Description |
|----------|-------------|
| `num_rows` | Number of rows in the table |
| `column_names` | List of column names |
| `geometry_column` | Name of the geometry column |
| `crs` | CRS as PROJJSON dict or string (None = OGC:CRS84 default) |
| `bounds` | Bounding box tuple (xmin, ymin, xmax, ymax) |
| `schema` | PyArrow Schema object |
| `geoparquet_version` | The version the file declares, verbatim (e.g., `"1.0.0"`), or `None` |
| `source_path` | The file `gpio.read()` opened (absolute), or `None` for an in-memory, projected or transformed table |

!!! warning "Breaking change after 1.5.0: checks measure the file you read"
    `geoparquet_version` used to return the version `write()` would stamp
    (`'1.1'` for any 1.x file); it now returns what the file declares
    (`'1.0.0'`), the same fact `gpio inspect summary` reports. If you passed it
    back into `write(geoparquet_version=...)`, pass nothing: `write()` resolves
    the auto version itself. `check_*()` and `validate()` now measure the file
    `gpio.read()` opened instead of a re-write of it, so a verdict that passed
    on a poorly laid-out file now fails, as it did on the command line.

```python
table = gpio.read('data.parquet')

# Get CRS
print(table.crs)  # e.g., {'id': {'authority': 'EPSG', 'code': 4326}, ...}

# Get bounds
print(table.bounds)  # e.g., (-122.5, 37.5, -122.0, 38.0)

# Get schema
for field in table.schema:
    print(f"{field.name}: {field.type}")
```

### Methods

#### `info(verbose=True)`

Print or return summary information about the table.

```python
# Print formatted summary
table.info()
# Table: 766 rows, 6 columns
# Geometry: geometry
# CRS: EPSG:4326
# Bounds: [-122.500000, 37.500000, -122.000000, 38.000000]
# GeoParquet: 1.1

# Get as dictionary
info_dict = table.info(verbose=False)
print(info_dict['rows'])  # 766
print(info_dict['crs'])   # None or CRS dict
```

#### `head(n=10)` / `tail(n=10)`

Get the first or last N rows. When `n` is at least `num_rows` there is nothing
to drop, so the same Table is returned (`table.head(table.num_rows) is table`):
it keeps its `source_path`, and its checks still measure the file.

```python
# First 10 rows (default)
first_rows = table.head()

# First 50 rows
first_50 = table.head(50)

# Last 10 rows (default)
last_rows = table.tail()

# Last 5 rows
last_5 = table.tail(5)

# Chain with other operations
preview = table.head(100).add_bbox()
```

#### `stats()`

Calculate column statistics.

```python
stats = table.stats()

# Access stats for a column
print(stats['population']['min'])     # Minimum value
print(stats['population']['max'])     # Maximum value
print(stats['population']['nulls'])   # Null count
print(stats['population']['unique'])  # Approximate unique count

# Geometry columns have only null counts
print(stats['geometry']['nulls'])
```

#### `metadata(include_parquet_metadata=False)`

Get GeoParquet and schema metadata.

```python
meta = table.metadata()

# Access metadata
print(meta['geoparquet_version'])  # e.g., '1.1.0'
print(meta['geometry_column'])     # e.g., 'geometry'
print(meta['crs'])                 # CRS dict or None
print(meta['bounds'])              # (xmin, ymin, xmax, ymax)
print(meta['columns'])             # List of column info dicts

# Full geo metadata from 'geo' key
geo_meta = meta.get('geo_metadata', {})

# Include raw Parquet schema metadata
full_meta = table.metadata(include_parquet_metadata=True)
```

#### `to_geojson(output_path=None, precision=7, write_bbox=False, id_field=None)`

Convert to GeoJSON.

An exported geometry column declaring spherical or ellipsoidal edges raises
`GeoParquetError` before output is created or overwritten. This includes
point-only and empty inputs with that declaration. The same restriction applies
to `Table.write('output.geojson')`, `ops.convert_to_geojson()`,
`gpio convert geojson` and `gpio pmtiles`. Keeping non-planar data in GeoParquet
preserves its meaning. A geodesic-aware tool must densify and cut it into a
planar representation before GeoJSON export. Disabling geometry repair does not
make that conversion safe.

```python
# Write to file
table.to_geojson('output.geojson')

# With options
table.to_geojson('output.geojson', precision=5, write_bbox=True)

# Get as string (no file output)
geojson_str = table.to_geojson()
```

#### `add_bbox(column_name='bbox')`

Add a bounding box struct column computed from geometry.

```python
table = gpio.read('input.parquet').add_bbox()
# or with custom name
table = gpio.read('input.parquet').add_bbox(column_name='bounds')
```

<!-- &#100; stands for the d of id= so Zensical keeps the TOC entry whole (#1329). -->

#### <code>add_quadkey(column_name='quadkey', resolution=13, use_centroi&#100;=False)</code>

Add a quadkey column based on geometry location.

```python
# Default resolution (13)
table = gpio.read('input.parquet').add_quadkey()

# Custom resolution
table = gpio.read('input.parquet').add_quadkey(resolution=10)

# Force centroid calculation even if bbox exists
table = gpio.read('input.parquet').add_quadkey(use_centroid=True)
```

#### `add_h3(column_name='h3_cell', resolution=9)`

Add an H3 hexagonal cell column based on geometry location.

```python
# Default resolution (9, ~100m cells)
table = gpio.read('input.parquet').add_h3()

# Lower resolution for larger cells
table = gpio.read('input.parquet').add_h3(resolution=6)

# Custom column name
table = gpio.read('input.parquet').add_h3(column_name='hex_id', resolution=8)
```

#### `add_s2(column_name='s2_cell', level=13)`

Add an S2 spherical cell column based on geometry location.

```python
# Default level (13, ~1.2 km² cells)
table = gpio.read('input.parquet').add_s2()

# Lower level for larger cells
table = gpio.read('input.parquet').add_s2(level=10)

# Custom column name
table = gpio.read('input.parquet').add_s2(column_name='s2_index', level=15)
```

#### `add_a5(column_name='a5_cell', resolution=15)`

Add an A5 cell column based on geometry location.

```python
# Default resolution (15)
table = gpio.read('input.parquet').add_a5()

# Lower resolution for larger cells
table = gpio.read('input.parquet').add_a5(resolution=10)

# Custom column name
table = gpio.read('input.parquet').add_a5(column_name='a5_index', resolution=12)
```

#### `add_geometry_metrics(vecorel=True)`

Add geodesic area (m²) and perimeter (m) columns using WGS84 spheroid calculations.

```python
# Add metrics with Vecorel metadata (default)
table = gpio.read('input.parquet').add_geometry_metrics()

# Without Vecorel metadata
table = gpio.read('input.parquet').add_geometry_metrics(vecorel=False)
```

Adds `metrics:area` and `metrics:perimeter` columns. With `vecorel=True` (default), also writes Vecorel schema metadata and ensures `id`/`geometry` are present and non-nullable.

#### `add_admin_divisions(dataset='gaul', levels=None, vecorel=False, prefix=None)`

Add administrative division columns via spatial join with remote boundary datasets.
Defaults match the CLI (`gpio add admin-divisions`).

```python
# Every level the dataset provides -- GAUL continent, country, department
table = gpio.read('input.parquet').add_admin_divisions()

# A single level from the default GAUL dataset
table = gpio.read('input.parquet').add_admin_divisions(levels=['country'])

# Overture dataset with multiple levels
table = gpio.read('input.parquet').add_admin_divisions(
    dataset='overture',
    levels=['country', 'region']
)

# Vecorel-compliant output (forces Overture with country,region)
table = gpio.read('input.parquet').add_admin_divisions(vecorel=True)
```

**Parameters:**

- `dataset` (str): Boundaries dataset — `"gaul"` (default) or `"overture"`, or a custom URL
- `levels` (list[str] | None): Levels to add. `None` adds every level the dataset
  provides — `["continent", "country", "department"]` for GAUL,
  `["country", "region"]` for Overture — matching the CLI with no `--levels`
- `vecorel` (bool): Emit Vecorel-compliant columns; forces Overture with country,region
- `prefix` (str | None): Column name prefix, as with the CLI's `--prefix`. `None` uses the
  dataset's own name, so columns are `gaul_country` under the default dataset and
  `overture_country` under Overture. Pass `prefix='overture'` to keep the pre-1.4 names

#### `add_kdtree(column_name='kdtree_cell', iterations=None, sample_size=100000, *, auto=False, target_rows=120000)`

Add a KD-tree cell column for data-adaptive spatial partitioning.

Name an `iterations` count, or pass `auto=True` to size the tree from the row
count the way `gpio add kdtree` does. A call that gives neither -- or both --
raises `InvalidParameterError`.

```python
# Auto: sized from the row count, targeting ~120k rows per cell
table = gpio.read('input.parquet').add_kdtree(auto=True)

# Auto with a different target
table = gpio.read('input.parquet').add_kdtree(auto=True, target_rows=50000)

# An explicit count
table = gpio.read('input.parquet').add_kdtree(iterations=6)  # 64 partitions

# More partitions with larger sample
table = gpio.read('input.parquet').add_kdtree(iterations=12, sample_size=500000)
```

#### `sort_hilbert()`

Reorder rows using Hilbert curve ordering for better spatial locality.

```python
table = gpio.read('input.parquet').sort_hilbert()
```

#### `sort_str(tile_size=49152)`

Reorder rows with Sort-Tile-Recursive packing: X strips, each sorted on Y with
alternating direction. `tile_size` only selects the number of strips, as
`ceil(sqrt(num_rows / tile_size))`, so set it to roughly the rows you intend to
put in a row group and expect a coarse response - see
[the sort guide](../guide/sort.md#what-row-group-size-does-here).

```python
table = gpio.read('input.parquet').sort_str(tile_size=49152)
table.write('output.parquet', row_group_rows=49152)
```

#### `sort_column(column_name, descending=False)`

Sort rows by a specified column.

```python
# Sort by name ascending
table = gpio.read('input.parquet').sort_column('name')

# Sort by population descending
table = gpio.read('input.parquet').sort_column('population', descending=True)
```

<!-- &#100; stands for the d of id= so Zensical keeps the TOC entry whole (#1329). -->

#### <code>sort_quadkey(column_name='quadkey', resolution=13, use_centroi&#100;=False, remove_column=False)</code>

Sort rows by quadkey for spatial locality. If no quadkey column exists, one is added automatically.

```python
# Sort by quadkey (auto-adds column if needed)
table = gpio.read('input.parquet').sort_quadkey()

# Sort and remove the quadkey column afterward
table = gpio.read('input.parquet').sort_quadkey(remove_column=True)

# Use existing quadkey column
table = gpio.read('input.parquet').sort_quadkey(column_name='my_quadkey')
```

#### `reproject(target_crs='EPSG:4326', source_crs=None, assume_crs84=False)`

Reproject geometry to a different coordinate reference system. The bbox covering column
and the `geo` metadata's `bbox` are recomputed in the target CRS. The recomputed column is
the last one, and it is 2D: `zmin` and `zmax` fields are dropped. A geometry with an
infinite coordinate in the target CRS, usually because it lies outside the area that CRS
covers, raises `GeometryError`. Where edges stay spherical, the `geo` metadata has no `bbox`
until gpio writes the file.
Going from a projected CRS to lon/lat, a shape that crosses longitude ±180 is
[cut there](../guide/convert.md#shapes-at-the-date-line), and a polygon at a pole gets
an edge along it.

```python
# Reproject to WGS84 (auto-detects source CRS from metadata)
table = gpio.read('input.parquet').reproject(target_crs='EPSG:4326')

# Reproject with explicit source CRS
table = gpio.read('input.parquet').reproject(
    target_crs='EPSG:3857',
    source_crs='EPSG:4326'
)
```

A geometry column's `crs` may be **omitted** (defaults to OGC:CRS84) or set to
**`null`** (CRS is *unknown*) — these mean different things in the GeoParquet
spec. If a file declares `crs: null` but the coordinates are really lon/lat
WGS84, use `assume_crs84=True` to treat them as OGC:CRS84 and write the default
(the `crs` key is omitted on output, no coordinates are changed):

```python
table = gpio.read('unknown_crs.parquet').reproject(assume_crs84=True)
```

If you know the real CRS of a file whose CRS is unknown, pass it as
`source_crs` instead. A `srid:0` Parquet type reads as unknown the same way.

```python
table = gpio.read('unknown_crs.parquet').reproject(
    target_crs='EPSG:4326', source_crs='EPSG:5070'
)
```

Without that, `Table.write()` keeps an unknown CRS unknown. A 1.0 or 1.1
output keeps `crs: null`, a 2.0 output keeps it and types the column `srid:0`,
and a parquet-geo-only output types the column `srid:0`. An empty `crs` value
such as `{}` reads as unknown, with a warning, and is written the same way.
`table.crs` is `None` for both the default and an unknown CRS.

#### `extract(columns=None, exclude_columns=None, bbox=None, where=None, limit=None)`

Filter columns and rows.

Names in `columns` and `exclude_columns` are checked against the schema:
an unknown name raises `InvalidParameterError` naming it, rather than being
silently ignored. A column may not appear in both lists, except for the
geometry and bbox columns.

With no filter and `repair_geometry=False`, nothing can change, so `extract()`
returns the same Table. The default `repair_geometry=True` may rewrite invalid
geometry, so it always returns a new one.

```python
# Select specific columns
table = gpio.read('input.parquet').extract(columns=['name', 'address'])

# Exclude columns
table = gpio.read('input.parquet').extract(exclude_columns=['placemaker_url'])

# Limit rows
table = gpio.read('input.parquet').extract(limit=1000)

# Spatial filter
table = gpio.read('input.parquet').extract(bbox=(-122.5, 37.5, -122.0, 38.0))

# SQL WHERE clause
table = gpio.read('input.parquet').extract(where="population > 10000")
```

#### `write(path, options=None, *, format=None, compression=None, compression_level=None, row_group_size_mb=None, row_group_rows=None, geoparquet_version=None, write_strategy=None, memory_limit=None, profile=None, remote=None, verbose=False, ...)`

Write the table to a GeoParquet file. Returns the output `Path` for chaining or confirmation.
Every argument after `options` is keyword-only, so `table.write('out.dat', 'csv')`
is a `TypeError` naming `format=`.

```python
# Basic write
path = table.write('output.parquet')
print(f"Wrote to {path}")

# With compression options
table.write('output.parquet', compression='GZIP', compression_level=6)

# With row group size
table.write('output.parquet', row_group_size_mb=128)
```

**`WriteOptions`**

`gpio.WriteOptions` holds the GeoParquet write settings as one value, the same
one every CLI write command builds from its flags. Pass it as `options`; a
write keyword merges into it, and setting one field both ways is a `TypeError`.
Every field defaults to `None`, "not asked": the write resolves an unset
`compression` to ZSTD and an unset `write_strategy` to auto (`duckdb-kv` here).
A field set to anything else, ZSTD included, counts as asked: a non-Parquet
format refuses it.

**`RemoteOptions`**

`gpio.RemoteOptions` holds how an object store is reached as one value --
`profile`, `s3_endpoint`, `s3_region`, `s3_use_ssl` -- the same one every CLI
command builds from `--aws-profile` and `--s3-*`
([#1436](https://github.com/geoparquet/geoparquet-io/issues/1436)). Pass it as
`remote=` to `gpio.read_partition`, `gpio.convert`, `Table.write` and
`Table.upload`. Every field defaults to `None`, "not asked", which falls back to
the AWS environment variables and then to gpio's defaults.

```python
remote = gpio.RemoteOptions(profile='prod', s3_region='us-west-2')
gpio.read('data.parquet').write('s3://bucket/data.parquet', remote=remote)
```

The older per-keyword spellings (`profile=`, `aws_profile=`, `s3_endpoint=`,
`s3_region=`, `s3_use_ssl=`) still work and still reach the store, warn once per
process, and will be removed in the next minor release. Naming a field both ways
raises `TypeError`.
`memory_limit` caps the write's DuckDB work on every strategy.

=== "CLI"

    ```bash
    gpio sort hilbert input.parquet output.parquet \
        --compression GZIP --row-group-size 10240 --write-memory 2GB
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    opts = gpio.WriteOptions(compression='GZIP', row_group_rows=10240, memory_limit='2GB')
    gpio.read('input.parquet').sort_hilbert().write('output.parquet', opts)

    # Keywords merge into the options
    gpio.read('input.parquet').write('output.parquet', opts, geoparquet_version='2.0')
    ```

The write settings apply to GeoParquet only. Setting one for another format —
`table.write('out.csv', compression='GZIP')` — raises `InvalidParameterError`
instead of being ignored; `profile` still applies to any format's upload.

A geometry column name the table does not carry — `Table(arrow_table,
geometry_column='geom')` on a table whose column is `geometry` — raises
`InvalidParameterError` naming the columns the table does have. Every output
format and every write strategy refuses it the same way, instead of one crashing
with a `KeyError`, one writing a `geo` block that names a column the file lacks,
one quietly writing plain Parquet, and `.gpkg`/`.geojson`/`.fgb`/`.csv` ignoring
the name altogether because their GDAL writers re-detect the geometry
themselves ([#1176](https://github.com/geoparquet/geoparquet-io/issues/1176)).
A table with *no* geometry column is not the same thing, and still writes plain
Parquet deliberately.

**What `write()` keeps**

`write()` keeps the input's non-geo file metadata (fiboa, vecorel, STAC
fragments, your own keys), for a table from `gpio.read()` and from
`gpio.convert()` alike
([#1268](https://github.com/geoparquet/geoparquet-io/issues/1268)). The stale
`pandas` and `ARROW:schema` blocks are dropped on purpose, and `geo` is rebuilt
from the table. Non-planar edges are kept too. A native GEOGRAPHY table writes
as a GEOGRAPHY at 2.0 and as `edges: spherical` in a 1.x `geo` block
([#1253](https://github.com/geoparquet/geoparquet-io/issues/1253)). A
`1.1-geoarrow` output also names the edges in its GeoArrow type, so an Arrow
reader sees the same answer. Every algorithm survives that GeoArrow type
(`spherical` and the four ellipsoidal ones), and planar is written by leaving
the `edges` key out of the block. `Table.metadata` reports `edges` as the
block states it, `None` when it states none. No WKB geometry column, primary or secondary,
is dictionary-encoded, on any `write_strategy` and any `geoparquet_version`
([#1122](https://github.com/geoparquet/geoparquet-io/issues/1122)).

```python
gpio.convert('fields.parquet').write('out.parquet')  # keeps the fiboa key
gpio.read('geography.parquet').write('out.parquet', geoparquet_version='2.0')
```

**Row group size**

`row_group_rows` is resolved by the same write facade the CLI uses, so a number
means the same thing on both front ends:

| `row_group_rows` | Rows per group written |
|------------------|------------------------|
| `None` (default) | 49,152 |
| `50000` | 49,152 — snapped to a whole 2,048-row writer vector, as `gpio sort --row-group-size 50000` does |
| `10240` | 10,240 — already a whole number of vectors |
| `10` | **2,048** on the default `duckdb-kv` strategy; 10 on the Arrow strategies |

The last row is the one place the two writers behind `write_strategy` differ.
gpio passes a request of one vector or less through unsnapped rather than
rounding it, because DuckDB's `COPY` quantises anything below 2,048 up to 2,048
whatever gpio does, while `pq.write_table` honours it exactly — so rounding
could only change the output on the writer that would have obeyed you. Pass
`write_strategy='in-memory'` (or `'streaming'`, or `'disk-rewrite'`) if you
actually want sub-vector row groups.

Until [#971](https://github.com/geoparquet/geoparquet-io/issues/971) this path
handed the writer the raw value: `row_group_rows=50000` wrote 51,200-row groups
while the identical CLI request wrote 49,152, and `None` inherited DuckDB's
122,880 — both outside the 10,000–50,000 band `gpio check optimization` scores.
Pass `row_group_size_mb` instead to size groups by bytes; the row-count default
does not override it. The target is measured once, on the table's in-memory
Arrow size (large string and binary offsets counted at 32 bits), turned into a
whole number of 2,048-row vectors and never fewer than one, and every
`write_strategy` writes that count — the CLI's `--row-group-size-mb` lands on
the same groups ([#1215](https://github.com/geoparquet/geoparquet-io/issues/1215)).

**GeoParquet Version**

Control the GeoParquet spec version written into the file metadata:

```python
# Write GeoParquet 2.0
table.write('output.parquet', geoparquet_version='2.0')
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `geoparquet_version` | str | Spec version to write: `1.0`, `1.1`, `1.1-geoarrow`, `2.0`, or `parquet-geo-only`. Defaults to `None`, which lets gpio select the version (normally `1.1`). |

**Write Strategy Options**

For large files, choose a write strategy to control memory behavior:

```python
# Use streaming strategy (constant memory usage)
table.write('output.parquet', write_strategy='streaming')
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `write_strategy` | str | Write strategy: `duckdb-kv` (the default, `'auto'`), `streaming`, `disk-rewrite`, or `in-memory` |
| `memory_limit` | str | DuckDB memory cap for the write, e.g. `'2GB'`. Default: gpio's ceiling-based limit |

Every strategy writes the same file-level keys. The `geo` block is built fresh
for the output, and other keys such as fiboa, STAC or your own provenance key are
kept. The input's `pandas`, `ARROW:schema` and `geo:overviews` keys are never
copied, because they describe the input's rows and not the written ones. A stale
`pandas` block made pandas give sorted rows the input's index labels, or shift a
naive timestamp by a time zone the column no longer has. The CLI and the
`duckdb-kv` and `disk-rewrite` strategies already worked this way. Before
[#1268](https://github.com/geoparquet/geoparquet-io/issues/1268) the `in-memory`
and `streaming` strategies and the Arrow-table writer copied the `pandas` key
through. A named or non-range pandas index now reads back as a plain column, as
it already did on the default strategy.

The `pandas` key is always dropped, not only when the rows change. pyarrow uses
it in `to_pandas()` to restore the index and nullable dtypes such as `Int64`, so
even a plain `gpio.read(path).write(out)` loses them. An `Int64` column with
nulls comes back as `float64`, and a named index comes back as a plain column.
If you need a pandas round trip, write the file with geopandas `to_parquet`
instead.

DuckDB's memory limit is auto-detected and respects container cgroup limits. To
set it explicitly, pass `memory_limit` to `Table.write` (or set it in a
`gpio.WriteOptions`), as `--write-memory` does on the CLI:
`table.write('output.parquet', memory_limit='2GB')`.

See the [Write Strategies Guide](../guide/write-strategies.md) for detailed information on each strategy.

**GeoParquet Version Options**

Control the GeoParquet encoding version when writing:

=== "Python"

    ```python
    # GeoParquet 1.1 with native GeoArrow nested-coordinate encoding
    # (no bbox column; incompatible mixed-geometry columns fall back to WKB)
    table.write('output.parquet', geoparquet_version='1.1-geoarrow')

    # GeoParquet 1.0 with WKB encoding
    table.write('output.parquet', geoparquet_version='1.0')

    # GeoParquet 1.1 with WKB encoding (default)
    table.write('output.parquet', geoparquet_version='1.1')
    ```

=== "CLI"

    ```bash
    # GeoParquet 1.1 with native GeoArrow nested-coordinate encoding
    gpio convert input.geojson output.parquet --geoparquet-version 1.1-geoarrow

    # GeoParquet 1.0 with WKB encoding
    gpio convert input.shp output.parquet --geoparquet-version 1.0
    ```

`1.1-geoarrow` converts geometry from any input to native GeoArrow (nested-coordinate) types.
Compatible geometry type mixes are promoted (e.g. Polygon + MultiPolygon → MultiPolygon).
Incompatible mixes (e.g. Point + Polygon) fall back to WKB. No bbox column is added.

#### `to_arrow()`

Get the underlying PyArrow Table for interop with other Arrow-based tools.

```python
arrow_table = table.to_arrow()
```

#### Spatial Partitioning Methods

Each method below has an `ops.partition_by_*` twin taking a `pa.Table` plus the output directory, for callers who are not using the fluent wrapper -- `ops.partition_by_h3(table, 'output/', resolution=7)` does exactly what `Table.partition_by_h3('output/', resolution=7)` does. See [Pure Functions](#pure-functions-ops-module).

Every partition method -- spatial, string and admin alike, through `Table` or `ops` -- returns the same dict: `{'output_dir': str, 'file_count': int, 'hive': bool}`, where `file_count` is the number of `.parquet` files written under `output_dir`.

All spatial partitioning methods need to be told how finely to split. Give them an explicit resolution (or `level`), or pass `auto=True` to size one from the data -- the same choice `gpio partition` offers, and the same calculation behind it. A call that gives neither raises `InvalidParameterError` rather than picking a default for you. Under `auto=True`, `target_rows` (default 100,000) sets the rows you want per partition and `max_partitions` (default 10,000) caps how many are created; passing `auto=True` together with an explicit resolution is an error.

!!! warning "Breaking change: the implicit resolutions are gone"
    These methods used to fall back to a hardcoded resolution when you gave
    them none, so a call that named no resolution still wrote partitions --
    just not the ones `gpio partition` would have written from the same bytes.
    The same call now raises `InvalidParameterError`. To keep the output you
    had, pass the old default explicitly:

    | Method | Old implicit default |
    |--------|----------------------|
    | `partition_by_h3` | `resolution=9` |
    | `partition_by_quadkey` | `resolution=13, partition_resolution=6` |
    | `partition_by_s2` | `level=13` |
    | `partition_by_a5` | `resolution=15` |
    | `partition_by_kdtree` | `iterations=9` |
    | `add_kdtree` | `iterations=9` |

    To get what the CLI gives you instead, pass `auto=True`. Under `auto=True`
    the KD-tree methods take `target_rows` (default 120,000) and no
    `max_partitions`, matching `gpio add kdtree --auto N` and
    `gpio partition kdtree --auto N`.

    One workflow is exempt: `partition_by_kdtree` on a table that already
    carries the `kdtree_cell` column (say from `add_kdtree()`) needs no sizing
    parameter, and never fell back to `iterations=9` — the existing cells drive
    the partition, before and after this change.

#### `partition_by_quadkey(output_dir, resolution=None, partition_resolution=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_quadkey_column=None, overwrite=False)`

Partition the table into a directory by quadkey. Pass `hive=True` for Hive-style `key=value/` subdirectories (matches CLI `--hive`).

With `hive=False` the partition value lives only in the file name, so the generated `quadkey` column is dropped from the output. Pass `keep_quadkey_column=True` to keep it (mirrors the CLI's `--keep-*-column`).

```python
# Partition to a directory
stats = table.partition_by_quadkey('output/', resolution=12, partition_resolution=6)
print(f"Created {stats['file_count']} files")

# Let gpio size both resolutions from the data
stats = table.partition_by_quadkey('output/', auto=True)

# With custom options
stats = table.partition_by_quadkey(
    'output/',
    resolution=13,
    partition_resolution=4,
    compression='SNAPPY',
    overwrite=True
)
```

#### `partition_by_h3(output_dir, resolution=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_h3_column=None, overwrite=False)`

Partition the table into a directory by H3 cell. Pass `hive=True` for Hive-style `key=value/` subdirectories (matches CLI `--hive`).

With `hive=False` the partition value lives only in the file name, so the generated `h3_cell` column is dropped from the output. Pass `keep_h3_column=True` to keep it (mirrors the CLI's `--keep-*-column`).

```python
# Partition by H3
stats = table.partition_by_h3('output/', resolution=6)
print(f"Created {stats['file_count']} files")

# Or let gpio size the resolution from the data
stats = table.partition_by_h3('output/', auto=True, target_rows=50000)
```

#### `partition_by_s2(output_dir, level=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_s2_column=None, overwrite=False)`

Partition the table into a directory by S2 cell. Pass `hive=True` for Hive-style `key=value/` subdirectories (matches CLI `--hive`).

With `hive=False` the partition value lives only in the file name, so the generated `s2_cell` column is dropped from the output. Pass `keep_s2_column=True` to keep it (mirrors the CLI's `--keep-*-column`).

```python
# Partition by S2
stats = table.partition_by_s2('output/', level=10)
print(f"Created {stats['file_count']} files")

# Or let gpio size the level from the data
stats = table.partition_by_s2('output/', auto=True)
```

#### `partition_by_a5(output_dir, resolution=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_a5_column=None, overwrite=False)`

Partition the table into a directory by A5 cell. Pass `hive=True` for Hive-style `key=value/` subdirectories (matches CLI `--hive`).

With `hive=False` the partition value lives only in the file name, so the generated `a5_cell` column is dropped from the output. Pass `keep_a5_column=True` to keep it (mirrors the CLI's `--keep-*-column`).

```python
# Partition by A5
stats = table.partition_by_a5('output/', resolution=12)
print(f"Created {stats['file_count']} files")

# Or let gpio size the resolution from the data
stats = table.partition_by_a5('output/', auto=True)
```

#### `partition_by_string(output_dir, column, chars=None, hive=False, overwrite=False)`

Partition by string column values or prefixes.

```python
# Partition by full column values
stats = table.partition_by_string('output/', column='category')

# Partition by first 2 characters
stats = table.partition_by_string('output/', column='mgrs_code', chars=2)
```

#### `partition_by_kdtree(output_dir, iterations=None, auto=False, target_rows=120000, hive=False, keep_kdtree_column=None, overwrite=False)`

Partition by KD-tree spatial cells.

With `hive=False` the partition value lives only in the file name, so the generated
`kdtree_cell` column is dropped from the output. Pass `keep_kdtree_column=True` to
keep it (mirrors the CLI's `--keep-kdtree-column`).

Name an `iterations` count, or pass `auto=True` to size the tree from the row
count the way `gpio partition kdtree` does. A call that gives neither -- or both
-- raises `InvalidParameterError`, unless the table already carries the
`kdtree_cell` column (say from `add_kdtree()`): then no sizing parameter is
needed and the existing cells drive the partition.

```python
# Auto: sized from the row count, targeting ~120k rows per partition
stats = table.partition_by_kdtree('output/', auto=True)

# 64 partitions (2^6)
stats = table.partition_by_kdtree('output/', iterations=6)
```

#### `partition_by_admin(output_dir, dataset='gaul', levels=None, hive=False, overwrite=False, vecorel=False)`

Partition by administrative boundaries.

Set `vecorel=True` to write Vecorel-compliant admin columns
(`admin:country_code`, `admin:subdivision_code`) with schema metadata into each
partition. This forces the Overture dataset with `country,region` levels.

```python
# Partition by country using GAUL dataset
stats = table.partition_by_admin('output/', dataset='gaul', levels=['country'])

# Multi-level hierarchical
stats = table.partition_by_admin(
    'output/',
    dataset='gaul',
    levels=['continent', 'country', 'department'],
    hive=True
)

# Vecorel-compliant partitions (forces Overture country,region)
stats = table.partition_by_admin('output/', vecorel=True)
```

### Aggregation Methods {#aggregation}

Aggregate and overview methods generate new geometry in OGC:CRS84 longitude
and latitude, including when the input comes from a projected `gpio.convert()`
table. Their results use that output CRS when written. Counts-only results
have no geometry or CRS.

#### `aggregate_a5(resolution, metric=None, breakdown=None, breakdown_limit=20, out_geometry='polygon', where=None, metric_nodata=None, bucket_point='geometry', bbox_column=None, breakdown_metric=None, memory_limit=None)`

Aggregate features into A5 grid cells with per-cell statistics for low-zoom visualization.

```python
import geoparquet_io as gpio

# Basic cell count at resolution 8
result = gpio.read('fields.parquet').aggregate_a5(resolution=8)
result.write('cells.parquet')

# Numeric rollups + category breakdown
result = gpio.read('fields.parquet').aggregate_a5(
    resolution=8,
    metric="sum:area_ha,avg:yield",
    breakdown="crop_type",
    breakdown_limit=15,
)
result.write('cells.parquet')

# Aggregate only a subset of rows
result = gpio.read('fields.parquet').aggregate_a5(
    resolution=8,
    where="\"crop:name\" = 'wheat'",
)
result.write('wheat_cells.parquet')

# No geometry — plain Parquet (re-join a5_cell to geometry later)
result = gpio.read('fields.parquet').aggregate_a5(
    resolution=8,
    metric="sum:area_ha",
    out_geometry="none",
)
result.write('cells_stats.parquet')
```

**Parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `resolution` | int | required | A5 resolution level (0–30) |
| `metric` | str | None | Numeric rollups: `"sum:col,avg:col"`. Bare column = sum. |
| `breakdown` | str | None | Categorical column to pivot into `count_<value>` columns |
| `breakdown_limit` | int | 20 | Max categories; remainder goes into the other bucket |
| `breakdown_metric` | str | None | What each pivot holds: `None`/`'count'`, or `'sum:col'` / `'min:col'` / `'max:col'` (see `--breakdown-metric`) |
| `out_geometry` | str | `"polygon"` | Geometry per cell: `"polygon"`, `"centroid"`, `"both"`, or `"none"` |
| `where` | str | None | DuckDB WHERE clause filtering input rows before aggregation |
| `metric_nodata` | str | None | NoData sentinel value(s) mapped to NULL in metric columns, e.g. `"-999"` or `"-999,-9999"` (`"nan"` matches NaN) |
| `bucket_point` | str | `"geometry"` | Keying point source: `"geometry"` (centroid), `"bbox"` (bbox covering column center, skips reading geometry), or a point column name |
| `bbox_column` | str | None | Bbox covering column for `bucket_point="bbox"` (auto-detected when omitted) |
| `memory_limit` | str | None | DuckDB memory limit for the aggregation, e.g. `"8GB"`. Default: half the process's memory ceiling (RAM, or the container/Slurm cap when lower) |

Every output row carries `a5_cell` (UBIGINT) as the bucket identifier.

#### `aggregate_h3(resolution, metric=None, breakdown=None, breakdown_limit=20, out_geometry='polygon', where=None, metric_nodata=None, bucket_point='geometry', bbox_column=None, breakdown_metric=None, memory_limit=None)`

Aggregate features into H3 hexagonal grid cells. Same options as `aggregate_a5`,
but the resolution range is **0–15** and the bucket id column is `h3_cell` (a
string).

```python
import geoparquet_io as gpio

result = gpio.read('fields.parquet').aggregate_h3(
    resolution=8,
    metric="sum:area_ha",
    breakdown="crop_type",
)
result.write('cells.parquet')
```

Every output row carries `h3_cell` (string) as the bucket identifier.

#### `aggregate_admin(level='country', metric=None, breakdown=None, breakdown_limit=20, out_geometry='polygon', where=None, metric_nodata=None, bucket_point='geometry', bbox_column=None, breakdown_metric=None, memory_limit=None)`

Aggregate features into administrative regions (Overture Maps) with per-region statistics.

```python
import geoparquet_io as gpio

# Country-level aggregation
result = gpio.read('fields.parquet').aggregate_admin(level="country")
result.write('by_country.parquet')

# Region-level with rollups and breakdown
result = gpio.read('fields.parquet').aggregate_admin(
    level="region",
    metric="sum:area_ha,avg:yield",
    breakdown="crop_type",
)
result.write('by_region.parquet')
```

**Parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `level` | str | `"country"` | Admin level: `"country"` or `"region"` |
| `metric` | str | None | Numeric rollups: `"sum:col,avg:col"`. Bare column = sum. |
| `breakdown` | str | None | Categorical column to pivot into `count_<value>` columns |
| `breakdown_limit` | int | 20 | Max categories; remainder goes into the other bucket |
| `breakdown_metric` | str | None | What each pivot holds: `None`/`'count'`, or `'sum:col'` / `'min:col'` / `'max:col'` (see `--breakdown-metric`) |
| `out_geometry` | str | `"polygon"` | Geometry per region: `"polygon"`, `"centroid"`, `"both"`, or `"none"` |
| `where` | str | None | DuckDB WHERE clause filtering input rows before aggregation |
| `memory_limit` | str | None | DuckDB memory limit for the aggregation, e.g. `"8GB"`. Default: half the process's memory ceiling (RAM, or the container/Slurm cap when lower) |

Every output row carries `admin_code` and `admin_name` bucket identifiers. Features outside all regions go into an `unassigned` bucket.

!!! note "Known limitation"
    `admin_name` currently equals the ISO code (same as `admin_code`).

#### `create_overviews(level, cell_column=None, scheme=None, memory_limit=None)`

Roll an aggregate table up to a coarser overview level by true cell hierarchy
(`a5_cell_to_parent` / `h3_cell_to_parent`; admin region codes collapse to
their ISO country prefix). The table must be a `process aggregate` output.

```python
import geoparquet_io as gpio

# Grid aggregate: roll res-10 cells up to res 6
coarse = gpio.read('cells.parquet').create_overviews(6)
coarse.write('cells_r6.parquet')

# Region-level admin aggregate: roll up to country
by_country = gpio.read('by_region.parquet').create_overviews('country')
by_country.write('by_region_country.parquet')
```

**Parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `level` | int or str | required | Coarser grid resolution, or `"country"` for admin |
| `cell_column` | str | None | Cell id column when auto-detection fails |
| `scheme` | str | None | Bucketing scheme (`a5`/`h3`/`admin`) when inference is ambiguous, e.g. H3 ids stored as integers |
| `memory_limit` | str | None | DuckDB memory limit for the rollup, e.g. `"8GB"`. Default: half the process's memory ceiling (RAM, or the container/Slurm cap when lower) |

`count`, `sum_*`, `min_*`, `max_*`, and breakdown `count_*` columns roll up
exactly; `avg_*` is count-weighted (exact when the metric had no NULLs). For
file-based batch building of several levels (with auto level selection), use
`ops.create_overviews`.

### Simplification and Raster Methods {#simplify-raster}

#### `simplify(tolerance, coverage=False, preserve_topology=True, simplify_boundary=True, threads=None)`

Simplify geometries with [coarsen](https://github.com/isaaccorley/coarsen)
(requires the `simplify` extra). `coverage=True` keeps shared edges shared
across a polygonal coverage. See [Simplifying Geometries](../guide/process-simplify.md).

<!-- doctest: skip="requires the optional simplify extra (coarsen)" -->
```python
import geoparquet_io as gpio

gpio.read('parcels.parquet').simplify(10).write('simplified.parquet')
```

#### `Table.polygonize(input_raster, ...)` / `Table.contour(input_raster, ...)`

Classmethod constructors that build a Table from a raster via
[contourrs](https://github.com/isaaccorley/contourrs) (requires the `raster`
extra, Python 3.12+). See [Raster to Vector](../guide/process-raster.md).

<!-- doctest: skip="requires the optional raster extra (contourrs, Python 3.12+)" -->
```python
import geoparquet_io as gpio

gpio.Table.polygonize('landcover.tif').write('landcover.parquet')
gpio.Table.contour('dem.tif', interval=100).write('contours.parquet')
```

### Sub-Partitioning Utilities

For working with directories of partitioned files, gpio provides utilities to find and sub-partition large files.

#### `find_large_files(directory, min_size_bytes, recursive=True)`

Find parquet files exceeding a size threshold.

```python
from geoparquet_io.core.sub_partition import find_large_files

# Find files over 100MB
large_files = find_large_files('/data/partitions/', min_size_bytes=100_000_000)
print(f"Found {len(large_files)} large files")
for file_path in large_files:
    print(f"  {file_path}")
```

**Parameters:**
- `directory` (str): Directory to search
- `min_size_bytes` (int): Minimum file size in bytes
- `recursive` (bool): Search subdirectories (default: True)

**Returns:** List of file paths sorted by size (largest first)

<!-- &#100; stands for the d of id= so Zensical keeps the TOC entry whole (#1329). -->

#### <code>sub_partition_directory(directory, partition_type, min_size_bytes, resolution=None, level=None, partition_resolution=None, use_centroi&#100;=False, in_place=False, hive=False, overwrite=False, verbose=False, force=False, skip_analysis=True, compression='ZSTD', compression_level=None, auto=False, target_rows=100000, max_partitions=10000)</code>

Sub-partition large files in a directory using spatial indexing.

```python
from geoparquet_io.core.sub_partition import sub_partition_directory

# Sub-partition all H3-partitioned files over 100MB
result = sub_partition_directory(
    directory='/data/h3_partitions/',
    partition_type='h3',
    min_size_bytes=100_000_000,
    resolution=4,
    in_place=True,  # Replace originals
    verbose=True
)

print(f"Processed: {result['processed']}")
print(f"Errors: {len(result['errors'])}")

# Sub-partition S2 files with auto-resolution
result = sub_partition_directory(
    directory='/data/s2_partitions/',
    partition_type='s2',
    min_size_bytes=50_000_000,
    auto=True,
    target_rows=50000,
    skip_analysis=True  # Skip per-file analysis for speed
)

# Sub-partition quadkey files: the cell column is built at `resolution` and
# the sub-partitions are the first `partition_resolution` characters of it
result = sub_partition_directory(
    directory='/data/quadkey_partitions/',
    partition_type='quadkey',
    min_size_bytes=200_000_000,
    resolution=13,
    partition_resolution=8,
    hive=True
)
```

**Parameters:**
- `directory` (str): Directory containing parquet files
- `partition_type` (str): Type of partition ("h3", "a5", "s2", "quadkey")
- `min_size_bytes` (int): Minimum file size to process
- `resolution` (int | None): Resolution for H3/quadkey (0-15 for H3)
- `level` (int | None): Level for S2 (alias for resolution)
- `partition_resolution` (int | None): Quadkey only — prefix length the sub-partitions are split on (0-23). Required alongside `resolution` unless `auto=True`
- `use_centroid` (bool): Quadkey only — use the geometry centroid when adding the quadkey column (default: False)
- `in_place` (bool): Delete originals after successful sub-partition (default: False)
- `hive` (bool): Use Hive-style partitioning (default: False)
- `overwrite` (bool): Overwrite existing output directories (default: False)
- `verbose` (bool): Print verbose output (default: False)
- `force` (bool): Force operation even with warnings (default: False)
- `skip_analysis` (bool): Skip partition analysis for performance (default: True)
- `compression` (str | None): Compression codec (default: None, which is ZSTD)
- `compression_level` (int | None): Compression level (default: None — gpio's default for the codec: ZSTD 15, GZIP 6, BROTLI 11 (a DuckDB `COPY` path can write GZIP and BROTLI only at those levels, and warns when you ask for another); a level outside the codec's range is rejected, e.g. GZIP is 1-9)
- `auto` (bool): Auto-calculate resolution (default: False)
- `target_rows` (int): Target rows per partition for auto mode (default: 100000)
- `max_partitions` (int): Max partitions for auto mode (default: 10000)

**Returns:** Dictionary with keys:
- `processed` (int): Number of files successfully processed
- `skipped` (int): Number of files skipped (below threshold)
- `errors` (list): List of dicts with keys `file` and `error`

**Note:** When `auto=True`, the function automatically calculates the best resolution based on data distribution. Use `skip_analysis=True` for faster batch processing when you trust the resolution settings.

#### `add_bbox_metadata(bbox_column='bbox')`

Add bbox covering metadata to the table schema.

```python
# Add bbox column and metadata in one chain
table_with_bbox = table.add_bbox().add_bbox_metadata()

# Or add metadata to existing bbox column
table_with_meta = table.add_bbox_metadata()
```

Raises `ValueError` when the table declares GeoParquet 1.0: the `covering` key was
introduced in 1.1, so writing it at 1.0 would produce a file that fails validation.
Write the table at 1.1 first (`table.write(path, geoparquet_version='1.1')`).

Raises `GeoParquetError` when the table carries no GeoParquet `geo` metadata at all:
`covering` describes a geometry column that `encoding` and `geometry_types` define, so
a table read from plain Parquet is refused here exactly as `gpio add bbox-metadata`
refuses the file. Convert it first: `gpio convert geoparquet in.parquet out.parquet`.
`ops.add_bbox_metadata(table)` is the function form and applies the same rules.

#### `add_stac_metadata(collection, *, version='1.1.0')`

Attach a STAC Collection under the `stac-geoparquet` metadata key. A
stac-geoparquet file holds STAC Items as rows; this carries the Collection
those Items belong to in the file's own metadata, so a reader that has the file
has the Collection too.

<!-- doctest: skip="needs a collection.json and a table of STAC items" -->
```python
# From a Collection on disk
table.add_stac_metadata('collection.json').write('items.parquet')

# Or from a dict you already hold
table.add_stac_metadata(collection_dict, version='1.0.0').write('items.parquet')
```

The value written is
`{"version": ..., "collections": {"<collection id>": {...}}}`. `collections` is
a **map keyed by collection id** — the singular `collection` key of the 1.0.0
release is deprecated in 1.1.0, so it is written only under version 1.0.0
(beside the map, and a 1.0.0 value can hold just one Collection). Every other
metadata
key, `geo` included, is kept.

A `stac-geoparquet` key already present is merged with, not replaced by, the
Collection this call adds: a new collection id joins the map alongside the
ones already there, a repeated id replaces its own entry, and the declared
`version` becomes whichever this call asked for.

Raises `GeoParquetError` when `version` is anything but `'1.0.0'` or `'1.1.0'`
(the only two the specification defines), when the Collection cannot be read,
or when it has no `id` — the id is what an Item's `collection` field points at,
so there is no key to file the Collection under without one.

`ops.add_stac_metadata_table(table, collection)` is the function form.
`ops.add_stac_metadata(path, collection)` is the **file** form: it patches an
already-written file's footer without re-encoding it, exactly as
`gpio add stac-metadata` does.

<!-- doctest: skip="needs a collection.json and an items.parquet" -->
```python
from geoparquet_io.api import ops

ops.add_stac_metadata('items.parquet', 'collection.json')
```

**`CheckOptions`**

`gpio.CheckOptions` holds what a check looks at and what its fix writes as one
value — the use-case band, the sample bounds, the repair selection, and the
`gpio.RemoteOptions` that owns how the file is reached
([#1436](https://github.com/geoparquet/geoparquet-io/issues/1436)). Pass it as
`options=` to `gpio.check_all`, `check_bbox`, `check_row_groups`,
`check_spatial`, `validate`, `Table.check_bbox`, `Table.check_row_groups`,
`Table.check_spatial` and `Table.fix`. Every field defaults to `None`, "not
asked", which resolves to the same default the matching CLI flag declares.
`remote` is activated for the check's duration, so a profile or endpoint set
there is how the file is reached.

```python
options = gpio.CheckOptions(profile='web', limit_rows=1_000_000)
gpio.check_all('data.parquet', options=options)
```

The older per-keyword spellings (`profile=`, `sample_rows=`, `all_rows=`,
`sample_size=`, `limit_rows=`, `checks=`, `output=`, `overwrite=`) still work,
warn once per process, and will be removed in the next minor release. Naming a
field both ways raises `TypeError`.

#### `check()` / `check_spatial()` / `check_compression()` / `check_bbox()` / `check_row_groups()`

Run best-practice checks on the table. `check()` runs the structure checks
(row groups, bbox and covering, compression, bloom filters); `gpio check all`
also runs spatial order and spec validation; `gpio.check_all(path)` runs all
three, as the CLI does.

```python
# Run the structure checks
result = table.check()
if result.verdict() == "failure":
    for failure in result.failures():
        print(f"Failed: {failure}")

# What `gpio check all` exits 1 on (`!= "pass"` for `--strict`)
check_all_fails = gpio.check_all('data.parquet').verdict() == "failure"

# Individual checks
spatial_result = table.check_spatial()
compression_result = table.check_compression()
bbox_result = table.check_bbox()
row_group_result = table.check_row_groups()

# Access results as dictionary
details = result.to_dict()
```

`check_spatial()` can withhold its verdict. gpio runs the Portolan spec's
footer check, which judges files with eight or more row groups. A file with
fewer row groups, or without row-group statistics, takes the spec's row
check, which a conformance validator such as rashid runs. `passed()` stays
`True` there (no failure was found), `judged()` is `False`, the numbers are
still in `to_dict()` and `warnings()` says why.

```python
spatial_result = table.check_spatial()
if not spatial_result.judged():
    print(spatial_result.warnings())        # why there is no verdict
print(spatial_result.to_dict()["skip_rate_efficiency"])
```

`check_bbox()` also compares each row's bbox against its geometry's real
envelope. A bbox smaller than its geometry fails the check — readers prune on
the covering, so those rows go missing from spatial query results with no error
anywhere — as do a NULL or NaN bbox and a geometry that is not valid WKB; one
larger than its geometry is a warning (`verdict()` is `"warning"`). The
comparison decodes a seeded sample of 5,000 rows drawn across the file by
default, though it reads the geometry and bbox columns in full:

```python
bbox_result = table.check_bbox(all_rows=True)       # compare every row
bbox_result = table.check_bbox(options=gpio.CheckOptions(sample_rows=50000))  # wider sample
bbox_result = table.check_bbox(options=gpio.CheckOptions(sample_rows=0))  # structure only

report = table.check_bbox().to_dict()['bbox_values']
print(report['undersized_rows'], report['undersized_examples'])
```

**Which bytes a check describes.** A table from `gpio.read(path)` is checked
against that file, so `table.check_compression()` and `gpio check compression
<path>` give the same verdict. A table built in memory, read with `columns=` or
`filters=`, or derived by an operation such as `sort_hilbert()` has no file
behind it (a no-op such as `head(n)` with `n >= num_rows` returns the table
itself, file included); its checks measure the bytes `write()` would produce with its
defaults and say so with `prospective`. A source file that was replaced or
removed after `read()`, or a remote URL, is treated the same way.

```python
gpio.read('data.parquet').check_row_groups().prospective                # False
gpio.read('data.parquet').sort_hilbert().check_row_groups().prospective  # True

result = gpio.Table(arrow_table).check_compression()
result.source_path  # None
result.prospective  # True
```

#### `fix()`

Apply the repairs `gpio check <cmd> --fix` would, into a new Table. It never
rewrites the file the Table was read from: `output=` writes the repaired file
to another path and returns `gpio.read(output)`; without it the repair goes
through a scratch file and the rows come back in memory (`source_path` is
None). An `output` that names the source is refused, and an existing `output`
is refused unless `overwrite=True`. `checks=` picks which
fixes run, from `"bbox"`, `"covering"`, `"compression"`, `"row_groups"` and
`"spatial"` (default: all); an unknown name is refused. The compression and
row-group fixes are one rewrite, so picking either applies both when needed.

```python
fixed = table.fix()                                    # every fix, in memory
fixed = table.fix(options=gpio.CheckOptions(fix_output='fixed.parquet'))  # a view of the file
sorted_only = table.fix(
    options=gpio.CheckOptions(checks=["spatial"], fix_output='sorted.parquet')
)
```

#### Path-level checks

`gpio.check_all`, `check_compression`, `check_row_groups`, `check_bbox`,
`check_spatial`, `check_spatial_pushdown`, `check_bloom_filters`,
`check_optimization` and `validate` take a path and the same options as the
matching CLI subcommand (and `Table` method), and return a `CheckResult`
with `source_path` set. They check one file: a directory or glob raises
`InvalidParameterError`, and `gpio check <cmd>` handles a multi-file run. A
remote URL is read in place. The `Table` methods call these on the file they
were read from, so for a local file that has not changed since it was read,
`gpio.check_x(path)` and `gpio.read(path).check_x()` agree. A `Table` read from
a remote URL (or derived, or whose file changed) is checked on a temporary
local rewrite of its rows, so its verdict describes that rewrite, not the
remote file.
Each gives the verdict and categories `gpio check <cmd>` gives on the same file,
with the same defaults; a file that is not GeoParquet fails, as there.
`check_spatial_pushdown` and `check_bloom_filters` have no CLI subcommand: they
answer as the pushdown block of `gpio check spatial` and the bloom-filter block
of `gpio check all`. Three `Table` methods run less than their path function:
`Table.check()` runs the structure checks only (`gpio.check_all` adds spatial
order and spec), `Table.check_spatial()` runs spatial order only
(`gpio.check_spatial` adds pushdown readiness), and
`Table.check_spatial_pushdown()` returns the unjudged measurement, so a single
row group or a native-geo file without a bbox column does not pass there.

```python
result = gpio.check_compression('data.parquet')
result = gpio.check_row_groups('data.parquet', options=gpio.CheckOptions(profile='web'))
result = gpio.validate('data.parquet', version='1.1', skip_data_validation=True)
```

#### `check_optimization()`

Evaluate spatial query optimization across five factors (native geo types, geo bbox stats, spatial sorting, row group size, ZSTD compression). Returns a score from 0 to 5.

```python
result = table.check_optimization()
details = result.to_dict()
print(f"Score: {details['score']}/5 - {details['level']}")
```

#### `check_spatial_pushdown()`

Check spatial filter pushdown readiness by analyzing row group bounding box overlap.

```python
result = table.check_spatial_pushdown()
details = result.to_dict()
print(f"Skip rate: {details['estimated_skip_rate']}")
print(f"Bbox area ratio: {details['avg_bbox_area_ratio']}")
```

#### `check_bloom_filters()`

Check bloom filter presence across columns.

```python
result = table.check_bloom_filters()
details = result.to_dict()
```

#### `Table.explain_analyze(file_path, query=None)`

Run DuckDB EXPLAIN ANALYZE on a query against a Parquet file. This is a classmethod, not an instance method.

```python
result = Table.explain_analyze('data.parquet')
print(result)

# Custom query
result = Table.explain_analyze(
    'data.parquet',
    query="SELECT * FROM read_parquet({file}) WHERE id > 10"
)
```

#### `validate(version=None)`

Validate against GeoParquet specification.

```python
result = table.validate()
if result.passed():
    print(f"Valid GeoParquet {table.geoparquet_version}")

# Validate against specific version
result = table.validate(version='1.1')
```

#### `upload(destination, *, compression=None, compression_level=None, row_group_size_mb=None, row_group_rows=None, geoparquet_version=None, remote=None, ...)`

Write and upload the table to cloud object storage (S3, GCS, Azure).

```python
# Upload to S3
gpio.read('input.parquet') \
    .add_bbox() \
    .sort_hilbert() \
    .upload('s3://bucket/data.parquet')

# Upload with AWS profile
table.upload('s3://bucket/data.parquet', remote=gpio.RemoteOptions(profile='my-aws-profile'))

# Upload to S3-compatible storage (MinIO, source.coop)
table.upload(
    's3://bucket/data.parquet',
    remote=gpio.RemoteOptions(
        s3_endpoint='minio.example.com:9000',
        s3_use_ssl=False,
    ),
)

# Upload to GCS
table.upload('gs://bucket/data.parquet')

# Upload as GeoParquet 2.0
table.upload('s3://bucket/data.parquet', geoparquet_version='2.0')

# Preview the upload (prints source, size, destination, target key)
table.upload('s3://bucket/dataset/', dry_run=True)
```

A destination ending in `/` names the object after the file the Table was read
from; a Table built in memory or derived by an operation needs a full object key.

#### `create_pmtiles(output, backend="tylertoo", tylertoo_args=None, layer=None, min_zoom=None, max_zoom=None, bbox=None, where=None, include_cols=None, ...)`

Tile the table into a PMTiles archive with the bundled pre-1.0 tylertoo tiler. Takes the options of
`ops.create_pmtiles` except `profile`. A Table still a view of its source file
tiles that file; otherwise the rows go through a scratch file that is removed
afterwards.

```python
gpio.read('buildings.parquet').create_pmtiles('buildings.pmtiles', max_zoom=14)
```

tylertoo defaults to max zoom 14, a 500 KiB compressed cap and a 2 MiB raw cap,
and thins features by zoom. Use `backend="tippecanoe"` to retain the previous
defaults. Omitted backend-specific settings are `None`; unsupported explicit
settings raise `InvalidParameterError`. `tylertoo_args=["--verbatim"]` passes
native controls unchanged. Empty input errors with tylertoo. See the
[CLI and Python tiling guide](../guide/geojson.md#using-gpio-pmtiles-built-in)
for mappings, staging and output differences, and
[tylertoo issues](https://github.com/geoparquet-io/tylertoo/issues) for tiler problems.

#### `create_pmtiles_pyramid(output, backend='tylertoo', levels=None, bands=None, max_tile_kb=500, layer_mode='grouped', ...)`

Build a zoom-banded PMTiles pyramid from an aggregate table. Takes the options of
`ops.create_pmtiles_pyramid`. Read from the aggregate file, it reuses that file's
overview siblings; missing levels are built in the run's scratch. tylertoo picks
the base band's top zoom from the cell size unless `max_zoom` is given; `backend="tippecanoe"` keeps the
previous output and needs tippecanoe and tile-join.

```python
gpio.read('cells.parquet').create_pmtiles_pyramid('cells.pmtiles')
```

## Converting Other Formats

### Reading Other Formats (to GeoParquet)

Use `gpio.convert()` to load GeoPackage, Shapefile, GeoJSON, FlatGeobuf, or CSV files:

```python
import geoparquet_io as gpio

# Convert GeoPackage
table = gpio.convert('data.gpkg')

# Convert Shapefile
table = gpio.convert('data.shp')

# Convert GeoJSON
table = gpio.convert('data.geojson')

# Convert CSV with WKT geometry
table = gpio.convert('data.csv', wkt_column='geometry')

# Convert CSV with lat/lon columns
table = gpio.convert('data.csv', lat_column='latitude', lon_column='longitude')

# Convert from S3 with authentication
table = gpio.convert('s3://bucket/data.gpkg', remote=gpio.RemoteOptions(profile='my-aws'))

# Name the text encoding of a source that cannot say (a DBF without .cpg, a Latin-1 CSV)
table = gpio.convert('ehak.shp', encoding='ISO-8859-1')
table = gpio.convert('tokyo.shp', encoding='CP932')  # Shift_JIS attribute table

# Drop Z/M so a 3D source becomes 2D geometry
table = gpio.convert('etak_3d.shp', force_2d=True)
```

`geometry_column` is a *request*, and the returned `Table` carries the name
actually used — read it off `table.geometry_column` rather than assuming. A
tabular source (`wkt_column`, or `lat_column`/`lon_column`) honours the request,
because it aliases the geometry it builds; if a column the source carries through
already has that name, the built one moves aside to `<name>_1` with a warning. A
spatial source (GeoPackage, Shapefile, GeoJSON, FlatGeobuf, FileGDB) cannot
honour it, so the table comes back with `geometry`, or with `geometry_1` (or the
first free number) when the source has an attribute called `geometry`, which keeps its name ([#1176](https://github.com/geoparquet/geoparquet-io/issues/1176)).

```python
# Honoured: the geometry is built here, so it can take the name
table = gpio.convert('pts.csv', lat_column='lat', lon_column='lon',
                     geometry_column='geom')
table.geometry_column   # 'geom'

# A GeoPackage's geometry is read, not built: the name is reported back
table = gpio.convert('data.gpkg', geometry_column='geom')
table.geometry_column   # 'geometry'
```

Unlike the CLI `convert` command, the Python API does NOT apply Hilbert sorting by default. Chain `.sort_hilbert()` explicitly if you want spatial ordering:

```python
# Full conversion workflow
gpio.convert('data.shp') \
    .add_bbox() \
    .sort_hilbert() \
    .write('output.parquet')
```

### Writing to Other Formats (from GeoParquet)

The `Table.write()` method supports multiple output formats with automatic format detection:

```python
import geoparquet_io as gpio

# Read GeoParquet
table = gpio.read('data.parquet')

# Write to different formats (auto-detected from extension)
table.write('output.gpkg')      # GeoPackage
table.write('output.fgb')       # FlatGeobuf
table.write('output.csv')       # CSV with WKT
table.write('output.shp')       # Shapefile
table.write('output.geojson')   # GeoJSON

# Or specify format explicitly
table.write('output.dat', format='csv')
```

#### Format-Specific Options

**GeoPackage:**

```python
table.write('output.gpkg',
           layer_name='buildings',  # Custom layer name
           overwrite=True)          # Overwrite existing file
```

**Shapefile:**

```python
table.write('output.shp',
           encoding='ISO-8859-1',  # Custom encoding (default: UTF-8)
           overwrite=True)
```

!!! warning "Shapefile Limitations"
    Shapefiles have significant limitations:

    - Column names truncated to 10 characters
    - File size limit of 2GB
    - Limited data type support
    - Creates multiple files (.shp, .shx, .dbf, .prj)

    Consider using GeoPackage or FlatGeobuf for new projects.

**CSV:**

```python
table.write('output.csv',
           include_wkt=True,    # Include WKT geometry (default)
           include_bbox=False)  # Exclude bbox column
```

**Row filters (GeoPackage, FlatGeobuf, CSV):**

GeoPackage, FlatGeobuf and CSV writes can filter rows on the way through, with
the same semantics as `gpio extract`. A `bbox` prunes on the table's bbox
covering column when it has one.

```python
table.write('subset.gpkg', bbox=(-0.5, 10.0, 0.5, 11.0))     # bounding box
table.write('subset.fgb', geometry='POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))')
table.write('subset.csv', where="name IS NOT NULL")           # DuckDB WHERE
```

**GeoJSON:**

```python
table.write('output.geojson',
           precision=5,             # Coordinate precision (default: 7)
           write_bbox=True,         # Include bbox for each feature
           id_field='osm_id',       # Use field as feature ID
           pretty=True,             # Pretty-print JSON
           keep_crs=False)          # Reproject to WGS84 (default)
```

#### Using ops Functions for Format Conversion

For functional-style programming, use `ops.convert_to_*()` functions:

```python
from geoparquet_io import ops
import pyarrow.parquet as pq

# Read Arrow table
table = pq.read_table('data.parquet')

# Convert to various formats
ops.convert_to_geopackage(table, 'output.gpkg', layer_name='features')
ops.convert_to_flatgeobuf(table, 'output.fgb')
ops.convert_to_csv(table, 'output.csv', include_wkt=True)

# Filter rows on the way through (GeoPackage, FlatGeobuf, CSV)
ops.convert_to_geopackage(table, 'subset.gpkg', bbox=(-0.5, 10.0, 0.5, 11.0))
ops.convert_to_csv(table, 'subset.csv', where="name IS NOT NULL")
ops.convert_to_shapefile(table, 'output.shp', encoding='UTF-8')
ops.convert_to_geojson(table, 'output.geojson', precision=7)
```

## Reading Partitioned Data

Use `gpio.read_partition()` to read Hive-partitioned datasets:

```python
import geoparquet_io as gpio

# Read from a partitioned directory
table = gpio.read_partition('partitioned_output/')

# Read with glob pattern
table = gpio.read_partition('data/quadkey=*/*.parquet')

# Allow schema differences across partitions
table = gpio.read_partition('output/', allow_schema_diff=True)
```

## Method Chaining

All transformation methods return a new `Table`, enabling fluent chains:

```python
result = gpio.read('input.parquet') \
    .extract(limit=10000) \
    .add_bbox() \
    .add_quadkey(resolution=12) \
    .sort_hilbert()

result.write('output.parquet')
```

## Pure Functions (ops module)

For integration with other Arrow workflows, use the `ops` module which provides pure functions:

```python
import pyarrow.parquet as pq
from geoparquet_io.api import ops

# Read with PyArrow
table = pq.read_table('input.parquet')

# Apply transformations
table = ops.add_bbox(table)
table = ops.add_quadkey(table, resolution=12)
table = ops.sort_hilbert(table)

# Write with PyArrow
pq.write_table(table, 'output.parquet')
```

> **Note:** `pq.write_table()` may not preserve all GeoParquet metadata (such as the `geo` key with CRS and geometry column info). For proper metadata preservation, wrap the result in `Table(table).write('output.parquet')` or use `write_parquet_with_metadata()` from `geoparquet_io.core.write_funnels`. The fluent API's `.write()` method is recommended.
>
> gpio reads a geometry type that names no CRS as OGC:CRS84. PyArrow 27 and later drop an unknown CRS (`srid:0`) from the type when `pq.read_table()` reads it, so read such a file with `gpio.read()`. They also write a type that names no CRS as `srid:0`. gpio warns when a type names no CRS and one of the first 1000 rows has a coordinate beyond 360. A placeholder such as -999 also triggers the warning.

Partitioning is the exception to the `table in -> table out` shape: like the CLI it
writes a *directory*, so `ops.partition_by_*` takes the table plus an output
directory and returns the run's statistics -- the same
`{'output_dir': str, 'file_count': int, 'hive': bool}` dict from every scheme.

```python
import pyarrow.parquet as pq
from geoparquet_io.api import ops

table = pq.read_table('input.parquet')

# An explicit resolution, or auto=True -- gpio never guesses one for you
stats = ops.partition_by_h3(table, 'output/', resolution=7)
stats = ops.partition_by_a5(table, 'output/', auto=True, target_rows=50000)

# Non-spatial schemes return the same dict
stats = ops.partition_by_string(table, 'output/', column='region', hive=True)
stats = ops.partition_by_admin(table, 'output/', levels=['country'])

print(f"Created {stats['file_count']} files")
```

### Sub-partitioning a directory

`gpio partition <index> <dir>/ --min-size` is the other half of the partition
commands: it walks a *directory*, splits every file over a size threshold into a
sibling `<file>_<index>/` directory, and with `--in-place` removes each original
once its sub-partitions hold every row it had. That is the step you reach for
when partitioning by country or by a string column has left a few oversized
files.

Its unit of work is a directory on disk, not an in-memory table, so it is not a
`Table` method. It is an `ops` function over a path — one per index, named after
the command it mirrors:

```python
from geoparquet_io.api import ops

# Split every file over 100MB into H3 sub-partitions, removing the originals
result = ops.sub_partition_by_h3(
    'by_country/', min_size='100MB', resolution=7, in_place=True
)
print(f"{result['processed']} file(s) sub-partitioned")

# Or see what would happen, writing and deleting nothing
plan = ops.sub_partition_by_a5('by_country/', min_size='100MB', auto=True, preview=True)
for candidate in plan['candidates']:
    print(f"{candidate['path']} -> {candidate['output_dir']}/")
```

The return value is a dict with `processed`, `skipped`, `errors`, `candidates`
(the files the threshold selected, with sizes and destinations) and `preview`.

- `min_size` takes the CLI's `'100MB'` spelling (MB/GB are powers of 1000, MiB/GiB of 1024) or a plain byte count.
- A file whose sub-partitions do not hold exactly its rows, for example because an
  earlier run left files there, keeps its original and is reported in `errors`.
  Rows with a NULL or empty geometry are in a partition of their own.
- Any per-file failure raises `PartitionError` once the run finishes, so a
  partial run is never read as a complete one. `exc.result` carries the run dict,
  including the files that succeeded.
- `ops.sub_partition_by_quadkey` takes two resolutions, like the command it
  mirrors: `resolution=` builds the cell column and `partition_resolution=` is
  the prefix length the sub-partitions are split on. Pass both, or `auto=True`.
- `column_name=` and `output_dir=` are refused: in directory mode each file gets
  its own sibling directory and the default index column name. Partition a single
  file with `ops.partition_by_<index>` if you need to control those.
- `ops.sub_partition_by_s2` uses the `geography` DuckDB community extension,
  which gpio installs on first use; where that extension cannot load it raises
  `ExtensionUnavailableError` before touching a file, like every other S2
  entry point.

### Available Functions

| Function | Description |
|----------|-------------|
| `ops.add_bbox(table, column_name='bbox', geometry_column=None)` | Add bounding box column |
| `ops.add_bbox_metadata(table, bbox_column='bbox', geometry_column=None)` | Add `covering` metadata for an existing bbox column |
| `ops.add_stac_metadata_table(table, collection, version='1.1.0')` | Set the `stac-geoparquet` key on a table's schema metadata |
| `ops.add_stac_metadata(parquet_file, collection, version='1.1.0', output_file=None, overwrite=False)` | Write the `stac-geoparquet` key into a written file's footer |
| `ops.add_quadkey(table, column_name='quadkey', resolution=13, use_centroid=False, geometry_column=None)` | Add quadkey column |
| `ops.add_h3(table, column_name='h3_cell', resolution=9, geometry_column=None)` | Add H3 cell column |
| `ops.add_a5(table, column_name='a5_cell', resolution=15, geometry_column=None)` | Add A5 cell column |
| `ops.add_s2(table, column_name='s2_cell', level=13, geometry_column=None)` | Add S2 cell column |
| `ops.add_geometry_metrics(table, vecorel=True)` | Add geodesic area and perimeter columns |
| `ops.add_admin_divisions(table, dataset='gaul', levels=None, vecorel=False)` | Add admin division columns via spatial join |
| `ops.add_kdtree(table, column_name='kdtree_cell', iterations=None, sample_size=100000, geometry_column=None, auto=False, target_rows=120000)` | Add KD-tree cell column |
| `ops.sort_hilbert(table, geometry_column=None)` | Reorder by Hilbert curve |
| `ops.sort_str(table, geometry_column=None, tile_size=49152)` | Reorder with Sort-Tile-Recursive ordering (`tile_size` picks the strip count) |
| `ops.sort_column(table, column, descending=False)` | Sort by column(s) |
| `ops.sort_quadkey(table, column_name='quadkey', resolution=13, use_centroid=False, remove_column=False)` | Sort by quadkey |
| `ops.reproject(table, target_crs='EPSG:4326', source_crs=None, geometry_column=None, assume_crs84=False)` | Reproject geometry (`assume_crs84` treats an unknown/null CRS as OGC:CRS84) |
| `ops.extract(table, columns=None, exclude_columns=None, bbox=None, where=None, limit=None, geometry_column=None)` | Filter columns/rows |
| `ops.from_bigquery(table_id, project=None, credentials_file=None, where=None, bbox=None, bbox_mode='auto', bbox_threshold=500000, limit=None, columns=None, exclude_columns=None)` | Read BigQuery table (`None`/`[]` selects every column; a blank entry in the list raises) |
| `ops.from_arcgis(service_url, token=None, where='1=1', bbox=None, include_cols=None, exclude_cols=None, limit=None, max_workers=1, output_crs=None, max_allowable_offset=None, repair_geometry=True, timeout=60.0, batch_size=None)` | Fetch ArcGIS Feature Service (`batch_size` lowers the page size for layers the server cannot serialize a full page of) |
| `ops.convert_to_geojson(table, output, precision=7, write_bbox=False, id_field=None)` | Convert to GeoJSON |
| `ops.convert_to_geopackage(table, output, layer_name=None, overwrite=False, bbox=None, geometry=None, where=None, use_first_geometry=False)` | Convert to GeoPackage, optionally filtering rows |
| `ops.convert_to_flatgeobuf(table, output, bbox=None, geometry=None, where=None, use_first_geometry=False)` | Convert to FlatGeobuf, optionally filtering rows |
| `ops.convert_to_csv(table, output, include_wkt=True, include_bbox=True, bbox=None, geometry=None, where=None, use_first_geometry=False)` | Convert to CSV, optionally filtering rows |
| `ops.convert_to_shapefile(table, output, encoding='UTF-8', overwrite=False)` | Convert to Shapefile |
| `ops.from_wfs(service_url, typename, version='auto', bbox=None, limit=None, max_workers=1, page_size=100000, auto_tile=True, ...)` | Fetch from WFS service |
| `ops.from_wfs_layers(service_url, typenames, output_dir, parallel_layers=1, max_workers=1, page_size=100000, ...)` | Fetch multiple WFS layers to directory |
| `ops.create_overviews(input_parquet, levels=None, max_tile_kb=500, bytes_per_cell=None, cell_column=None, scheme=None, output_dir=None, force=False, ...)` | Build coarser overview levels from an aggregate file; an unset ZSTD level resolves to the process default 9 |
| `ops.create_overview_file(input_parquet, overview_out, levels=None, cell_detail=None, explicit_gsd=None, output_dir=None, force=False, ...)` | Assemble the overview ladder into one levelled GeoParquet (tylertoo overviews format) |
| `ops.create_pmtiles(input_path, output_path, backend="tylertoo", tylertoo_args=None, layer=None, min_zoom=None, max_zoom=None, bbox=None, where=None, include_cols=None, chunks=None, temporary_directory=None, ...)` | Tile GeoParquet with bundled tylertoo; select `backend="tippecanoe"` for legacy defaults and `chunks` (also needs tile-join) |
| `ops.create_pmtiles_pyramid(input_path, output_path, backend="tylertoo", levels=None, max_tile_kb=500, layer_mode='grouped', include_features=False, features_source=None, max_zoom=None, temporary_directory=None, memory_limit=None, ...)` | Build a zoom-banded multi-level PMTiles archive from an aggregate file |
| `ops.partition_by_h3(table, output_dir, resolution=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_h3_column=None, overwrite=False, geometry_column=None)` | Partition into a directory by H3 cell |
| `ops.partition_by_a5(table, output_dir, resolution=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_a5_column=None, overwrite=False, geometry_column=None)` | Partition into a directory by A5 cell |
| `ops.partition_by_s2(table, output_dir, level=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_s2_column=None, overwrite=False, geometry_column=None)` | Partition into a directory by S2 cell |
| `ops.partition_by_quadkey(table, output_dir, resolution=None, partition_resolution=None, auto=False, target_rows=100000, max_partitions=10000, compression='ZSTD', hive=False, keep_quadkey_column=None, overwrite=False, geometry_column=None)` | Partition into a directory by quadkey |
| `ops.partition_by_kdtree(table, output_dir, iterations=None, auto=False, target_rows=120000, hive=False, keep_kdtree_column=None, overwrite=False, compression='ZSTD', compression_level=None, geometry_column=None)` | Partition into a directory by KD-tree cell |
| `ops.partition_by_string(table, output_dir, column, chars=None, hive=False, overwrite=False, compression='ZSTD', compression_level=None, geometry_column=None)` | Partition into a directory by string column value |
| `ops.partition_by_admin(table, output_dir, dataset='gaul', levels=None, hive=False, overwrite=False, vecorel=False, compression='ZSTD', compression_level=None, geometry_column=None)` | Partition into a directory by administrative boundaries |
| `ops.sub_partition_by_h3(directory, min_size, resolution=None, auto=False, in_place=False, preview=False, hive=False, overwrite=False, force=False, skip_analysis=False, compression='ZSTD', compression_level=None, ...)` | Split every file in a directory over `min_size` into H3 sub-partitions |
| `ops.sub_partition_by_a5(directory, min_size, resolution=None, auto=False, in_place=False, preview=False, ...)` | Split every file in a directory over `min_size` into A5 sub-partitions |
| `ops.sub_partition_by_quadkey(directory, min_size, resolution=None, partition_resolution=None, use_centroid=False, auto=False, in_place=False, preview=False, ...)` | Split every file in a directory over `min_size` into quadkey sub-partitions (pass both resolutions, or `auto=True`) |
| `ops.sub_partition_by_s2(directory, min_size, level=None, auto=False, in_place=False, preview=False, ...)` | Split every file in a directory over `min_size` into S2 sub-partitions |
| `ops.simplify(table, tolerance, coverage=False, preserve_topology=True, simplify_boundary=True, threads=None, geometry_column=None, drop_empty=False, simplify_crs=None)` | Simplify geometries with coarsen (requires the `simplify` extra; `coverage=True` preserves shared edges) |
| `ops.polygonize(input_raster, band=1, values=None, value_column='value', nodata=None, use_mask=True, verbose=False, repair_geometry=True)` | Polygonize a categorical raster band (requires the `raster` extra, Python 3.12+). `repair_geometry=False` skips repairing the tracer's self-touching rings, which is much faster and still reports the count |
| `ops.contour(input_raster, levels=None, interval=None, base=0.0, band=1, nodata=None, min_column='min', max_column='max')` | Extract filled contour bands from a raster band (requires the `raster` extra, Python 3.12+) |
| `ops.get_row_group_geo_stats(parquet_file)` | Per-row-group geo bbox statistics |
| `ops.preview_bbox_filter(parquet_file, bbox, geometry_column=None)` | Preview the row groups a bbox read would touch, with estimated rows/bytes, before reading |
| `ops.compression_stats(path)` | Per-column compression ratios |
| `ops.explain_analyze(file_path, query=None)` | DuckDB EXPLAIN ANALYZE query plan |

## Pipeline Composition

Use `pipe()` to create reusable transformation pipelines:

```python
from geoparquet_io.api import pipe, read

# Define a reusable pipeline
preprocess = pipe(
    lambda t: t.add_bbox(),
    lambda t: t.add_quadkey(resolution=12),
    lambda t: t.sort_hilbert(),
)

# Apply to any table
result = preprocess(read('input.parquet'))
result.write('output.parquet')

# Or with ops functions
from geoparquet_io.api import ops

transform = pipe(
    lambda t: ops.add_bbox(t),
    lambda t: ops.add_quadkey(t, resolution=10),
    lambda t: ops.extract(t, limit=1000),
)

import pyarrow.parquet as pq
table = pq.read_table('input.parquet')
result = transform(table)
```

## Performance

The Python API provides the best performance because:

1. **No file I/O**: Data stays in memory as Arrow tables
2. **Zero-copy**: Arrow's columnar format enables efficient operations
3. **DuckDB backend**: Spatial operations use DuckDB's optimized engine

Benchmark comparison (75MB file, 400K rows):

| Approach | Time | Speedup |
|----------|------|---------|
| File-based CLI | 34s | baseline |
| Piped CLI | 16s | 53% faster |
| Python API | 7s | 78% faster |

## Integration with PyArrow

The API integrates seamlessly with PyArrow:

```python
import pyarrow.parquet as pq
import geoparquet_io as gpio
from geoparquet_io.api import Table

# From PyArrow Table
arrow_table = pq.read_table('input.parquet')
table = Table(arrow_table)
result = table.add_bbox().sort_hilbert()

# The table states no CRS, and you know it
table = Table(arrow_table, crs='EPSG:5070')

# To PyArrow Table
arrow_result = result.to_arrow()

# Use with PyArrow operations
filtered = arrow_result.filter(arrow_result['population'] > 1000)
```

## Advanced: Direct Core Function Access

For power users who need direct access to core functions (e.g., for custom pipelines or when you need file-based operations without the Table wrapper):

```python
from geoparquet_io.core.add.bbox import add_bbox_column
from geoparquet_io.core.hilbert_order import hilbert_order

# File-based operations
add_bbox_column(
    input_parquet="input.parquet",
    output_parquet="output.parquet",
    bbox_column_name="bbox",
    verbose=True
)

hilbert_order(
    input_parquet="input.parquet",
    output_parquet="sorted.parquet",
    geometry_column="geometry",
    add_bbox_flag=True,
    verbose=True
)
```

See the sections below for all available functions.

> **Note:** The fluent API (`gpio.read()...`) is recommended for most use cases as it provides better ergonomics and in-memory performance. The core API is primarily useful for:
>
> - Integrating with existing file-based pipelines
> - When you need fine-grained control over function parameters
> - Building custom tooling around gpio

## Standalone Functions

### STAC Generation

Generate and validate STAC (SpatioTemporal Asset Catalog) metadata:

```python
from geoparquet_io import generate_stac, validate_stac

# Generate STAC Item for a single file
stac_path = generate_stac(
    'data.parquet',
    bucket='s3://my-bucket/data/'
)

# Generate STAC Collection for a directory
stac_path = generate_stac(
    'partitioned/',
    bucket='s3://my-bucket/data/',
    collection_id='my-dataset'
)

# With all options
stac_path = generate_stac(
    'data.parquet',
    output_path='custom.json',
    bucket='s3://my-bucket/data/',
    item_id='my-item',
    public_url='https://data.example.com/',
    overwrite=True,
    verbose=True
)

# Validate STAC
result = validate_stac('collection.json')
if result.passed():
    print("Valid STAC!")
else:
    for failure in result.failures():
        print(f"Issue: {failure}")
```

### CheckResult Class

All check and validate methods return a `CheckResult` object:

```python
from geoparquet_io import CheckResult

# Methods
result.passed()          # Returns True if all checks passed
result.verdict()         # "pass", "warning" or "failure" - what `gpio check` exits on
                         # (exit 1 on "failure"; `verdict() != "pass"` is --strict)
result.failures()        # Issues whose severity is "failure"
result.warnings()        # Issues whose severity is "warning" (advice)
result.recommendations() # List of recommendations
result.to_dict()         # Full results as dictionary

# Can be used as boolean
if result:
    print("Passed!")
```

### Row Group Geo Statistics

Inspect per-row-group bounding box statistics to verify spatial locality:

```python
from geoparquet_io.api.ops import get_row_group_geo_stats

# Get stats for each row group
stats = get_row_group_geo_stats('hilbert_sorted.parquet')

for rg in stats:
    print(f"Row group {rg['row_group_id']}: "
          f"{rg['num_rows']} rows, "
          f"bbox=[{rg['xmin']:.2f}, {rg['ymin']:.2f}, "
          f"{rg['xmax']:.2f}, {rg['ymax']:.2f}]")

# Works with both:
# - Native Parquet geo stats (GeoParquet 2.0, parquet-geo-only)
# - Bbox column statistics (files with a bbox column)
```

### Bbox Query Preview

Preview which row groups a bbox-filtered read would touch — and how many rows
and compressed bytes they hold — before reading any data. Useful for a real
progress bar or a size warning ahead of a large (remote) read:

```python
from geoparquet_io.api import ops

preview = ops.preview_bbox_filter(
    'https://example.com/places.parquet',
    bbox=(-122.5, 37.7, -122.3, 37.9),
)

if preview.has_estimate:
    print(f"{len(preview.row_groups)} of {preview.total_row_groups} row groups, "
          f"~{preview.est_rows} rows, ~{preview.est_bytes} bytes")
else:
    # The file has no usable per-row-group spatial statistics: the preview
    # says so instead of guessing. The total_* fields are still real.
    print(f"No estimate: {preview.reason} "
          f"(file holds {preview.total_rows} rows, {preview.total_bytes} bytes)")

# The estimate is an upper bound derived from the same statistics DuckDB
# prunes with, in the same order as get_row_group_geo_stats:
# - Native Parquet geo stats (stats_source == "native")
# - Bbox covering column chunk statistics (stats_source == "bbox_struct")
# A row group without statistics cannot be pruned, so it is counted.
```

## See Also

- [Command Piping](../guide/piping.md) - CLI piping for shell workflows
- [Examples](../examples/basic.md) - Python usage examples
- [Spatial Performance Guide](../concepts/spatial-indices.md) - Understanding bbox, sorting, and partitioning
