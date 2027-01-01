# Extracting Data

The `extract` command allows you to filter and subset GeoParquet files by columns, spatial extent, and attribute values. It's useful for creating smaller datasets, extracting regions of interest, or selecting specific attributes.

## Basic Usage

=== "CLI"

    <!-- doctest: menu -->
    ```bash
    # Extract all data (useful for format conversion or compression change)
    gpio extract input.parquet output.parquet

    # Extract with different compression
    gpio extract input.parquet output.parquet --compression GZIP
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Extract all data (useful for format conversion or compression change)
    gpio.read('input.parquet').write('output.parquet')

    # Extract with different compression
    gpio.read('input.parquet').write('output.parquet', compression='GZIP')
    ```

## Column Selection

### Including Specific Columns

Select only the columns you need. The geometry column and bbox column (if present) are automatically included unless explicitly excluded.

=== "CLI"

    ```bash
    # Extract only the id and name columns (plus geometry and bbox)
    gpio extract places.parquet subset.parquet --include-cols fsq_place_id,name
    ```

    ```bash
    # Extract multiple attribute columns
    gpio extract places.parquet subset.parquet --include-cols name,address,placemaker_url
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Extract only the id and name columns (plus geometry and bbox)
    gpio.read('places.parquet').extract(columns=['fsq_place_id', 'name']).write('subset.parquet')

    # Extract multiple attribute columns
    gpio.read('places.parquet').extract(
        columns=['name', 'address', 'placemaker_url']
    ).write('attributes.parquet')
    ```

Unknown column names are rejected up front: `extract()` names the missing column
rather than dropping it silently.

### Excluding Columns

Remove unwanted columns from the output:

=== "CLI"

    ```bash
    # Exclude a large or unnecessary column
    gpio extract data.parquet output.parquet --exclude-cols placemaker_url

    # Exclude multiple columns
    gpio extract data.parquet output2.parquet --exclude-cols placemaker_url,address
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Exclude a large or unnecessary column
    gpio.read('data.parquet').extract(exclude_columns=['placemaker_url']).write('output.parquet')

    # Exclude multiple columns
    gpio.read('data.parquet').extract(
        exclude_columns=['placemaker_url', 'address']
    ).write('output2.parquet')
    ```

### Combining Include and Exclude

You can combine both to control exactly which columns appear, including removing geometry or bbox columns:

=== "CLI"

    ```bash
    # Include specific columns but exclude geometry (for non-spatial export).
    # Exclude bbox too: it is a covering of the geometry that was just dropped,
    # and is otherwise added back automatically.
    gpio extract data.parquet output.parquet \
      --include-cols fsq_place_id,name,address \
      --exclude-cols geometry,bbox

    # Include columns but exclude bbox to save space
    gpio extract data.parquet output2.parquet \
      --include-cols fsq_place_id,name \
      --exclude-cols bbox
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Include specific columns but exclude geometry (for non-spatial export).
    # Exclude bbox too: it is a covering of the geometry that was just dropped,
    # and is otherwise added back automatically.
    gpio.read('data.parquet').extract(
        columns=['fsq_place_id', 'name', 'address'],
        exclude_columns=['geometry', 'bbox']
    ).write('output.parquet')

    # Include columns but exclude bbox to save space
    gpio.read('data.parquet').extract(
        columns=['fsq_place_id', 'name'],
        exclude_columns=['bbox']
    ).write('output2.parquet')
    ```

## Spatial Filtering

### Bounding Box Filter

Filter features by a rectangular bounding box. The bbox is specified as `xmin,ymin,xmax,ymax` in the same coordinate system as your data.

=== "CLI"

    ```bash
    # Extract features in San Francisco area (WGS84 coordinates)
    gpio extract places.parquet sf_places.parquet \
      --bbox -122.5,37.7,-122.3,37.8
    ```

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Extract from remote FIBOA dataset (projected coordinates)
    gpio extract https://data.source.coop/fiboa/data/si/si-2024.parquet slovenia_subset.parquet \
      --bbox 450000,50000,500000,100000

    # Extract from a source.coop building dataset (WGS84 coordinates)
    gpio extract https://data.source.coop/vida/google-microsoft-osm-open-buildings/geoparquet/by_country_s2/country_iso=AGO/2017612633061982208.parquet angola_subset.parquet \
      --bbox 13.0,-9.0,14.0,-8.0
    ```

=== "Python"

    <!-- doctest: skip="reads an example URL that is an illustration, not a live file" -->
    ```python
    import geoparquet_io as gpio

    # Extract features in San Francisco area (WGS84 coordinates)
    gpio.read('places.parquet').extract(bbox=(-122.5, 37.7, -122.3, 37.8)).write('sf_places.parquet')

    # Extract from remote FIBOA dataset (projected coordinates)
    gpio.read_partition('https://data.source.coop/fiboa/data/si/si-2024.parquet').extract(
        bbox=(450000, 50000, 500000, 100000)
    ).write('slovenia_subset.parquet')
    ```

!!! note "Remote file support"
    S3, GCS, Azure, and HTTPS URLs are supported via DuckDB's httpfs extension. A URL is used exactly as you paste it — gpio takes it as already percent-encoded and never re-encodes it. See the [Remote Files guide](remote-files.md) for credential configuration.

!!! note "Dotted S3 bucket names on DuckDB 1.5.x"
    An `s3://` URL whose bucket name contains dots, like
    `s3://us-west-2.opendata.source.coop/...`, fails on DuckDB 1.5.x with an
    SSL certificate error — the dotted name breaks virtual-host-style
    addressing (DuckDB 2.0 handles it). The `https://data.source.coop/...`
    form above reaches the same file over plain HTTPS and sidesteps the
    problem entirely, which is why it's used here instead of the `s3://`
    path ([#1365](https://github.com/geoparquet/geoparquet-io/issues/1365)).

**Across the antimeridian**: a longitude bbox with `xmin > xmax` wraps the
antimeridian (RFC 7946 5.2), so `170,-10,-170,10` keeps features on both sides
of 180°. The same rule applies to `gpio convert --bbox`, `extract bigquery` and
`extract carto`, and to `bbox=` in Python. `extract arcgis` and `extract wfs`
cannot send a wrapped bbox to the service and refuse it by name. Run one extract
on each side of 180° instead. Outside [-180, 180], `xmin > xmax` means the
corners are swapped, and the bbox is refused.

=== "CLI"

    ```bash
    gpio extract input.parquet pacific.parquet --bbox 170,-10,-170,10
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    gpio.read('input.parquet').extract(bbox=(170, -10, -170, 10)).write('pacific.parquet')
    ```

**CRS Awareness**: The tool detects coordinate system mismatches. If your bbox looks like lat/long coordinates but the data uses a projected CRS, you'll get a helpful warning showing the data's actual bounds.

!!! note "Metadata `bbox` and `geometry_types` describe the output"
    The GeoParquet metadata `bbox` and `geometry_types` are derived from the
    data, so `extract` recomputes them whenever the output is not a faithful
    copy of a single input file:

    - **A row filter** (`--bbox`, `--geometry`, `--where`, `--limit`) — both are
      recomputed over only the surviving rows rather than the full input extent.
      A filter that keeps zero rows omits `bbox` entirely (it is optional per
      spec).
    - **A glob or directory input** — the merged output describes *all* the
      inputs, not just the first file whose footer was read. (Carrying the first
      file's `bbox` would under-cover the merge, and conformant readers skip
      data outside a declared bbox.)
    - **A geometry repair** (`--repair-geometry`, on by default) that actually
      fixed a row — `ST_MakeValid` can change a geometry's type, so a repaired
      self-intersecting `Polygon` comes back a `MultiPolygon` and the input's
      `geometry_types` would under-declare the output. A repair pass that found
      nothing invalid changes no row and keeps the carried stats. A column that
      declares **non-planar edges** (`edges: spherical` in the `geo` metadata or
      a native `GEOGRAPHY` logical type) is never planar-repaired at all: planar
      validity is the wrong test there, and `ST_MakeValid` would collapse shapes
      that are valid on the sphere (a pole-enclosing ring, say) into line
      fragments. The repair and its invalid count are skipped with a warning —
      even when repair is requested explicitly — and the carried stats and
      `orientation` stay.
    - **`--exclude-cols`** — metadata that references a dropped column is
      pruned: excluding the `bbox` column drops the `covering` entry, and
      excluding the geometry column writes plain Parquet with no `geo` metadata
      at all. If another geometry column is kept, the bbox column that the
      excluded one's `covering` names is left out too, with a message, because
      readers would take it for the bbox of the other. Name it in `--include-cols`
      (`columns` in Python) to keep it. A `bbox` column that no `covering` names,
      as in every 1.0 file, stays: exclude it as well. The next gpio
      write of an output with such a `bbox` column declares it as the covering of
      the geometry left.

    An unfiltered, unrepaired, single-file column-only extract preserves the
    input's `bbox`/`geometry_types` unchanged.

    Arrow IPC pipes also keep each geometry column's CRS and edge interpolation,
    including native `GEOGRAPHY` inputs with no `geo` key. A receiving extract
    sees the spherical declaration before its repair decision, so passing data
    through another command does not enable planar repair. See
    [native geometry through a pipe](piping.md#native-geometry-through-a-pipe)
    for CLI and Python examples.

    Recomputing costs one extra aggregate pass over the (already filtered)
    query — on the order of 30% of a plain copy for a few million rows. Use
    `--verbose` to see when it runs.

## Merging Many Files Into One

A glob or directory input merges every matching file into a single output. That
merged file is usually the one later reads window into over and over, so it is
worth writing it with per-row-group spatial statistics — otherwise every later
`--bbox` read has to scan all of it.

`--geoparquet-version 2.0` does that in the *same* pass as the merge, using
Parquet's native geo types and their per-row-group `geo_bbox` statistics:

=== "CLI"

    ```bash
    # Two per-region inputs, standing in for a staging directory
    mkdir -p staged
    gpio extract data.parquet staged/west.parquet --bbox -180,-90,0,90
    gpio extract data.parquet staged/east.parquet --bbox 0,-90,180,90

    # Merge them and write GeoParquet 2.0 with native geo statistics — one pass.
    # A quoted glob works too ("staged/*.parquet"), but a directory needs no
    # quoting and so behaves the same in every shell.
    gpio extract staged merged.parquet --geoparquet-version 2.0

    # Every row group now declares its own bounds
    gpio inspect meta merged.parquet --geo-stats
    ```

=== "Python"

    ```python
    import os
    import geoparquet_io as gpio

    os.makedirs('staged', exist_ok=True)
    gpio.read('data.parquet').write('staged/west.parquet')

    # read() takes a directory (not a glob) and merges it
    gpio.read('staged').write('merged.parquet', geoparquet_version='2.0')
    ```

!!! note "Use the CLI for a large merge"
    The Table API materializes the whole merge in memory. The CLI streams it
    through DuckDB under `--write-memory`, which is what a merge measured in
    tens of gigabytes needs. The CLI also accepts a glob; `gpio.read()` takes a
    single file or a directory.

Without it, a merge of GeoParquet 1.x inputs writes 1.1, and if the inputs carry
no `bbox` covering column the merged file has no spatial statistics at all.
`extract` says so when that happens:

```text
Merging 219 files to GeoParquet 1.1 with no bbox covering column: the merged
file carries no per-row-group spatial statistics, so a later --bbox read has to
scan every row group. Consider --geoparquet-version 2.0 to enable native
geo_bbox row group statistics.
```

The alternative — merging first and converting the whole file to 2.0 afterwards
— reads and rewrites every byte a second time. On a 108 GB merge that second
pass cost about 30 minutes and a full extra write.

!!! note "The default version is unchanged"
    A merge of 1.x inputs still writes 1.1 unless you ask for 2.0. GeoParquet
    2.0 needs a reader that understands Parquet's native geo types, so `extract`
    points at the flag rather than switching for you.

### Geometry Filter

Filter features by intersection with any geometry, not just rectangles.

!!! note "CLI Only"
    Geometry filtering with arbitrary shapes is currently only available via the CLI.
    For rectangular regions, use the `bbox` parameter in Python.

<!-- doctest: menu -->
```bash
# Filter by inline WKT polygon
gpio extract data.parquet subset.parquet \
  --geometry "POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))"

# Filter by inline GeoJSON
gpio extract data.parquet subset.parquet \
  --geometry '{"type":"Polygon","coordinates":[[[0,0],[0,10],[10,10],[10,0],[0,0]]]}'
```

<!-- doctest: skip="needs boundary.geojson, which the harness does not seed" -->
```bash
# Filter by geometry from file
gpio extract data.parquet subset.parquet --geometry @boundary.geojson

# Filter by geometry from stdin (useful in pipelines)
cat boundary.geojson | gpio extract data.parquet subset.parquet --geometry -

# Extract buildings within city boundary
gpio extract buildings.parquet city_buildings.parquet \
  --geometry @city_boundary.geojson
```

**FeatureCollection Handling**: If your GeoJSON file contains multiple features, use `--use-first-geometry`:

<!-- doctest: skip="needs regions.geojson, which the harness does not seed" -->
```bash
gpio extract data.parquet subset.parquet \
  --geometry @regions.geojson \
  --use-first-geometry
```

## Attribute Filtering with WHERE

Use SQL WHERE clauses to filter by attribute values. This uses DuckDB SQL syntax.

### Simple WHERE Examples

=== "CLI"

    ```bash
    # Filter by string pattern
    gpio extract data.parquet output.parquet --where "name LIKE '%Hotel%'"
    ```

    <!-- doctest: skip="filters on 'population', a column the sample data does not have" -->
    ```bash
    # Filter by numeric value
    gpio extract data.parquet output.parquet --where "population > 10000"

    # Filter by string equality
    gpio extract data.parquet output.parquet --where "status = 'active'"

    # Filter by multiple conditions
    gpio extract data.parquet output.parquet \
      --where "population > 10000 AND area_km2 < 500"

    # Filter with IN clause
    gpio extract data.parquet output.parquet \
      --where "category IN ('restaurant', 'cafe', 'bar')"

    # Filter by date
    gpio extract data.parquet output.parquet \
      --where "updated_at >= '2024-01-01'"

    # Filter with NULL check
    gpio extract data.parquet output.parquet \
      --where "description IS NOT NULL"
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="filters on 'population', a column the sample data does not have" -->
    ```python
    # Filter by numeric value
    gpio.read('data.parquet').extract(where="population > 10000").write('output.parquet')

    # Filter by string equality
    gpio.read('data.parquet').extract(where="status = 'active'").write('output.parquet')

    # Filter by multiple conditions
    gpio.read('data.parquet').extract(where="population > 10000 AND area_km2 < 500").write('output.parquet')

    # Filter with IN clause
    gpio.read('data.parquet').extract(where="category IN ('restaurant', 'cafe', 'bar')").write('output.parquet')
    ```

### WHERE with Special Column Names

Column names containing special characters (like `:`, `-`, `.`) need to be quoted with double quotes in SQL. The shell escaping varies by platform.

**Simple approach (works in bash/zsh):**

<!-- doctest: skip="filters on 'crop:name', a column the sample data does not have" -->
```bash
# Column name with colon - use single quotes around the whole WHERE clause
gpio extract data.parquet output.parquet \
  --where '"crop:name" = '\''wheat'\'''
```

<!-- doctest: skip="filters on 'building-type', a column the sample data does not have" -->
```bash
# Column name with dash
gpio extract data.parquet output.parquet \
  --where '"building-type" = '\''residential'\'''

# Column name with dot
gpio extract data.parquet output.parquet \
  --where '"height.meters" > 50'
```

**Alternative escaping (more portable):**

<!-- doctest: skip="filters on 'crop:name', a column the sample data does not have" -->
```bash
# Use backslash escaping
gpio extract data.parquet output.parquet \
  --where "\"crop:name\" = 'wheat'"

# Multiple conditions with special column names
gpio extract data.parquet output.parquet \
  --where "\"crop:name\" = 'wheat' AND \"farm:organic\" = true"
```

**Real-world examples with the FIBOA dataset:**

<!-- doctest: network -->
```bash
# Extract wheat fields from Slovenia FIBOA data
gpio extract https://data.source.coop/fiboa/data/si/si-2024.parquet wheat_fields.parquet \
  --where '"hcat:name" = '\''winter_common_soft_wheat'\'''

# Extract large vineyards
gpio extract https://data.source.coop/fiboa/data/si/si-2024.parquet large_vineyards.parquet \
  --where '"crop:name_en" = '\''Vitis vinifera L.'\'' AND "metrics:area" > 50000'

# Extract specific crop types in a region
gpio extract https://data.source.coop/fiboa/data/si/si-2024.parquet crop_subset.parquet \
  --bbox 450000,50000,500000,100000 \
  --where '"hcat:name" IN ('\''winter_barley'\'', '\''spring_barley'\'')'
```

**Tips for WHERE clause escaping:**

1. **Single quotes for strings in SQL**: `'wheat'`, `'active'`
2. **Double quotes for column names in SQL**: `"crop:name"`, `"farm:organic"`
3. **Shell escaping**: Use `'\''` to escape single quotes within single-quoted strings
4. **Test with --dry-run**: Preview the query before executing

### WHERE with Numeric and Boolean Columns

<!-- doctest: skip="filters on 'area', a column the sample data does not have" -->
```bash
# Numeric comparisons
gpio extract data.parquet output.parquet --where "area > 1000"
gpio extract data.parquet output.parquet --where "height BETWEEN 10 AND 50"

# Boolean columns
gpio extract data.parquet output.parquet --where "is_validated = true"
gpio extract data.parquet output.parquet --where "active = false OR pending = true"

# Null checks
gpio extract data.parquet output.parquet --where "notes IS NULL"
gpio extract data.parquet output.parquet --where "updated_at IS NOT NULL"
```

### Complex WHERE Examples

<!-- doctest: menu -->
```bash
# String functions
gpio extract data.parquet output.parquet \
  --where "LOWER(name) LIKE '%park%'"

# Case-insensitive search
gpio extract data.parquet output.parquet \
  --where "name ILIKE '%hotel%'"
```

<!-- doctest: skip="filters on 'population', a column the sample data does not have" -->
```bash
# Combine multiple conditions
gpio extract data.parquet output.parquet \
  --where "population > 5000 AND (status = 'active' OR priority = 'high')"

# Math operations
gpio extract data.parquet output.parquet \
  --where "area_km2 / population < 0.001"
```

## Combining Filters

Combine column selection, spatial filtering, and WHERE clauses:

=== "CLI"

    <!-- doctest: skip="names columns the sample data does not have (rating)" -->
    ```bash
    # Extract specific columns in a bbox with attribute filter
    gpio extract places.parquet hotels.parquet \
      --include-cols name,address,rating \
      --bbox -122.5,37.7,-122.3,37.8 \
      --where "category = 'hotel' AND rating >= 4"
    ```

    <!-- doctest: network -->
    ```bash
    # Extract from remote file with all filter types
    gpio extract https://data.source.coop/fiboa/data/si/si-2024.parquet wheat_subset.parquet \
      --bbox 450000,50000,500000,100000 \
      --include-cols id,metrics:area,hcat:name \
      --where '"hcat:name" = '\''winter_common_soft_wheat'\'' AND "metrics:area" > 10000'

    # Extract buildings in area with specific attributes
    gpio extract https://data.source.coop/vida/google-microsoft-osm-open-buildings/geoparquet/by_country_s2/country_iso=AGO/2017612633061982208.parquet large_buildings.parquet \
      --bbox 13.0,-9.0,14.0,-8.0 \
      --where "area_in_meters > 1000"
    ```

=== "Python"

    <!-- doctest: skip="uses attribute columns the sample dataset does not carry" -->
    ```python
    import geoparquet_io as gpio

    # Extract specific columns in a bbox with attribute filter
    gpio.read('places.parquet').extract(
        columns=['name', 'address', 'rating'],
        bbox=(-122.5, 37.7, -122.3, 37.8),
        where="category = 'hotel' AND rating >= 4"
    ).write('hotels.parquet')
    ```

    <!-- doctest: network -->
    ```python
    import geoparquet_io as gpio

    # Extract from remote file with all filter types
    gpio.read_partition('https://data.source.coop/fiboa/data/si/si-2024.parquet').extract(
        columns=['id', 'metrics:area', 'hcat:name'],
        bbox=(450000, 50000, 500000, 100000),
        where='"hcat:name" = \'winter_common_soft_wheat\' AND "metrics:area" > 10000'
    ).write('wheat_subset.parquet')
    ```

## Limiting Results

Limit the number of rows extracted, useful for testing or sampling:

=== "CLI"

    ```bash
    # Extract first 1000 matching rows
    gpio extract data.parquet sample.parquet --limit 1000

    # Skip reading the input's total row count (one footer read per file)
    gpio extract data.parquet sample_nocount.parquet --limit 1000 --skip-count
    ```

    <!-- doctest: skip="filters on 'category', a column the sample data does not have" -->
    ```bash
    # Extract first 100 hotels in bbox
    gpio extract places.parquet hotels_sample.parquet \
      --bbox -122.5,37.7,-122.3,37.8 \
      --where "category = 'hotel'" \
      --limit 100
    ```

=== "Python"

    <!-- doctest: skip="filters on 'category', a column the sample data does not have" -->
    ```python
    import geoparquet_io as gpio

    # Extract first 1000 matching rows
    gpio.read('data.parquet').extract(limit=1000).write('sample.parquet')

    # Extract first 100 hotels in bbox
    gpio.read('places.parquet').extract(
        bbox=(-122.5, 37.7, -122.3, 37.8),
        where="category = 'hotel'",
        limit=100
    ).write('hotels_sample.parquet')
    ```

## Working with Remote Files

Extract supports remote files over HTTP/HTTPS and S3:

<!-- doctest: skip="needs cloud credentials" -->
```bash
# Extract from HTTP URL
gpio extract https://data.source.coop/fiboa/data/si/si-2024.parquet subset.parquet \
  --bbox 450000,50000,500000,100000

# Extract from S3 (uses AWS credentials)
gpio extract s3://my-bucket/data.parquet output.parquet \
  --where "category = 'important'"

# Extract from S3 with specific profile
gpio extract s3://my-bucket/data.parquet output.parquet \
  --aws-profile my-aws-profile \
  --bbox 0,0,10,10
```

## Extracting from BigQuery

Extract data directly from BigQuery tables to GeoParquet. BigQuery `GEOGRAPHY` columns are automatically converted to GeoParquet geometry with spherical edges.

### Basic Usage

=== "CLI"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```bash
    # Extract entire table
    gpio extract bigquery myproject.geodata.buildings output.parquet

    # Extract with row limit
    gpio extract bigquery myproject.geodata.buildings output.parquet --limit 10000
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    # Read from BigQuery
    table = gpio.Table.from_bigquery('myproject.geodata.buildings')
    table.write('output.parquet')

    # With limit
    table = gpio.Table.from_bigquery('myproject.geodata.buildings', limit=10000)
    ```

### Filtering Data

Apply filters that are pushed down to BigQuery for efficient querying:

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # WHERE filter (BigQuery SQL syntax)
    gpio extract bigquery myproject.geodata.buildings output.parquet \
      --where "area_sqm > 1000 AND building_type = 'commercial'"

    # Select specific columns
    gpio extract bigquery myproject.geodata.buildings output.parquet \
      --include-cols "id,name,geography,area_sqm"

    # Combined filters
    gpio extract bigquery myproject.geodata.buildings output.parquet \
      --include-cols "id,name,geography" \
      --where "updated_date > '2024-01-01'" \
      --limit 50000
    ```

=== "Python"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```python
    import geoparquet_io as gpio

    # With filtering
    table = gpio.Table.from_bigquery(
        'myproject.geodata.buildings',
        where="area_sqm > 1000",
        columns=['id', 'name', 'geography', 'area_sqm'],
        limit=50000
    )
    ```

### Spatial Filtering with Bounding Box

Filter data spatially using a bounding box:

=== "CLI"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```bash
    # Filter to San Francisco area
    gpio extract bigquery myproject.geodata.buildings output.parquet \
      --bbox -122.52,37.70,-122.35,37.82
    ```

=== "Python"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```python
    import geoparquet_io as gpio

    # Filter to San Francisco area
    table = gpio.Table.from_bigquery(
        'myproject.geodata.buildings',
        bbox="-122.52,37.70,-122.35,37.82"
    )
    ```

!!! note "Bbox format differences"
    `Table.from_bigquery()` accepts `bbox` as a string (e.g., `"-122.52,37.70,-122.35,37.82"`), while `Table.extract()` expects a tuple (e.g., `(-122.52, 37.70, -122.35, 37.82)`).

### Bbox Filtering Mode: Server vs Local

When you specify a `--bbox`, the spatial filter can be applied in two places:

1. **Server-side (BigQuery)**: The filter is pushed to BigQuery using `ST_INTERSECTS()`, so only matching rows are transferred
2. **Local (DuckDB)**: All data is fetched from BigQuery, then filtered locally in DuckDB

The `--bbox-mode` option controls this behavior:

| Mode | Description |
|------|-------------|
| `auto` | (Default) Automatically chooses based on table size |
| `server` | Always push spatial filter to BigQuery |
| `local` | Always filter locally in DuckDB |

#### Understanding the Tradeoffs

**Server-side filtering** is better for large tables because:

- Only matching rows are transferred, reducing data movement
- BigQuery's spatial indexing can accelerate the query
- Less memory usage locally

**Local filtering** is better for smaller tables because:

- Avoids the overhead of BigQuery's spatial function execution
- Uses DuckDB's efficient geometry routines once data is local
- More predictable performance for small datasets

The `--bbox-threshold` option sets the row count where `auto` mode switches from local to server filtering (default: 500,000 rows).

#### How Auto Mode Works

In `auto` mode, gpio checks the table's row count from BigQuery metadata:

- Tables **below** the threshold use local filtering
- Tables **at or above** the threshold use server-side filtering

This heuristic balances the overhead of spatial function execution against data transfer costs.

#### Examples

=== "CLI"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```bash
    # Force server-side filtering (good for very large tables)
    gpio extract bigquery myproject.geodata.global_buildings output.parquet \
      --bbox -122.52,37.70,-122.35,37.82 \
      --bbox-mode server

    # Force local filtering (good for small tables with complex geometries)
    gpio extract bigquery myproject.geodata.city_parks output.parquet \
      --bbox -122.52,37.70,-122.35,37.82 \
      --bbox-mode local

    # Adjust the threshold for auto mode (use server for tables > 100K rows)
    gpio extract bigquery myproject.geodata.buildings output.parquet \
      --bbox -122.52,37.70,-122.35,37.82 \
      --bbox-threshold 100000

    # Higher threshold (use server only for very large tables > 1M rows)
    gpio extract bigquery myproject.geodata.buildings output.parquet \
      --bbox -122.52,37.70,-122.35,37.82 \
      --bbox-threshold 1000000
    ```

=== "Python"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```python
    import geoparquet_io as gpio

    # Force server-side filtering
    table = gpio.Table.from_bigquery(
        'myproject.geodata.global_buildings',
        bbox="-122.52,37.70,-122.35,37.82",
        bbox_mode="server"
    )

    # Force local filtering
    table = gpio.Table.from_bigquery(
        'myproject.geodata.city_parks',
        bbox="-122.52,37.70,-122.35,37.82",
        bbox_mode="local"
    )

    # Custom threshold
    table = gpio.Table.from_bigquery(
        'myproject.geodata.buildings',
        bbox="-122.52,37.70,-122.35,37.82",
        bbox_threshold=100000
    )
    ```

#### When to Change the Defaults

Consider using `--bbox-mode server` when:

- Your table has millions of rows
- You're filtering to a small geographic area (high selectivity)
- Network bandwidth is limited

Consider using `--bbox-mode local` when:

- Your table has fewer than 500K rows
- You're filtering to a large area (low selectivity)
- The table contains complex geometries that are slow to test server-side

Consider adjusting `--bbox-threshold` when:

- You consistently work with tables of a certain size
- You've benchmarked and found a different crossover point for your data
- Your BigQuery pricing tier or network conditions differ from typical

### Views and Materialized Views

The BigQuery Storage Read API serves physical tables only. When the id names a
view, a materialized view or an external table, gpio sees BigQuery refuse the
read and runs a BigQuery **query job** instead -- there is no flag to set, and
the CLI and Python examples above work unchanged with a view's id.

What changes on a view:

- **It is billed by bytes scanned.** The columns you select, `--where`, a
  server-side `--bbox` and `--limit` all go into the query job, so BigQuery
  reads only the columns asked for and can prune partitions. An unfiltered read
  of a very large view can fail with "Response too large to return": filter it.
- **`--where` runs inside BigQuery, as GoogleSQL.** On a table DuckDB evaluates
  it. Only the subset both dialects read identically is accepted on a view:
  bare column names, plain single-quoted strings with no quote or backslash
  inside, and no comments. A double-quoted name is refused, because GoogleSQL
  reads `"name"` as a string literal. For anything more, use
  [`--sql`](#running-your-own-sql).
- **`--bbox-mode local` reads the whole view** and filters it in DuckDB; leave
  the default (`auto` filters a view server-side).
- `--dry-run` cannot tell a view from a table, so it shows the table form.

### Running Your Own SQL

`--where` can only add a predicate to `SELECT * FROM <table>`. When the
question needs more than that -- a window function, a join, a `GROUP BY`, a
`QUALIFY` -- give the whole statement with `--sql` instead. It runs as a
BigQuery query job and its result is what gets written.

=== "CLI"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```bash
    # Latest version of each item: no --where can express this
    gpio extract bigquery --project myproject output.parquet \
      --sql "SELECT * EXCEPT(rn) FROM (
               SELECT *, ROW_NUMBER() OVER (
                 PARTITION BY item_id ORDER BY version DESC) AS rn
               FROM \`myproject.geodata.items\`
               WHERE acquired_at >= TIMESTAMP('2025-09-01')
                 AND acquired_at <  TIMESTAMP('2025-09-02')
             ) WHERE rn = 1" \
      --geography-column geometry --geometry-format geojson
    ```

=== "Python"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```python
    import geoparquet_io as gpio

    table = gpio.Table.from_bigquery(
        sql="""
            SELECT * EXCEPT(rn) FROM (
              SELECT *, ROW_NUMBER() OVER (
                PARTITION BY item_id ORDER BY version DESC) AS rn
              FROM `myproject.geodata.items`
              WHERE acquired_at >= TIMESTAMP('2025-09-01')
                AND acquired_at <  TIMESTAMP('2025-09-02')
            ) WHERE rn = 1
        """,
        project='myproject',
        geography_column='geometry',
        geometry_format='geojson',
    )
    table.write('output.parquet')
    ```

Four things to know.

**It replaces the table source.** There is no `TABLE_ID`; the statement names
its own relations. `--project` becomes required, because the query job has to
be billed to a project and there is no table id to take one from.

**It is mutually exclusive with every query-shaping option** --
`--include-cols`, `--exclude-cols`, `--where`, `--bbox`, `--bbox-mode`,
`--bbox-threshold` and `--limit`. The statement already says which columns,
which rows and how many; a second, outer answer to the same question could
only disagree with it. Combining them is an error rather than a silent
precedence rule.

**It must be one read-only query.** The statement has to open with `SELECT`
or `WITH` and hold no second statement after a `;`. BigQuery runs whatever it
is handed, and it would run a `DELETE`, `CREATE` or `MERGE` while gpio is still
reading the schema, so those are refused before anything is sent.

**Filter inside the statement.** A query job materializes its entire result
before anything is read back, so an unfiltered `SELECT *` over a large
relation does not return slowly -- it fails outright with "Response too large
to return". This is also why `--limit` has nowhere useful to go: capping rows
the job has already built saves nothing.

The options that shape the *output file* all still apply:
`--geography-column`, `--geometry-format`, `--edges`, `--compression`,
`--row-group-size`, `--geoparquet-version`, `--overwrite` and the rest.

!!! tip "See the statement before you pay for it"
    `--dry-run` prints the query gpio would issue without connecting to
    BigQuery, and `--show-sql` prints it on a real run.

### Authentication

The command uses Google Cloud credentials in this order:

1. **--credentials-file**: Explicit service account JSON file
2. **GOOGLE_APPLICATION_CREDENTIALS**: Environment variable pointing to JSON file
3. **gcloud auth**: Application default credentials from `gcloud auth application-default login`

<!-- doctest: skip="needs cloud credentials" -->
```bash
# Using service account file
gpio extract bigquery myproject.geodata.table output.parquet \
  --credentials-file /path/to/service-account.json

# Using environment variable
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
gpio extract bigquery myproject.geodata.table output.parquet

# Using gcloud auth (for development)
gcloud auth application-default login
gpio extract bigquery myproject.geodata.table output.parquet
```

### Geometry Column Handling

#### Native GEOGRAPHY Columns

BigQuery `GEOGRAPHY` columns (native spatial type) are automatically detected and converted to GeoParquet geometry:

- GEOGRAPHY data is returned in WGS84 (EPSG:4326)
- Only native GEOGRAPHY-typed columns are auto-detected
- Use `--geography-column` to specify explicitly if the column has an unusual name

<!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
```bash
# Explicit geography column
gpio extract bigquery myproject.geodata.parcels output.parquet \
  --geography-column "parcel_boundary"
```

#### VARCHAR Columns (WKT/GeoJSON)

If your geometry is stored as text in a VARCHAR column (WKT or GeoJSON format), use `--geography-column` with `--geometry-format`:

=== "CLI"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```bash
    # Parse WKT geometry from VARCHAR column
    gpio extract bigquery myproject.dataset.table output.parquet \
      --geography-column geometry --geometry-format wkt

    # Parse GeoJSON geometry from VARCHAR column
    gpio extract bigquery myproject.dataset.table output.parquet \
      --geography-column geojson_col --geometry-format geojson
    ```

=== "Python"

    <!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
    ```python
    import geoparquet_io as gpio

    # Parse WKT geometry from VARCHAR column
    table = gpio.Table.from_bigquery(
        'myproject.dataset.table',
        geography_column='geometry',
        geometry_format='wkt'
    )
    table.write('output.parquet')
    ```

#### No Geometry Column

If no geometry column is found, the output is plain Parquet (not GeoParquet):

<!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
```bash
# Extract table without geometry - outputs plain Parquet
gpio extract bigquery myproject.dataset.plain_table output.parquet
```

### Spherical Edges

BigQuery GEOGRAPHY uses **spherical geodesic edges** (S2-based), meaning lines between points follow the shortest path on a sphere rather than planar straight lines. This is automatically reflected in the output GeoParquet metadata for native GEOGRAPHY columns:

```json
{
  "columns": {
    "geometry": {
      "edges": "spherical",
      "orientation": "counterclockwise"
    }
  }
}
```

**Edge interpretation defaults:**

| Geometry Source | Default Edges |
|-----------------|---------------|
| Native GEOGRAPHY column | `spherical` |
| VARCHAR column (WKT/GeoJSON) | `planar` (no edges metadata) |

You can override the default with `--edges`:

<!-- doctest: skip="queries a table that exists only in the reader's own warehouse" -->
```bash
# Force spherical edges for VARCHAR geometry
gpio extract bigquery myproject.dataset.table output.parquet \
  --geography-column geometry --geometry-format wkt --edges spherical

# Force planar edges for native GEOGRAPHY (unusual)
gpio extract bigquery myproject.dataset.table output.parquet \
  --edges planar
```

This ensures downstream tools correctly interpret the geometry edges. Most GIS tools assume planar edges by default, so the `edges: "spherical"` metadata is important for accurate analysis with native GEOGRAPHY data.

### Limitations

!!! warning "Important Limitations"

    **Views and External Tables Not Supported**

    The BigQuery Storage Read API cannot read from:

    - Logical views
    - Materialized views
    - External tables (e.g., tables backed by Cloud Storage)

    You must extract from native BigQuery tables. If you need data from a view,
    create a table from the view first:

    ```sql
    CREATE TABLE mydataset.mytable AS SELECT * FROM mydataset.myview;
    ```

Other limitations:

- **BIGNUMERIC columns**: Not supported (76-digit precision exceeds DuckDB's 38-digit limit)
- **Large results**: Consider using `--limit` and `--where` to reduce data transfer
- **`--write-memory` bounds the scan, not the write**: this command writes through
  PyArrow, so the value is applied as DuckDB's `memory_limit` on the connection
  running the BigQuery scan. It is not a cap on the command's peak memory — see
  [Write Strategies](write-strategies.md#explicit-memory-limits)

## Extracting from ArcGIS Feature Services

Extract data directly from ArcGIS REST Feature Services to GeoParquet. Features are downloaded with server-side filtering; CLI outputs default to ZSTD compression, bbox metadata, and Hilbert spatial ordering, while Python defaults are described below under Output Optimization.

`esriFieldTypeTimestampOffset` fields are stored as UTC timestamps with millisecond
precision. For example, `2003-01-25T14:35:00.927-08:00` becomes
`2003-01-25T22:35:00.927Z`. The instant is preserved; the original per-row
offset is not stored separately. A value without an offset is read as UTC.

### Basic Usage

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Extract from public ArcGIS Feature Service
    gpio extract arcgis https://services.arcgis.com/P3ePLMYs2RVChkJx/arcgis/rest/services/USA_Counties/FeatureServer/0 counties.parquet

    # Extract with row limit
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet --limit 1000
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    # Read from ArcGIS Feature Service
    table = gpio.extract_arcgis(
        service_url='https://services.arcgis.com/.../FeatureServer/0'
    )
    table.write('output.parquet')
    ```

### Server-Side Filtering

Filters are pushed to the ArcGIS server for efficient querying—only matching data is downloaded:

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # WHERE filter (server-side)
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --where "STATE_NAME = 'California'"

    # Bounding box filter (server-side)
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --bbox -122.5,37.5,-122.0,38.0

    # Select specific columns (server-side)
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --include-cols NAME,POPULATION,STATE_NAME

    # Combined filters
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --bbox -122.5,37.5,-122.0,38.0 \
      --where "POPULATION > 100000" \
      --include-cols NAME,POPULATION \
      --limit 500
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    # WHERE filter (server-side)
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        where="STATE_NAME = 'California'"
    )
    table.write("output.parquet")

    # Bounding box filter (server-side)
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        bbox=(-122.5, 37.5, -122.0, 38.0)
    )
    table.write("output.parquet")

    # Select specific columns (server-side)
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        include_cols="NAME,POPULATION,STATE_NAME"
    )
    table.write("output.parquet")

    # Combined filters
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        bbox=(-122.5, 37.5, -122.0, 38.0),
        where="POPULATION > 100000",
        include_cols="NAME,POPULATION",
        limit=500
    )
    table.write("output.parquet")
    ```

### Authentication

For protected services, provide credentials:

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Using direct token
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --token "your_arcgis_token"

    # Using token file
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --token-file /path/to/token.txt

    # Using username/password (generates token via ArcGIS REST API)
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --username myuser \
      --password mypassword

    # Enterprise portal authentication
    gpio extract arcgis https://enterprise.example.com/arcgis/rest/services/.../FeatureServer/0 output.parquet \
      --username myuser \
      --password mypassword \
      --portal-url https://enterprise.example.com/portal
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    # Using direct token
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        token="your_arcgis_token"
    )
    table.write("output.parquet")

    # Using token file
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        token_file="/path/to/token.txt"
    )
    table.write("output.parquet")

    # Using username/password (generates token via ArcGIS REST API)
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        username="myuser",
        password="mypassword"
    )
    table.write("output.parquet")

    # Enterprise portal authentication
    table = gpio.extract_arcgis(
        service_url="https://enterprise.example.com/arcgis/rest/services/.../FeatureServer/0",
        username="myuser",
        password="mypassword",
        portal_url="https://enterprise.example.com/portal"
    )
    table.write("output.parquet")
    ```

### Output Optimization

By default, ArcGIS extracts include bbox metadata and Hilbert spatial ordering for optimal query performance:

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Skip Hilbert ordering (faster extraction, less optimal queries)
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --skip-hilbert

    # Skip bbox column (smaller file, slower spatial filtering)
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --skip-bbox

    # Custom compression
    gpio extract arcgis https://services.arcgis.com/.../FeatureServer/0 output.parquet \
      --compression GZIP \
      --compression-level 6
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    # Skip Hilbert ordering (faster extraction, less optimal queries)
    # Python API does not apply Hilbert sorting by default - just don't chain .sort_hilbert()
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0"
    )
    table.write("output.parquet")

    # Skip bbox column (smaller file, slower spatial filtering)
    # Python API does not add bbox by default - just don't chain .add_bbox()
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0"
    )
    table.write("output.parquet")

    # Custom compression (equivalent to --compression GZIP --compression-level 6)
    # Pass compression and compression_level to table.write()
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0"
    )
    table.write("output.parquet", compression="GZIP", compression_level=6)
    ```

    !!! note "CLI vs Python API Defaults"
        The CLI applies Hilbert sorting and bbox by default (use `--skip-hilbert` and `--skip-bbox` to disable).
        The Python API does NOT apply these by default—chain `.sort_hilbert()` and `.add_bbox()` explicitly if needed.

### Output CRS

By default, `gpio extract arcgis` fetches GeoJSON from the server and outputs WGS84 (CRS84). Use `--output-crs` to preserve the layer's native coordinate reference system or request a specific CRS instead.

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Preserve the layer's native CRS (fetches EsriJSON with the layer's advertised SR)
    gpio extract arcgis "https://services.arcgis.com/.../FeatureServer/0" out.parquet \
      --output-crs native

    # Request a specific CRS (fetches EsriJSON with outSR set to EPSG:25830)
    gpio extract arcgis "https://services.arcgis.com/.../FeatureServer/0" out.parquet \
      --output-crs EPSG:25830
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    # Preserve the layer's native CRS
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        output_crs="native"
    )
    table.write("out.parquet")

    # Request a specific CRS
    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        output_crs="EPSG:25830"
    )
    table.write("out.parquet")
    ```

The output GeoParquet is tagged with the CRS the server actually returned. If the server returns a different CRS than the one requested, a warning is emitted and the file is tagged with the actual CRS. Legacy Esri codes are normalized to their EPSG equivalents (102100 becomes 3857), and layers that advertise an Esri-specific WKID with no EPSG equivalent (for example 102039) are tagged with the `ESRI` authority so the CRS stays resolvable.

An ArcGIS `spatialReference` describes one CRS through up to three carriers, `latestWkid`, `wkid` and `wkt`, and each is tried in turn, so a vendor WKID no authority knows still resolves when the service supplies the WKT beside it; a custom projection no authority registers is written as its full PROJJSON definition, which needs no `id`. If none of them resolves, the extraction **fails** rather than writing the file: GeoParquet spells "the CRS is OGC:CRS84" as an *absent* `crs` key, so a file written with no CRS would label projected easting/northing as longitude/latitude, and `gpio check spec` would reject it. Pass `--output-crs EPSG:<code>` with a code that resolves, or omit `--output-crs` to fetch WGS84 lon/lat from the service.

!!! note "Changed after 1.5.0"
    An `--output-crs` that resolves under no authority, or a service that returns one, used to write a file with no `crs` key and a warning. It now exits with an error and writes nothing. A pipeline that relied on the old output was reading projected coordinates as degrees.

With `--output-crs native`, the layer's advertised spatial reference is resolved the same way and its code is requested as `outSR`; a layer that publishes only a WKT is matched to a registered code through PROJ, and one that matches nothing fails with a message that says so.

| Value | Behavior |
|-------|----------|
| *(omitted)* | Fetches GeoJSON, outputs WGS84 (default) |
| `native` | Fetches EsriJSON with the layer's advertised spatial reference |
| `EPSG:<code>` | Fetches EsriJSON with `outSR` set to the requested code, which must resolve under EPSG or ESRI |

### Geometry generalization

Some layers have very large or vertex-dense polygons that are slow to download or that overwhelm a server. Use `--max-allowable-offset` to ask the server to simplify each geometry before it is sent (the ArcGIS `maxAllowableOffset` parameter, a Douglas-Peucker tolerance). This reduces the vertex count per feature, which is different from `--limit`, which only caps the number of features.

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Generalize heavy polygons to a 0.005 unit tolerance in the output CRS
    gpio extract arcgis "https://services.arcgis.com/.../FeatureServer/0" out.parquet \
      --output-crs native --max-allowable-offset 0.005
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        output_crs="native",
        max_allowable_offset=0.005,
    )
    table.write("out.parquet")
    ```

The tolerance is in the units of the request's output CRS. With `--output-crs` set, that is the chosen CRS's unit, degrees for a geographic CRS and the projected unit (often meters) for a projected CRS. Without `--output-crs` the request is anchored to WGS84, so the tolerance is in degrees. The value must be positive, a bad value fails fast before any network call.

### Slow servers and timeouts

Each HTTP request defaults to a 60-second timeout. FeatureServer layers with very large or vertex-dense polygons (e.g. national or regional boundaries with detailed coastlines) can take the server several minutes to serialize a single page, which fails with an HTTP timeout. Use `--timeout` to raise the per-request limit:

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Allow up to 5 minutes per request for heavy polygon layers
    gpio extract arcgis "https://services.arcgis.com/.../FeatureServer/0" out.parquet \
      --timeout 300
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        timeout=300,
    )
    table.write("out.parquet")
    ```

Combine `--timeout` with `--batch-size` (smaller pages) or `--max-allowable-offset` (fewer vertices per feature) when a layer is both slow and heavy.

### Adaptive page size

A layer's advertised `maxRecordCount` is a row limit, not a promise that a page of that many rows can be serialized. Heavy polygon layers regularly fail at the advertised size and succeed at a smaller one, and a page of 55 detailed features can fail where 2,000 points would not. `gpio extract arcgis` therefore treats the page size as a lever: when the server refuses a page, the same offset is retried at the next rung of `1000 → 500 → 100 → 50 → 10 → 1`, and the rung that works is kept for the rest of the download. `--batch-size` sets the starting rung, so a threshold you already know skips the walk.

The ladder is entered when a page comes back as any of:

| The server answered | Which is how |
|---|---|
| HTTP 200 with a body that is not JSON | a proxy or WAF page, or a truncated payload |
| A JSON error envelope with `code` 500 and one of ArcGIS's generic query-failure messages (`Error performing query operation`, `Unable to complete operation`, `Unable to perform query operation`) and no more specific `details` — whether it arrives with HTTP 200 or mirrored into an HTTP 500 | ArcGIS Server reports a page it could not serialize on the EsriJSON (`--output-crs`) path |
| HTTP 500, 502 or 504 without a JSON body, persisting through the transport's three same-size attempts | the same failure as an HTML error page on the default GeoJSON path, or a proxy giving up on a heavy page |

A JSON envelope is the server's considered answer, so it descends at once; a bare 5xx may be a blip, so the transport's usual attempts (each logged as `HTTP 500 (attempt n/3)`) run first. Each descent is then logged as one warning naming the offset, the size that failed, what the server said, the offset the download resumes from and that the smaller size sticks. Authentication errors (498/499), bad parameters (400), HTTP 501/503 (unsupported, unavailable) and a JSON error 500 whose message or `details` say what actually went wrong are not a page-size problem and fail as before, the last with a reminder that `--batch-size` exists. If even `batch_size=1` is refused, the error states that fact with the server's last message, then points at `--max-allowable-offset` and `--timeout` for a heavy layer or a retry later for a failing service.

The download must also be complete. gpio compares the features it received with the layer's own count, counts once more on a mismatch, and fails with both numbers if they still differ. It fails too when the server sends the same feature on two pages, because then others are missing. With `--include-cols`, equal rows can be different features of a joined layer, so they are a warning. If the server's count is wrong, `--limit` with the number it sent accepts the rows.

When you already know the page size a layer tolerates, set it up front with `--batch-size` (CLI) or `batch_size` (Python) and skip the walk. The default is the server's `maxRecordCount`, capped at 2000; the value must be a positive integer.

=== "CLI"

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # 50 features per request, 3 minutes per request
    gpio extract arcgis "https://services.arcgis.com/.../FeatureServer/0" out.parquet \
      --batch-size 50 --timeout 180
    ```

=== "Python"

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    import geoparquet_io as gpio

    table = gpio.extract_arcgis(
        service_url="https://services.arcgis.com/.../FeatureServer/0",
        batch_size=50,
        timeout=180,
    )
    table.write("out.parquet")
    ```

### Finding Service URLs

ArcGIS Feature Service URLs follow this pattern:

    https://<server>/arcgis/rest/services/<folder>/<service>/FeatureServer/<layer_id>

To find service URLs:

1. Go to the ArcGIS REST Services Directory (usually `https://server/arcgis/rest/services`)
2. Navigate to the feature service
3. Click on a specific layer (0, 1, 2, etc.)
4. Copy the URL from your browser

!!! note "Layer ID Required"
    The URL must include the layer ID (e.g., `/FeatureServer/0`). Services often have multiple layers—use the REST directory to find the correct one.

## Extracting from WFS Services

Web Feature Service (WFS) is an OGC standard for serving vector geospatial data over HTTP. Many government agencies and organizations publish data via WFS. gpio streams each response to disk and parses it locally with DuckDB, making extraction very fast.

### Basic Usage

=== "CLI"
    <!-- doctest: skip="illustrative endpoint" -->
    ```bash
    # List available layers
    gpio extract wfs https://geo.example.com/wfs

    # Extract a layer to GeoParquet
    gpio extract wfs https://geo.example.com/wfs cities output.parquet

    # Extract with limit
    gpio extract wfs https://geo.example.com/wfs cities output.parquet --limit 1000

    # Verbose mode shows progress
    gpio extract wfs https://geo.example.com/wfs cities output.parquet --verbose
    ```

=== "Python"
    <!-- doctest: skip="illustrative endpoint" -->
    ```python
    from geoparquet_io.api import Table

    # Extract and chain operations
    Table.from_wfs('https://geo.example.com/wfs', 'cities', limit=1000) \
        .add_bbox() \
        .sort_hilbert() \
        .write('cities.parquet')
    ```

### Bbox Filtering

Spatial filtering can be applied server-side (pushed to WFS) or locally (after download).

The bbox is read in the CRS gpio requests from the layer. That is `--output-crs`
when the layer offers it, else EPSG:4326 when the layer offers it, else the
layer's default CRS. Most layers offer EPSG:4326, so a lon/lat bbox works. For
a layer that only offers a projected CRS, pass the bbox in that CRS, x,y
(easting first, or westing first for Krovak). gpio does not reproject it, and
sends it labelled with that CRS so the server applies the filter. Only when
the request CRS is geographic WGS84 is the bbox labelled
`urn:ogc:def:crs:OGC:1.3:CRS84`, which GeoServer, MapServer, QGIS Server and
deegree all read as lon,lat. For a projected request CRS, gpio reads the bbox
in that CRS without reprojecting it.

When the bbox looks like lon/lat on a projected layer, or a bbox matches no
features, gpio warns. The warning names the layer CRS, shows the layer extent
in lon/lat and in that CRS, and prints your box reprojected into it, ready to
copy. gpio does not apply the hint. For a layer that only offers EPSG:4026, it
reads like this.

```text
--bbox 28.82,47.01,28.825,47.013 looks like lon/lat. --bbox is read in the layer CRS EPSG:4026 (MOLDREF99 / Moldova TM), x,y (easting first).
Layer extent is 26.63,45.44,30.13,48.47 in lon/lat and 61521,33542,335349,371881 in EPSG:4026.
If your box is lon/lat, try --bbox 231933,208131,232316,208468 (reprojected to EPSG:4026, not applied).
```

=== "CLI"
    <!-- doctest: skip="illustrative endpoint" -->
    ```bash
    # Server-side bbox filter (default for WFS)
    gpio extract wfs https://geo.example.com/wfs cities output.parquet \
        --bbox -122.5,37.5,-122.0,38.0

    # Explicitly choose server-side
    gpio extract wfs https://geo.example.com/wfs cities output.parquet \
        --bbox -122.5,37.5,-122.0,38.0 --bbox-mode server

    # Force local filtering (download all, then filter)
    gpio extract wfs https://geo.example.com/wfs cities output.parquet \
        --bbox -122.5,37.5,-122.0,38.0 --bbox-mode local
    ```

=== "Python"
    <!-- doctest: skip="illustrative endpoint" -->
    ```python
    from geoparquet_io.api import Table

    table = Table.from_wfs(
        'https://geo.example.com/wfs',
        'cities',
        bbox=(-122.5, 37.5, -122.0, 38.0)
    )
    ```

### Parallel Fetching for Large Datasets

For datasets with 1 million+ features, use parallel pagination to avoid server timeouts:

=== "CLI"
    <!-- doctest: skip="illustrative endpoint" -->
    ```bash
    # Parallel extraction with 4 workers
    gpio extract wfs https://geo.example.com/wfs large_layer output.parquet \
        --workers 4

    # Extract multiple layers in parallel to a directory
    gpio extract wfs https://geo.example.com/wfs layer1,layer2,layer3 ./output/ \
        --parallel-layers 3

    # For most datasets under 100K features, single-stream is faster
    gpio extract wfs https://geo.example.com/wfs cities output.parquet
    ```

=== "Python"
    <!-- doctest: skip="illustrative endpoint" -->
    ```python
    from geoparquet_io.api import Table

    # Parallel extraction
    table = Table.from_wfs(
        'https://geo.example.com/wfs',
        'large_layer',
        max_workers=4
    )

    # Extract multiple layers (tune defaults for large datasets)
    from geoparquet_io.api import ops
    results = ops.from_wfs_layers(
        'https://geo.example.com/wfs',
        ['layer1', 'layer2', 'layer3'],
        './output/',
        parallel_layers=3,
        max_workers=2,        # parallel page fetches per layer
        page_size=100000,     # features per WFS request page
        auto_tile=True        # subdivide bbox when the server caps responses
    )
    ```

| Option | Default | Description |
|--------|---------|-------------|
| `--workers` | 1 | Number of parallel requests (1-10) |
| `--page-size` | 100000 | Features per WFS request page |
| `--parallel-layers` | 1 | Concurrent layer extraction for multi-layer requests |
| `--auto-tile` | enabled | Auto-subdivide bbox when server caps response |
| `--sort-by` | auto-detected | Attribute that orders the pages, so none repeat or go missing. GeoServer needs it for a layer without a primary key; left unset, it is read from DescribeFeatureType |

!!! tip "Auto-Tiling for Capped Servers"
    Many WFS servers impose maxFeatures limits (e.g., 1M features). When gpio detects a capped response, it automatically subdivides the bbox and fetches all features. Disable with `--no-auto-tile` if you want the capped response.

!!! note "Incomplete downloads fail"
    gpio compares the features it received with the server's own count. On a mismatch it counts once more, and fails with both numbers if they still differ. It also fails when the server sends the same feature on two pages, because then others are missing: name a unique attribute with `--sort-by`. With `--no-auto-tile` and for tiled downloads, missing and repeated features are a warning. If WFS 2.0.0 gives another count than the version of the download, and the download matches the count of its own version, that is a warning too. A server that gives no count (always so in WFS 1.0.0) gets a warning that the download cannot be checked.

!!! tip "When to use parallel"
    - **Single stream (default)**: Fastest for datasets under ~100K features
    - **Parallel (`--workers 2-4`)**: For 1M+ feature datasets where timeouts occur

### Output Optimization

By default, WFS extracts include Hilbert spatial ordering and bbox columns:

<!-- doctest: skip="illustrative endpoint" -->
```bash
# Skip optimizations for faster extraction
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --skip-hilbert \
    --skip-bbox

# Custom compression
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --compression GZIP \
    --compression-level 6
```

### WFS Version

gpio supports WFS 1.0.0, 1.1.0, and 2.0.0. By default, auto-negotiation tries the newest version first:

<!-- doctest: skip="illustrative endpoint" -->
```bash
# Auto-negotiate (default) - tries 2.0.0, then 1.1.0, then 1.0.0
gpio extract wfs https://geo.example.com/wfs cities output.parquet

# Force specific version
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --wfs-version 1.1.0
```

### Response Formats

gpio reads the formats a service advertises in its `GetCapabilities` response
and asks for the best one it can parse: GeoJSON first, because it is the
fastest to read, then GML. Nothing needs to be configured — a GeoJSON service
and a GML-only service are extracted with the same command.

Older WFS 1.0.0/1.1.0 deployments frequently offer GML and nothing else, and
some servers answer with GML even when a different format was requested. gpio
decides how to parse a response from the `Content-Type` the server actually
sent, so either case works. GML is read through GDAL, which resolves the
geometry, the attributes and the CRS the server used.

If a service advertises formats but none is one gpio can read, gpio omits
`outputFormat` from the request entirely and takes the server's own default,
rather than demanding a format the service has just said it does not offer. If
a service advertises nothing at all, gpio asks for GeoJSON as it always has.

Many servers send every value as text. gpio gives such a column the type that
`DescribeFeatureType` declares: a declared string stays text, even when each
value looks like a number or a date. Without a declared type, a column becomes
a number, a boolean, a date or a time only when that loses nothing, so codes
such as `01` stay text. A timestamp column with offsets is
stored as UTC, with that zone in its type.

An attribute called `geometry` keeps its name, and the geometry column becomes
`geometry_1` (or the first free number). Of two attributes that differ only in case,
such as `name` and `Name`, the second one becomes `Name_1`.

### Axis Order

Pass `--bbox` as x,y (lon,lat for a geographic layer). gpio then picks the
order and the label from the layer CRS, so that every server reads the bbox the
same way.

- A WGS84 lon/lat layer (EPSG:4326, CRS84) gets x,y labelled CRS84.
- A layer CRS whose official axis order starts with latitude or northing, such
  as EPSG:4258, EPSG:4269 or EPSG:3006, gets lat,lon (or y,x) labelled
  `urn:ogc:def:crs:EPSG::<code>`. Servers disagree on the short `EPSG:<code>`
  label for these CRSs, while they all read the URN in that order.
- Any other projected layer (EPSG:3857, EPSG:25832, and polar CRSs such as
  EPSG:3031 or EPSG:3413 that list easting first) gets x,y with its
  `EPSG:<code>` label.
- WFS 1.0.0 is always read x,y, so the bbox goes x,y with no label.

Some servers, such as ArcGIS WFS, read every EPSG:4326 bbox as lat,lon whatever
the label says, so the filter selects a swapped area. For those,
`--axis-order latlon` sends the bbox as lat,lon with the
`urn:ogc:def:crs:EPSG::4326` label. It has no effect on an x,y CRS, and on WFS
1.0.0 it is ignored with a warning.

`--axis-order xy` always sends the bbox x,y with the short `EPSG:<code>` label
(CRS84 for a lon/lat layer). Use it for a server that reads the short label x,y
but mishandles the URN for a lat,lon CRS such as EPSG:4258.

<!-- doctest: skip="illustrative endpoint" -->
```bash
# Default, x,y order
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --bbox 4.82,50.44,4.92,50.48

# Send a lon/lat bbox to the server as lat,lon
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --bbox 4.82,50.44,4.92,50.48 \
    --axis-order latlon
```

### CRS Handling

gpio automatically negotiates the coordinate reference system with the WFS server:

<!-- doctest: skip="illustrative endpoint" -->
```bash
# Write the output in a specific CRS
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --output-crs EPSG:3857
```

When the layer does not offer the `--output-crs`, gpio downloads EPSG:4326 (or the
layer's default CRS) and reprojects. `srsName` (WFS 1.1.0 and later) is sent in the
spelling the layer's capabilities list, because some servers reject any other.

When a server reports the CRS it actually used (GeoServer and most WFS servers
echo it in the GeoJSON `crs` member, and a GML response carries an `srsName` on
its geometries), gpio trusts that declaration verbatim —
it never second-guesses a server-honored CRS by inspecting coordinates. This
matters for projected systems: a bounding box alone cannot distinguish, say,
EPSG:22174 (Argentine Gauss-Krüger) from EPSG:3857 (Web Mercator), so guessing
would silently mislabel the output and corrupt any later reprojection (#499).

If a server ignores `srsName` and returns a *different* CRS than requested,
gpio honors the real CRS rather than the one you asked for:

- with `--output-crs`, it reprojects from the server's actual CRS to your target;
- without `--output-crs`, it labels the output with the server's actual CRS and warns;
- with `--strict-crs`, it fails instead of proceeding.

<!-- doctest: skip="illustrative endpoint" -->
```bash
# Fail instead of warn when the server returns a different CRS than requested
gpio extract wfs https://geo.example.com/wfs cities output.parquet \
    --strict-crs
```

### Common Public WFS Services

- **Transport for Cairo**: `https://data.transportforcairo.com/geoserver/geonode/ows`
- **GeoServer Demo**: `https://demo.geoserver.org/geoserver/wfs`
- **NextGIS Demo** (GML-only): `https://demo.nextgis.com/api/resource/9748/wfs`
- State GIS portals (varies by state)
- Municipal open data portals

## Extracting from Carto SQL API

Extract data from Carto SQL API endpoints directly to GeoParquet. Carto's SQL API provides access to PostgreSQL/PostGIS tables via HTTP, commonly used by municipal open data portals.

### Basic Usage

=== "CLI"

    <!-- doctest: network, menu -->
    ```bash
    # Extract entire table
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet

    # Extract with row limit
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet --limit 10000
    ```

=== "Python"

    <!-- doctest: network -->
    ```python
    from geoparquet_io.api import ops

    # Extract from Carto
    table = ops.from_carto(
        'https://phl.carto.com/api/v2/sql',
        'opa_properties_public',
        limit=10000
    )
    ```

### Server-Side Filtering

Filters are pushed to the Carto server for efficient querying:

=== "CLI"

    <!-- doctest: network, menu -->
    ```bash
    # WHERE filter (PostgreSQL syntax)
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet \
        --where "category_code_description = 'SINGLE FAMILY'" \
        --limit 5000

    # Bounding box filter (uses ST_Intersects on server)
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet \
        --bbox "-75.2,39.9,-75.1,40.0"

    # Select specific columns
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet \
        --include-cols "parcel_number,market_value,the_geom" \
        --limit 5000

    # Combined filters
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet \
        --bbox "-75.2,39.9,-75.1,40.0" \
        --where "market_value > 100000" \
        --limit 5000
    ```

=== "Python"

    <!-- doctest: network -->
    ```python
    from geoparquet_io.api import ops

    # With filters
    table = ops.from_carto(
        'https://phl.carto.com/api/v2/sql',
        'opa_properties_public',
        where="category_code_description = 'SINGLE FAMILY'",
        bbox=(-75.2, 39.9, -75.1, 40.0),
        limit=5000
    )
    ```

### URL Format

The Carto SQL API URL follows this pattern:

    https://<account>.carto.com/api/v2/sql

You can provide either the full API URL or just the base domain:

<!-- doctest: network, menu -->
```bash
# Full URL (explicit)
gpio extract carto https://phl.carto.com/api/v2/sql opa_properties_public output.parquet --limit 1000

# Base domain (api/v2/sql is appended automatically)
gpio extract carto https://phl.carto.com opa_properties_public output.parquet --limit 1000
```

### Geometry Column

Carto tables typically have geometry in a column named `the_geom` (WGS84). This is automatically renamed to `geometry` in the output for consistency with other geoparquet-io extractors.

Carto returns `the_geom` in the SRID the table stores it in, without reprojecting. So `gpio` reads that SRID with one small `ST_SRID` query and tags the output with it. SRID 4326 is written as `OGC:CRS84`, and any other SRID as its EPSG definition. If the SRID cannot be read, resolves to no EPSG definition, or differs between the rows you extract, the extraction **fails** and writes nothing, because a file tagged as WGS84 would label projected coordinates as longitude and latitude.

!!! note "Changed after 1.6.0"
    Every Carto extraction used to be tagged `OGC:CRS84`, whatever SRID the table used. A table stored in a projected SRID is now tagged with that SRID, and one whose SRID cannot be resolved is refused.

### Non-Geometry (Tabular) Tables

Carto accounts often include geometry-less lookup or demographics tables. `gpio` auto-detects these and extracts them as **plain Parquet** (no GeoParquet `geo` metadata key) — the same behavior as converting a non-spatial file. Hilbert ordering, the bbox column, and `--bbox` filtering are skipped (they require geometry); `--where`, `--limit`, `--include-cols`, and `--exclude-cols` are still honored.

!!! note "How detection works"
    Carto attaches a `the_geom` column (type `geometry`) to nearly every managed table — even purely tabular ones, where it is entirely `NULL`. So inspecting the schema alone isn't enough. `gpio` first checks the schema for a geometry-typed column, then runs a fast `WHERE the_geom IS NOT NULL LIMIT 1` probe to confirm the column actually holds geometry before choosing the GeoParquet path.

Use `--geometry` / `--no-geometry` to override auto-detection:

=== "CLI"

    <!-- doctest: network, menu -->
    ```bash
    # Auto-detect (default): plain Parquet if the table has no geometry
    gpio extract carto https://phl.carto.com/api/v2/sql \
        covid_vaccines_by_age output.parquet

    # Force tabular extraction (plain Parquet, no geo metadata)
    gpio extract carto https://phl.carto.com/api/v2/sql \
        covid_vaccines_by_age output.parquet \
        --no-geometry

    # Force geometry extraction (GeoParquet)
    gpio extract carto https://phl.carto.com/api/v2/sql \
        opa_properties_public output.parquet \
        --geometry --limit 1000
    ```

=== "Python"

    <!-- doctest: network -->
    ```python
    from geoparquet_io.api import ops

    # Auto-detect (default): returns a plain table for geometry-less sources
    table = ops.from_carto(
        'https://phl.carto.com/api/v2/sql',
        'covid_vaccines_by_age',
    )

    # Force tabular extraction
    table = ops.from_carto(
        'https://phl.carto.com/api/v2/sql',
        'covid_vaccines_by_age',
        geometry=False,
    )
    ```

### Column Types

A column that Carto declares as a string stays text, in tabular and geometry extracts alike: `000123`, a 20-digit id and `2003/01/25` arrive as they were sent. Other columns get the type of their values.

### Incomplete Downloads

gpio compares the rows it received with Carto's count for the same query. On a mismatch it counts once more, and fails with both numbers if they still differ. If the count is wrong, `--limit` with the number of rows Carto sent accepts them.

### Output Optimization

By default, Carto extracts include Hilbert spatial ordering and bbox columns:

<!-- doctest: network, menu -->
```bash
# Skip optimizations for faster extraction
gpio extract carto https://phl.carto.com/api/v2/sql \
    opa_properties_public output.parquet \
    --skip-hilbert \
    --skip-bbox \
    --limit 1000

# Custom compression
gpio extract carto https://phl.carto.com/api/v2/sql \
    opa_properties_public output.parquet \
    --compression GZIP \
    --limit 1000
```

### Large Tables and Timeouts

For large tables, Carto's SQL API may time out or return errors. Use filters to reduce the result set:

<!-- doctest: network, menu -->
```bash
# Use --limit for sampling or testing
gpio extract carto https://phl.carto.com/api/v2/sql \
    opa_properties_public output.parquet \
    --limit 50000

# Use --bbox to extract a geographic subset
gpio extract carto https://phl.carto.com/api/v2/sql \
    opa_properties_public output.parquet \
    --bbox "-75.2,39.9,-75.1,40.0"

# Increase timeout for slower connections (default: 120s)
gpio extract carto https://phl.carto.com/api/v2/sql \
    opa_properties_public output.parquet \
    --limit 50000 \
    --timeout 300
```

!!! warning "Large Table Limitations"
    Carto's SQL API has response size limits (~4MB by default). For tables with
    hundreds of thousands of rows, always use `--limit`, `--where`, or `--bbox`
    to reduce the result set. The extractor includes retry logic for transient
    failures, but very large unbounded queries will likely fail.

### Authentication

For private Carto tables or enterprise endpoints, set the `CARTO_API_KEY` environment variable:

<!-- doctest: skip="needs an API key for a private table" -->
```bash
export CARTO_API_KEY="your_api_key_here"
gpio extract carto https://your-org.carto.com/api/v2/sql \
    private_table output.parquet
```

Or in Python:

<!-- doctest: skip="continues a Python session an earlier block started" -->
```python
import os
os.environ["CARTO_API_KEY"] = "your_api_key_here"

table = ops.from_carto(
    'https://your-org.carto.com/api/v2/sql',
    'private_table'
)

# Or pass directly:
table = ops.from_carto(
    'https://your-org.carto.com/api/v2/sql',
    'private_table',
    api_key='your_api_key_here'
)
```

### Common Public Carto Endpoints

- **Philadelphia**: `https://phl.carto.com/api/v2/sql`
  - Tables: `opa_properties_public`, `public_cases_fc`, many more
- **Los Angeles**: `https://lahub.maps.arcgis.com` (ArcGIS - use `gpio extract arcgis`)
- Other municipal open data portals using Carto

!!! tip "Finding Available Tables"
    Check the city's open data portal documentation for available table names.
    For Philadelphia, see [cityofphiladelphia.github.io/carto-api-explorer](https://cityofphiladelphia.github.io/carto-api-explorer/).

## Working with Partitioned Input Data

The `extract` command can read from partitioned GeoParquet datasets, including directories containing multiple parquet files and hive-style partitions.

### Reading from Directories

<!-- doctest: skip="needs partitions/, which the harness does not seed" -->
```bash
# Read all parquet files in a directory
gpio extract partitions/ merged.parquet

# Read from glob pattern
gpio extract "data/*.parquet" merged.parquet

# Read nested directories
gpio extract "data/**/*.parquet" merged.parquet
```

### Hive-Style Partitions

Files organized with `key=value` directory structures are automatically detected:

<!-- doctest: skip="needs country_partitions/, which the harness does not seed" -->
```bash
# Read hive-style partitions (auto-detected)
gpio extract country_partitions/ merged.parquet

# Explicitly enable hive partitioning (adds partition columns to data)
gpio extract partitions/ merged.parquet --hive-input
```

### Schema Merging

When combining files with different schemas, use `--allow-schema-diff`:

<!-- doctest: setup="gpio partition quadkey input.parquet partitions/ --resolution 6 --partition-resolution 2" -->
```bash
# Merge files with different columns (fills NULL for missing columns)
gpio extract partitions/ merged.parquet --allow-schema-diff
```

### Applying Filters to Partitioned Data

All filters work with partitioned input:

<!-- doctest: skip="needs partitions/, which the harness does not seed" -->
```bash
# Spatial filter across partitioned dataset
gpio extract partitions/ filtered.parquet --bbox -122.5,37.5,-122.0,38.0

# WHERE filter across partitions
gpio extract "data/*.parquet" filtered.parquet --where "population > 10000"

# Combined filters with schema merging
gpio extract partitions/ subset.parquet \
  --bbox 0,0,10,10 \
  --where "status = 'active'" \
  --allow-schema-diff
```

## Dry Run and Debugging

Preview the SQL query that will be executed:

<!-- doctest: menu -->
```bash
# See the SQL query without executing
gpio extract data.parquet output.parquet \
  --where "population > 10000" \
  --dry-run

# Verbose output with detailed progress
gpio extract data.parquet output.parquet \
  --bbox -122.5,37.7,-122.3,37.8 \
  --verbose
```

<!-- doctest: skip="filters on 'population', a column the sample data does not have" -->
```bash
# Show SQL during execution
gpio extract data.parquet output.parquet \
  --where "population > 10000" \
  --show-sql
```

## Compression Options

Control output file compression:

--8<-- "_includes/compression-options.md"

<!-- doctest: menu -->
```bash
# Use GZIP for wider compatibility
gpio extract data.parquet output.parquet \
  --compression GZIP \
  --compression-level 9

# Maximize compression with ZSTD
gpio extract data.parquet output.parquet \
  --compression ZSTD \
  --compression-level 22

# Fast compression with LZ4
gpio extract data.parquet output.parquet \
  --compression LZ4
```

## Row Group Sizing

Control row group size for optimal query performance:

<!-- doctest: menu -->
```bash
# Target row groups of 256MB
gpio extract data.parquet output.parquet --row-group-size-mb 256

# Exact row count per row group
gpio extract data.parquet output.parquet --row-group-size 100000
```

## Performance Tips

1. **Use bbox column**: Files with bbox columns filter much faster than geometric intersection
2. **Column selection**: Only extract columns you need to reduce file size and processing time
3. **Spatial before attribute**: Spatial filters (bbox/geometry) are applied first, then WHERE clause
4. **Limit for testing**: Use `--limit` and `--dry-run` when developing complex queries
5. **Remote files**: Filters are pushed down to minimize data transfer

## Common Patterns

### Extract Sample Data

=== "CLI"

    <!-- doctest: menu -->
    ```bash
    # Get a small sample for testing
    gpio extract large_file.parquet sample.parquet --limit 1000

    # Get sample from specific area
    gpio extract large_file.parquet sample.parquet \
      --bbox 0,0,1,1 \
      --limit 100
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Get a small sample for testing
    gpio.read('large_file.parquet').extract(limit=1000).write('sample.parquet')

    # Get sample from specific area
    gpio.read('large_file.parquet').extract(bbox=(0, 0, 1, 1), limit=100).write('sample.parquet')
    ```

### Extract by Category

=== "CLI"

    <!-- doctest: skip="filters on 'category', a column the sample data does not have" -->
    ```bash
    # Extract all features of a specific type
    gpio extract data.parquet restaurants.parquet \
      --where "category = 'restaurant'"

    # Extract multiple categories
    gpio extract data.parquet food_places.parquet \
      --where "category IN ('restaurant', 'cafe', 'bakery')"
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="filters on 'category', a column the sample data does not have" -->
    ```python
    # Extract all features of a specific type
    gpio.read('data.parquet').extract(where="category = 'restaurant'").write('restaurants.parquet')

    # Extract multiple categories
    gpio.read('data.parquet').extract(where="category IN ('restaurant', 'cafe', 'bakery')").write('food_places.parquet')
    ```

### Extract Recent Data

=== "CLI"

    <!-- doctest: skip="filters on 'updated_at', a column the sample data does not have" -->
    ```bash
    # Extract data updated this year
    gpio extract data.parquet recent.parquet \
      --where "updated_at >= '2024-01-01'"

    # Extract data from specific time range
    gpio extract data.parquet range.parquet \
      --where "created_at BETWEEN '2024-01-01' AND '2024-06-30'"
    ```

=== "Python"

    <!-- doctest: skip="filters on 'updated_at', a column the sample data does not have" -->
    ```python
    import geoparquet_io as gpio

    # Extract data updated this year
    gpio.read('data.parquet').extract(where="updated_at >= '2024-01-01'").write('recent.parquet')

    # Extract data from specific time range
    gpio.read('data.parquet').extract(
        where="created_at BETWEEN '2024-01-01' AND '2024-06-30'"
    ).write('range.parquet')
    ```

### Extract Non-Spatial Subset

=== "CLI"

    <!-- doctest: skip="names columns the sample data does not have (category, id, population)" -->
    ```bash
    # Extract as attribute table (no geometry)
    gpio extract data.parquet attributes.parquet \
      --include-cols id,name,category,population \
      --exclude-cols geometry,bbox
    ```

=== "Python"

    <!-- doctest: skip="excludes the geometry column, and the writer then requires it (KeyError in write_strategies/duckdb_kv.py)" -->
    ```python
    import geoparquet_io as gpio

    # Extract as attribute table (no geometry)
    gpio.read('data.parquet').extract(
        columns=['id', 'name', 'category', 'population'],
        exclude_columns=['geometry', 'bbox']
    ).write('attributes.parquet')
    ```

## Error Handling

### Empty Results

If no features match your filters, the tool creates an empty file and shows a warning:

```bash
gpio extract data.parquet output.parquet --bbox 1000,1000,1001,1001
# Warning: No rows match the specified filters.
# Extracted 0 rows to output.parquet
```

### Column Not Found

If you specify a non-existent column, you'll get a clear error:

<!-- doctest: skip="demonstrates the error for an unknown --include-cols column on purpose", demonstrates-error -->
```bash
gpio extract data.parquet output.parquet --include-cols invalid_column
# Error: Columns not found in schema (--include-cols): invalid_column
# Available columns: id, name, geometry, bbox, ...
```

The same check runs on `gpio extract bigquery`, `carto` and `arcgis`, for both
`--include-cols` and `--exclude-cols`, against a column list each command
already has — so an unknown name fails locally instead of becoming a backend
error or, for ArcGIS, an `outFields` entry the server quietly ignores. Names are
matched case-insensitively and resolved to that list's own spelling, so
`--exclude-cols OWNER` drops a column named `Owner` rather than silently
dropping nothing.

An `--exclude-cols` that names *every* column is refused rather than ignored. On
`arcgis` the whole option used to be dropped on the floor in that case, so
`--exclude-cols geometry` on a geometry-only layer wrote full GeoParquet
including the column you asked to drop ([#1176](https://github.com/geoparquet/geoparquet-io/issues/1176)).
The layer's advertised fields are enough to see it, so the refusal comes before
any feature is downloaded.

Every other extract path refuses the same selection, and names the columns that
are available. `gpio extract geoparquet` (file or stream) and `ops.extract()`
used to hand the empty selection to DuckDB and come back with
`Parser Error: SELECT clause without selection list`; `carto`'s tabular path
wrote a file with no columns at all and said nothing.

`--exclude-cols` names columns of the table you get back, not of the source. On
`carto` it is therefore checked against that table once it is fetched, so the
name to use is `geometry` — the post-fetch name of the geometry column — and not
the source's `the_geom`. Excluding `geometry` from a spatial extraction is
refused with a warning, since GeoParquet output requires the column; on a
geometry-less (tabular) table there is no such column, so naming it is an
unknown-column error like any other.

That check reports after the fetch. `--include-cols` is checked *before* the
fetch instead, since it becomes the SELECT list. `gpio` reads the column names and
types with one `SELECT * … LIMIT 0`, also under `--geometry`/`--no-geometry`. If
that request fails, the extraction continues with a warning: the names are not
checked, and the column types are guessed from the values.

On `arcgis`, by contrast, excluding `geometry` is allowed and behaves like
`gpio extract geoparquet`: the output is an attribute table — plain Parquet
with no `geo` metadata — and the geometry-dependent steps (Hilbert ordering,
the `bbox` column) are skipped. That holds for a filter that matches no
features too, which writes the layer's remaining columns with zero rows.

A **blank entry** in the list — `--include-cols id,,name`, or `--include-cols '   '` —
is a usage error and is rejected before anything is opened or contacted. That
holds for the Python API too (`ops.from_carto`, `ops.from_arcgis`,
`ops.from_bigquery`, `ops.extract`, `ops.create_pmtiles`), which never goes
through the CLI's option parsing. A **wholly empty** value is not a blank entry:
`--include-cols ""` means "option not given", so `--include-cols "$COLS"` keeps
working when `COLS` is unset.

That last rule is about the *string* option. The Python API's list arguments —
`ops.from_bigquery(columns=[...])` and `gpio.Table.from_bigquery(columns=[...])`
— have their own "unset", which is `None` or `[]`. A list holding a blank entry,
including `[""]` on its own, is a mistake and raises rather than quietly
selecting every column.

### Invalid WHERE Clause

SQL syntax errors are reported with details:

<!-- doctest: skip="demonstrates the error message for an invalid --where on purpose", demonstrates-error -->
```bash
gpio extract data.parquet output.parquet --where "invalid syntax here"
# Error: Parser Error: syntax error at or near "here"
```

### Dangerous SQL Keywords

For safety, certain SQL keywords are blocked in WHERE clauses:

<!-- doctest: skip="demonstrates the SQL-injection guard rejecting a --where on purpose", demonstrates-error -->
```bash
gpio extract data.parquet output.parquet --where "population > 1000; DROP TABLE users"
# Error: WHERE clause contains potentially dangerous SQL keywords: DROP
```

A `;` statement separator is rejected on its own, even when no blocked keyword follows it, because DuckDB executes multi-statement strings:

<!-- doctest: skip="demonstrates the error message for an invalid --where on purpose", demonstrates-error -->
```bash
gpio extract data.parquet output.parquet --where "1=1; COPY (SELECT 42) TO 'x.csv'"
# Error: WHERE clause contains a ';' statement separator outside a quoted string
```

Semicolons inside string literals or quoted identifiers are fine (`--where "name = 'a;b'"`).

## Large File Handling

gpio efficiently handles larger-than-memory files using streaming write strategies. The default strategy uses constant memory regardless of file size.

### Basic Usage

For most files, no special configuration is needed:

=== "CLI"

    ```bash
    # Process a 50GB file on a machine with 4GB RAM - just works
    gpio extract huge_dataset.parquet filtered.parquet --bbox -122.5,37.5,-122.0,38.0
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Large files work automatically
    gpio.read('huge_dataset.parquet') \
        .extract(bbox=(-122.5, 37.5, -122.0, 38.0)) \
        .write('filtered.parquet')
    ```

### Memory Configuration

For containerized environments or when you need explicit control:

=== "CLI"

    <!-- doctest: menu -->
    ```bash
    # Limit memory usage for Docker/Kubernetes
    gpio extract input.parquet output.parquet --write-memory 512MB

    # Use a different write strategy
    gpio extract input.parquet output.parquet --write-strategy streaming
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Memory limit is auto-detected; select a write strategy if needed
    gpio.read('input.parquet').write('output.parquet', write_strategy='streaming')
    ```

For detailed information on write strategies, memory configuration, and container environments, see the [Write Strategies Guide](write-strategies.md).

## See Also

- [CLI Reference](../cli/extract.md) - Complete option reference
- [Write Strategies Guide](write-strategies.md) - Large file handling and memory configuration
- [Remote Files Guide](remote-files.md) - Working with S3 and HTTP files
- [Inspect Guide](inspect.md) - Examine file structure and metadata
- [Partition Guide](partition.md) - Split files into partitions
