# Converting Between Formats

The `convert` command transforms between GeoParquet and other vector formats with automatic format detection and optimization.

!!! note "CLI vs Python Behavior"
    The CLI `gpio convert` applies Hilbert sorting by default for optimal spatial queries.
    The Python `gpio.convert()` does NOT sort by default - chain `.sort_hilbert()` explicitly if needed.

## Basic Usage

=== "CLI"

    <!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' input.shp places.geojson" -->
    ```bash
    gpio convert input.shp output.parquet
    ```

    Automatically applies:

    - ZSTD compression (level 15)
    - Bbox column with proper metadata
    - Hilbert spatial ordering
    - GeoParquet metadata (version auto-detected — see
      [GeoParquet Version](#geoparquet-version); 1.1 for non-GeoParquet inputs)
    - 49,152-row row groups, the same default every other gpio write uses

    Row groups used to be left to the Parquet writer's own default — 122,880
    rows for DuckDB-backed writes — which is outside the 10,000-50,000 band
    `gpio check optimization` scores, so `convert` produced files its own
    spatial check marked `[fail]`
    ([#981](https://github.com/geoparquet/geoparquet-io/issues/981)). Pass
    `--row-group-size` to choose your own; anything above one 2,048-row writer
    vector is snapped to a whole vector the same way the sort commands snap it,
    so the number you ask for is the number that lands.

    A request of **2,048 rows or fewer** is the exception: gpio passes it
    through untouched, because pyarrow honors it exactly while DuckDB's
    `COPY` rounds it up to 2,048 regardless — so what lands depends on which
    writer runs, and gpio cannot snap it without overriding the one writer that
    could have obeyed. `convert` writes through DuckDB, so
    `--row-group-size 249` really does produce 2,048-row groups; it now prints
    one line naming both numbers before the footer does
    ([#986](https://github.com/geoparquet/geoparquet-io/issues/986)).

    An output that already exists is refused unless you pass `--overwrite`,
    as every other gpio command does (`gpio convert` used to replace it
    silently). The old file is kept until the new one is written, so a
    conversion that fails leaves it in place. `.write()` in Python takes
    `overwrite=True` for the same thing.

=== "Python"

    <!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' input.shp places.geojson" -->
    ```python
    import geoparquet_io as gpio

    # Convert with Hilbert sorting (recommended)
    gpio.convert('input.shp').sort_hilbert().write('output.parquet')

    # Or without sorting (faster but less optimal for spatial queries)
    gpio.convert('input.shp').write('output.parquet')
    ```

## Supported Formats

### Input Formats (to GeoParquet)

Auto-detected by file extension:

- **Shapefile** (.shp)
- **GeoJSON** (.geojson, .json)
- **GeoPackage** (.gpkg)
- **FlatGeobuf** (.fgb)
- **File Geodatabase** (.gdb)
- **CSV/TSV** (.csv, .tsv, .txt) - See [CSV/TSV Support](#tabular-sources-csv-tsv-and-parquet-without-geometry) below

Any format supported by DuckDB's spatial extension (50+ formats) can be read.

A `.json` file has to be GeoJSON. A bare array of records, or records wrapped
in an object such as `{"data": [...]}`, is not a vector dataset GDAL can open,
so `gpio convert` stops with `Failed to read input file` and `gpio.convert()`
raises a `GeoParquetError`. DuckDB 1.5.5 crashed on such files instead, which
is why gpio requires DuckDB 1.5.6 or later
([#1102](https://github.com/geoparquet/geoparquet-io/issues/1102)).

GeoJSON dates and times keep their UTC offset. A property such as
`2026-01-01T00:00:00+01:00` becomes the instant `2025-12-31 23:00:00` UTC in a
TIMESTAMP WITH TIME ZONE column, and DATE, TIME and offset-free TIMESTAMP
columns keep their types. The GDAL that DuckDB spatial 1.5 bundles dropped the
offset when a whole column shared one, so gpio reads GeoJSON date columns as
text and lets DuckDB parse them
([#1152](https://github.com/geoparquet/geoparquet-io/issues/1152)).

The table `gpio.convert()` returns describes its geometry column and CRS the
same way a table from `gpio.read()` does, so every `add_*` method works on it
directly. A projected input such as EPSG:6933 now gets the same H3, S2, A5,
quadkey and KD-tree cells whether it is converted or read back from GeoParquet
([#1222](https://github.com/geoparquet/geoparquet-io/issues/1222)).

### Output Formats (from GeoParquet)

Auto-detected from output file extension:

- **GeoParquet** (.parquet) - Optimized cloud-native format
- **GeoPackage** (.gpkg) - SQLite-based OGC standard
- **FlatGeobuf** (.fgb) - Cloud-native streaming format
- **CSV** (.csv) - Tabular with WKT geometry
- **Shapefile** (.shp) - Legacy ESRI format
- **GeoJSON** (.geojson, .json) - Web-friendly JSON format

Reached by explicit subcommand only, since its output is a directory rather
than a file with a detectable extension:

- **Apache Iceberg** (`gpio convert iceberg INPUT OUTPUT_DIR`) - Catalog-free
  Iceberg v3 table, see [Apache Iceberg Output](#apache-iceberg-output)

## Converting FROM GeoParquet

Convert GeoParquet to other formats with automatic format detection:

=== "CLI Auto-Detection"

    ```bash
    # Auto-detects format from extension
    gpio convert data.parquet output.gpkg      # → GeoPackage
    gpio convert data.parquet output.fgb       # → FlatGeobuf
    gpio convert data.parquet output.csv       # → CSV with WKT
    gpio convert data.parquet output.shp       # → Shapefile
    gpio convert data.parquet output.geojson   # → GeoJSON
    ```

=== "CLI Explicit Format"

    ```bash
    # Use explicit subcommand
    gpio convert geopackage data.parquet output.gpkg
    gpio convert flatgeobuf data.parquet output.fgb
    gpio convert csv data.parquet output.csv
    gpio convert shapefile data.parquet output.shp
    gpio convert geojson data.parquet output.geojson
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Load and convert
    table = gpio.read('data.parquet')

    # Auto-detects from extension
    table.write('output.gpkg')      # → GeoPackage
    table.write('output.fgb')       # → FlatGeobuf
    table.write('output.csv')       # → CSV with WKT
    table.write('output.shp')       # → Shapefile
    table.write('output.geojson')   # → GeoJSON

    # Or use explicit format
    table.write('output.dat', format='csv')
    ```

A column named `OGC_FID`, which files converted from GeoJSON have, is written to
GeoPackage as `ogc_fid`: GDAL keeps the upper-case name for its own feature ID.
FlatGeobuf and Shapefile store no such column, so rename it first if you need its values.

### Non-planar Edges Are Not Exportable

Every format gpio exports to — GeoPackage, FlatGeobuf, Shapefile, CSV and
GeoJSON — gives the segment between two vertices straight Cartesian
interpretation, and none of them has a place to record anything else. Exporting
a geometry column that declares non-planar edges (`edges: spherical` or an
ellipsoidal algorithm in the `geo` block, a native Parquet `GEOGRAPHY` type, or
a GeoArrow edge type) would therefore drop the declaration and silently change
what the coordinates mean: a ring around the pole stops being the polar region
and becomes a degenerate collinear one.

gpio refuses the export instead, before any output is written or overwritten.
The check reads every file of a glob or directory input, so a planar first file
cannot hide a later declaration, and it applies to the CLI, `Table.write()`,
`Table.to_geojson()` and the `ops.convert_to_*` functions alike. An explicit
`edges: planar` in the `geo` block, or an `edges` value gpio does not
recognize, is no declaration it can honor and exports as before. So does
`gpio convert csv --no-wkt`, which leaves the geometry column out of the CSV
altogether: an attribute-only export carries no coordinates, so there is no
edge interpretation for it to lose.

Keep non-planar data in GeoParquet, or first use a geodesic-aware tool to
densify and cut the shapes into a planar representation; gpio does not yet
provide that conversion. Removing the declaration on its own changes the
geometry's meaning rather than preserving it.

### Format-Specific Options

GeoPackage, FlatGeobuf and Shapefile layers cannot hold nested columns, so
STRUCT, LIST and MAP columns are written as JSON text (as CSV does) rather than
dropped. GeoPackage layers are named after the output file unless
`--layer-name` is given.

**GeoPackage:**

```bash
# Custom layer name
gpio convert data.parquet output.gpkg --layer-name buildings

# Overwrite existing
gpio convert data.parquet output.gpkg --overwrite
```

**Shapefile:**

```bash
# Custom encoding (default: UTF-8)
gpio convert data.parquet output.shp --encoding ISO-8859-1

# Overwrite existing
gpio convert data.parquet output.shp --overwrite
```

!!! warning "Shapefile Limitations"
    - Column names truncated to 10 characters
    - File size limit of 2GB
    - Limited data type support
    - Creates multiple files (.shp, .shx, .dbf, .prj)
    - Consider using GeoPackage or FlatGeobuf instead

!!! info "Remote Shapefile Storage"
    When writing shapefiles to remote storage (S3, GCS, Azure), all sidecar files (.shp, .shx, .dbf, .prj, etc.) are automatically packaged into a single `.shp.zip` archive before upload. This ensures atomic uploads and avoids incomplete multi-file uploads.

    ```bash
    # Local: Creates output.shp, output.shx, output.dbf, etc.
    gpio convert data.parquet output.shp
    ```

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    # Remote: Uploads output.shp.zip containing all files
    gpio convert data.parquet s3://bucket/output.shp
    # → Creates s3://bucket/output.shp.zip
    ```

**CSV:**

<!-- doctest: menu -->
```bash
# Include WKT geometry (default)
gpio convert data.parquet output.csv

# Exclude geometry
gpio convert data.parquet output.csv --no-wkt

# Exclude bbox column
gpio convert data.parquet output.csv --no-bbox
```

### Filtering During Conversion

`convert geopackage`, `convert flatgeobuf` and `convert csv` can filter rows on
the way through, with the same `--bbox`, `--geometry` and `--where` options as
`gpio extract` -- one step instead of extract-then-convert. A `--bbox` prunes on
the input's bbox covering column when it has one.

=== "CLI"

    <!-- doctest: menu -->
    ```bash
    # Only the features in a bounding box
    gpio convert geopackage data.parquet box.gpkg --bbox -0.5,10.0,0.5,11.0

    # Features intersecting a geometry (GeoJSON, WKT, or @file)
    gpio convert flatgeobuf data.parquet clipped.fgb \
        --geometry "POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))"

    # Attribute filter, DuckDB WHERE syntax
    gpio convert csv data.parquet named.csv --where "name IS NOT NULL"

    # Combined
    gpio convert geopackage data.parquet combined.gpkg \
        --bbox -0.5,10.0,0.5,11.0 --where "name IS NOT NULL"
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    table = gpio.read('data.parquet')

    # Only the features in a bounding box
    table.write('box.gpkg', bbox=(-0.5, 10.0, 0.5, 11.0))

    # Features intersecting a geometry (GeoJSON or WKT text, or @file)
    table.write('clipped.fgb', geometry='POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))')

    # Attribute filter, DuckDB WHERE syntax
    table.write('named.csv', where="name IS NOT NULL")
    ```

**GeoJSON:**

<!-- doctest: menu -->
```bash
# Custom precision (default: 7)
gpio convert data.parquet output.geojson --precision 5

# Pretty-print JSON
gpio convert data.parquet output.geojson --pretty
```

```bash
# Include bbox for each feature
gpio convert data.parquet output.geojson --write-bbox
```

<!-- doctest: skip="uses an attribute column the sample dataset does not carry" -->
```bash
# Use specific field as feature ID
gpio convert data.parquet with-ids.geojson --id-field osm_id
```

### Cloud Output Support

All formats support cloud destinations via upload:

=== "CLI"

    ```bash
    # Write local then upload
    gpio convert data.parquet local.gpkg
    ```

    <!-- doctest: skip="needs cloud credentials" -->
    ```bash
    gpio publish upload local.gpkg s3://bucket/output.gpkg
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Write locally first
    table = gpio.read('data.parquet')
    table.write('local.gpkg')
    ```

    <!-- doctest: skip="needs cloud credentials" -->
    ```python
    # Upload to cloud
    gpio.upload('local.gpkg', 's3://bucket/output.gpkg')
    ```

## Apache Iceberg Output

`gpio convert iceberg` writes a GeoParquet file as a catalog-free Apache
Iceberg v3 table: a self-contained `OUTPUT_DIR` (`data/` + `metadata/`,
including `metadata/version-hint.text`) that any Iceberg reader can open
directly -- no catalog service involved. DuckDB's own `iceberg_scan('<dir>')`
reads it straight back.

!!! warning "Requires DuckDB >= 2.0"
    `gpio convert iceberg` refuses outright on DuckDB < 2.0. DuckDB 1.5.x
    silently drops the Iceberg format-version-3 write option and produces a
    corrupt, spec-invalid table instead of raising, so the version floor is
    checked and enforced before any write is attempted -- never discovered
    after the fact.

Every run writes one complete table with a single snapshot into a fresh
`OUTPUT_DIR`: there is no append and no in-place update, so converting again
needs `--overwrite` (same refusal as every other gpio write). `--overwrite`
replaces an Iceberg table or an empty directory, and refuses anything else:
a non-empty `OUTPUT_DIR` with no `metadata/*.metadata.json` inside is not
gpio's to delete, so a mistyped path cannot cost you a directory. The source
geometry column becomes a native Iceberg `geometry(<crs>)` schema field, with
the source CRS carried through exactly -- `geometry(OGC:CRS84)`,
`geometry(EPSG:5070)`, and so on.

!!! warning "An `srid:<n>` or `projjson:<key>` input CRS is refused"
    DuckDB's Iceberg writer resolves an **inline** PROJJSON geometry CRS to
    its authority code, but a Parquet geometry CRS written in either indirect
    form -- `srid:5070`, or `projjson:<key>` naming a key in the file's own
    footer metadata -- it reads as Iceberg's `OGC:CRS84` default, with no
    error. The coordinates would be written unchanged, so the table would
    claim lon/lat WGS84 over projected metres and no reader could tell.

    gpio reads all three forms, so it sees the disagreement and **refuses the
    write** rather than warning about it, removing the table it had already
    written (and restoring the previous one, under `--overwrite`). The
    workaround is one command: `gpio convert geoparquet <input>
    rewritten.parquet` rewrites the CRS inline, and converting
    `rewritten.parquet` instead carries it through. The refusal message says
    exactly that, and `gpio inspect meta <input>` shows which form a file
    uses.

=== "CLI"

    <!-- doctest: skip="requires DuckDB >= 2.0" -->
    ```bash
    gpio convert iceberg data.parquet table_dir/

    # Replace an existing table directory
    gpio convert iceberg data.parquet table_dir/ --overwrite
    ```

=== "Python"

    <!-- doctest: skip="requires DuckDB >= 2.0" -->
    ```python
    from geoparquet_io.api import ops

    ops.convert_to_iceberg('data.parquet', 'table_dir/')

    # Replace an existing table directory
    ops.convert_to_iceberg('data.parquet', 'table_dir/', overwrite=True)
    ```

`OUTPUT_DIR` must be a local directory. DuckDB's writer bakes the write-time
directory in as absolute `file://` paths, in `metadata.json` and inside the
manifest-list and manifest Avro files -- so a table copied or uploaded to a
new home is unreadable until those paths are rewritten to match. `--location
URL` does that rewrite in place, immediately after the write: run it once the
local table is finished, then publish `OUTPUT_DIR` to `URL` (e.g. with `gpio
publish upload`), and it reads back via
`iceberg_scan('<url>/metadata/<uuid>.metadata.json')`. Writing straight to a
remote `OUTPUT_DIR` is refused, with that three-step route in the message.
`--location` rewrites the metadata Avro files, so it needs the `iceberg`
extra (`pip install 'geoparquet-io[iceberg]'`, for `fastavro`) -- checked
before anything is written or replaced.

It must be an **absolute** URL or path: Iceberg paths are never rebased by a
reader, so a relative one (`--location table_dir`) would be resolved against
whatever directory the reader happens to run in, and the table would not
open. A relative value is refused before the write, not written and reported
as a success.

`INPUT` must be a single file or a **quoted** glob; a bare directory or a
partition tree is refused, with `gpio extract` named as the way to
consolidate one first. An input with no rows writes a valid but empty table
(no snapshot, no data file), and says so.

=== "CLI"

    <!-- doctest: skip="requires DuckDB >= 2.0" -->
    ```bash
    gpio convert iceberg data.parquet table_dir/ \
        --location https://data.source.coop/acct/repo/table
    ```

=== "Python"

    <!-- doctest: skip="requires DuckDB >= 2.0" -->
    ```python
    ops.convert_to_iceberg(
        'data.parquet', 'table_dir/',
        location='https://data.source.coop/acct/repo/table',
    )
    ```

### File layout and compression

By default DuckDB's Iceberg writer puts the whole input in **one data file
with one row group**, SNAPPY-compressed. gpio overrides the codec to ZSTD
(`--compression`/`--compression-level`, spelled as everywhere else, at the
level this path measured for itself), but leaves the layout to you, because
the layout is what a reader prunes on:

| Option | What it changes | Default |
|---|---|---|
| `--compression`, `--compression-level` | The data files' Parquet codec | ZSTD level 9 (DuckDB's Iceberg default is SNAPPY, typically 1.5x the bytes; gpio's global ZSTD 15 cost 3.2x the write time here for 1.2% fewer bytes, so this path resolves 9) |
| `--row-group-size-mb` | Row groups inside each data file | DuckDB's own: one row group holding every row |
| `--target-file-size-mb` | How many data files the table has | one file |

Sizes take the usual gpio size strings (`'8MB'`, `'512'` = MB, `'1GiB'`).
There is no `--row-group-size` in rows here: the Iceberg table property this
writes takes bytes only, and the rows-based spelling is accepted and ignored
by the writer. A level is only passed on for ZSTD, the one codec DuckDB's
Iceberg writer accepts one for.

!!! warning "Both sizes are approximate, and not in written bytes"
    DuckDB compares them against the rows it is holding, not against the
    bytes it then writes, and not even against the Parquet *uncompressed*
    size: a 4 MB row-group target measured 24.6 MB uncompressed and 17.9 MB
    on disk on one table, while an 8 MB target gave 0.73 MB row groups on a
    58M-row point table. Across ten real tables the compressed row groups
    came out between 2x and 11x *under* the number given, and a single row is
    never split, so a table whose rows are themselves megabytes (45 rows of
    ~12 MB geometry each) *overshoots* it instead. Treat both as knobs to
    turn and then measure (`gpio check row-group` on a data file), not as
    sizes to specify.

!!! tip "Sort first, then split -- one without the other buys nothing"
    A spatial sort only pays off once the table has more than one data file
    and more than one row group. With the defaults, the manifest holds a
    single geometry-bounds entry covering the entire table and the file holds
    a single row group, so an Iceberg reader filtering by area has nothing to
    skip however well-ordered the rows are. Sort, then split:

    ```bash
    gpio sort hilbert data.parquet sorted.parquet
    ```

    <!-- doctest: skip="requires DuckDB >= 2.0" -->
    ```bash
    gpio convert iceberg sorted.parquet table_dir/ \
        --target-file-size-mb 128MB --row-group-size-mb 8MB
    ```

    The COPY keeps the input's row order across the split, so each data file
    then declares its own narrow bounds in the manifest -- that is the
    file-level pruning. Without the sort, every file's bounds cover the whole
    extent and only the row-group statistics help.

    How much it buys depends on the geometries. Measured on ten real tables
    (sum of the per-file bounding-box areas over the area of their union,
    where 1.0 would be a perfect partition): 1.10 and 1.37 on two, 2.2-2.6 on
    three, and 6.4 on 520k dense California block polygons in ten files.
    Large or elongated geometries keep the file boxes overlapping however
    well the rows are ordered, so this is a real improvement over one
    whole-table box, not a clean spatial index.

=== "Python"

    <!-- doctest: skip="requires DuckDB >= 2.0" -->
    ```python
    ops.convert_to_iceberg(
        'sorted.parquet', 'table_dir/',
        compression='zstd',
        target_file_size_mb=128,
        row_group_size_mb=8,
    )
    ```

gpio records every option it applies in the table's own `properties` block in
`metadata.json`, so a later Iceberg writer appending to the table inherits
them.

A covering `bbox` struct column in the source is carried through as an
ordinary struct column, beside the native `geometry` field. It is redundant
for area pruning -- the manifest carries per-file geometry bounds and the
Parquet footer carries per-row-group ones -- but it is still a column of the
input's data, and `gpio convert iceberg` does not silently drop columns. Drop
it before converting if you do not want it in the table.

## Multi-Layer Formats

GeoPackage and FileGDB files can contain multiple layers. By default, the first layer is read. Use `--layer` to select a specific layer.

=== "CLI"

    <!-- doctest: skip="needs a multi-layer GeoPackage; gpio convert geopackage writes one layer" -->
    ```bash
    # Read specific layer from GeoPackage
    gpio convert geoparquet multilayer.gpkg buildings.parquet --layer buildings

    # Read specific layer from FileGDB
    gpio convert geoparquet data.gdb roads.parquet --layer roads

    # Without --layer, reads the first/default layer
    gpio convert geoparquet data.gpkg output.parquet
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="needs a multi-layer GeoPackage; gpio convert geopackage writes one layer" -->
    ```python
    # Read specific layer
    gpio.convert('multilayer.gpkg', layer='buildings').write('buildings.parquet')
    gpio.convert('multilayer.gpkg', layer='roads').write('roads.parquet')

    # Read first layer (default)
    gpio.convert('multilayer.gpkg').write('output.parquet')
    ```

A layer name must match exactly, case included. A name the file does not have is an
error that lists the available layers: exit code 2 on the command line,
`InvalidParameterError` in Python. `gpio inspect layers` lists them too.

## GeoParquet-to-GeoParquet Conversion

When converting between GeoParquet files, special handling is applied to preserve GeoParquet-specific features.

### Multiple Geometry Columns

GeoParquet files can have multiple geometry columns (e.g., `geometry` for point locations and `boundary` for polygon boundaries). When converting, all geometry columns are preserved with their:

- Original column names
- CRS (coordinate reference system)
- Encoding (WKB)
- Geometry types

=== "CLI"

    <!-- doctest: skip="needs input_multi_geom.parquet, which the harness does not seed" -->
    ```bash
    # Both geometry columns preserved
    gpio convert input_multi_geom.parquet output.parquet
    ```

=== "Python"

    <!-- doctest: skip="needs input_multi_geom.parquet, which the harness does not seed" -->
    ```python
    import geoparquet_io as gpio

    # Both geometry columns preserved automatically
    gpio.convert('input_multi_geom.parquet').write('output.parquet')

    # With Hilbert sorting (uses primary geometry column)
    gpio.convert('input_multi_geom.parquet').sort_hilbert().write('output.parquet')
    ```

!!! note "Bbox and Hilbert Ordering"
    Bbox computation and Hilbert spatial ordering use the **primary geometry column only**. Secondary geometry columns are preserved but do not influence spatial indexing.

!!! note "When the `covering` metadata is written"
    A `covering` entry tells readers that a bbox column's values bound the
    geometry, so engines prune on it. `gpio convert` declares one only when it
    can stand behind the claim:

    - it computed the bbox column itself, from the geometry, during this convert
    - the **primary** geometry column's own metadata already declared a covering
      for the column being preserved
    - the output carries a conventional `bbox` struct column (the shape every
      GeoParquet 1.0 writer emitted, before `covering` existed) — this is what
      makes a 1.0 → 1.1 upgrade declare it

    The same two pieces of evidence decide which column convert treats as *the*
    input's bbox in the first place. A struct column with any other name —
    `bounds`, `parcel_extent`, `tile_bounds`, or the `boundary_bbox` that
    belongs to a secondary geometry column — is carried through as ordinary
    data: it is not declared, it is not dropped for a native-geometry output,
    and a 1.x output gets convert's own computed `bbox` beside it. Its name is
    not evidence that its values bound the primary geometry, and a wrong
    covering makes readers skip rows that genuinely match. Declare such a column
    deliberately with
    [`gpio add bbox-metadata --bbox-name <column>`](add.md), which is you
    supplying the evidence gpio cannot read off a schema. Note that
    `gpio check bbox` does *not* point this out: it reports on the primary's bbox
    column, so an undeclared `bounds` reads there as no bbox column at all.

    If the input already has a column named `bbox` that is not a bbox struct
    (a string tile id, say), it is kept as it is, and the computed bbox is
    written under the next free name (`bbox_1`, `bbox_2`, …) with the covering
    declared over that column; a warning names both.

!!! note "When the input's CRS is not valid PROJJSON"
    GeoParquet requires a column's `crs` to be a PROJJSON object, which means it
    must carry a `type` member such as `"GeographicCRS"` or `"ProjectedCRS"`.
    `gpio convert` writes the input's CRS into the output, so it checks that CRS
    before writing rather than passing a defect on:

    - a CRS missing only `type`, but carrying an `id` such as
      `{"authority": "EPSG", "code": 3857}`, is **repaired** — the identifier
      names the CRS unambiguously, so gpio rebuilds the full PROJJSON from it
      and says so
    - anything else — no usable identifier, an identifier no CRS database
      knows, or a `type` that is not a PROJJSON CRS type — **fails the
      conversion** with an error naming the file and the CRS

    The result is either a valid file or a clear error, never a file that
    `gpio check spec` would reject. Fix such a CRS in the source data, or
    re-export it from a tool that writes valid PROJJSON.

    A secondary geometry column whose CRS is stated only by its Parquet type
    gets the same check, from `gpio sort` and `gpio extract` as well.

!!! note "An explicit default CRS is normalized, not preserved"
    GeoParquet writes its default CRS (OGC:CRS84, equivalently EPSG:4326) by
    *omitting* the `crs` key, so an input that spells that default out comes back
    without the key. The coordinates and their meaning are unchanged, but a
    byte-for-byte diff of the `geo` metadata will show the key gone. `convert`
    rebuilds the `geo` block from the converted data, so this applies at every
    `--geoparquet-version`. Run with `--verbose` to see a note when it happens.

### Custom Geometry Column Names

GeoParquet files can use non-standard geometry column names (e.g., `the_geom`, `my_geometry`). The CLI preserves them during conversion:

=== "CLI"

    ```bash
    # Input has primary_column: "the_geom"
    # Output preserves "the_geom" (not renamed to "geometry")
    gpio convert input.parquet output.parquet
    ```

`gpio.convert()`'s `geometry_column` is a **request for the output name**, not a
way to point at a source column — the source's geometry column is always
detected. The returned `Table` carries the name actually used, so read it off
`table.geometry_column` rather than assuming the request was granted
([#1176](https://github.com/geoparquet/geoparquet-io/issues/1176)):

| Source | `geometry_column='geom'` gives |
|--------|-------------------------------|
| CSV, or Parquet with WKT / lat-lon columns | `geom` — the geometry is *built* here, so it can take the name. A column the source carries through that already has that name keeps it, and the built one moves aside to `geom_1` with a warning. |
| GeoPackage, Shapefile, GeoJSON, FlatGeobuf, FileGDB, GeoParquet | `geometry` — the read always uses that name, so the request cannot be honored and the actual name is reported instead. A source with an attribute called `geometry` keeps it, and the geometry becomes `geometry_1`, or the first free number, with a warning. This is also why `gpio.convert()` on a `the_geom` GeoParquet hands back `geometry`, where the CLI above keeps the name. |

=== "Python"

    <!-- doctest: skip="names 'geom', a geometry column the sample data does not use" -->
    ```python
    import geoparquet_io as gpio

    # Honoured: the geometry is built from lat/lon, so it can take the name
    table = gpio.convert('pts.csv', lat_column='lat', lon_column='lon',
                         geometry_column='geom')
    table.geometry_column   # 'geom'

    # Not honored: a GeoPackage's geometry is read, and reports back 'geometry'
    table = gpio.convert('data.gpkg', geometry_column='geom')
    table.geometry_column   # 'geometry'
    ```

### Edges Metadata Preservation

Non-planar edges metadata (`"edges": "spherical"`, e.g. from BigQuery
GEOGRAPHY extracts) survives every rewrite: `convert`, `extract`, `sort`,
`convert reproject`, and `partition` all carry it through to the output —
including remote (S3/GCS/Azure) outputs.

The one exception is reprojecting into a **projected** CRS. `gpio` reprojects
vertices, not edges: it does not densify along great circles first, so the
output's edges are straight lines in the destination CRS and the declaration is
dropped (with a warning) rather than carried onto data it no longer describes —
`planar`, the spec default, is what the output actually is. Densify before
reprojecting if great-circle edges must be preserved. Reprojecting between two
geographic CRSs (a datum shift, e.g. `EPSG:4326` → `EPSG:4269`) keeps the
declaration unchanged. `gpio check spec` warns about files that carry
`edges: spherical` on a projected CRS.

=== "CLI"

    ```bash
    # Input with edges: "spherical" keeps it in the output
    gpio convert geography.parquet output.parquet
    gpio sort hilbert geography.parquet sorted.parquet
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # edges metadata is preserved through the pipeline
    gpio.read('geography.parquet').sort_hilbert().write('output.parquet')
    ```

The same holds for a native Parquet GEOGRAPHY column with no `geo` key, and
for the commands that write through an Arrow table (`process simplify`, the
Python API's `.write()`). A 2.0 output keeps the column a GEOGRAPHY, and its
`geo` block says the same edges, so `gpio check spec` has nothing to warn about.

When a table's `geo` block states `edges` and its GeoArrow type says
something else, the `geo` block wins. Only a GeoParquet edge algorithm counts,
so an `edges` value gpio does not know is read as no declaration at all.

When a GeoParquet 2.0 input declares an ellipsoidal edges algorithm
(`vincenty`, `karney`, `andoyer`, `thomas`) and the output is 1.x, the
algorithm is mapped to `"spherical"` — the only non-planar value 1.x supports
— with a warning. 2.0 outputs keep the algorithm verbatim.

### Shapes at the Date Line

A CRS that is continuous across longitude ±180 (EPSG:2193, EPSG:3832, the polar
CRSs) has one point there, not two. When `convert reproject` turns such a file
into lon/lat:

- a ring or line that only touches ±180 keeps its type, and its vertices there
  take the sign of the rest of the shape;
- one that crosses is cut at ±180 into a `MultiPolygon` or `MultiLineString`
  (RFC 7946 §3.1.9), and `geometry_types` and every bbox describe the cut shape;
- a polygon that touches or goes around a pole gets an edge along the pole, so it covers
  the same area in lon/lat. One whose ring goes around it more than
  once is refused. One with both poles inside, which needs a CRS such as an equal-area one
  centered near the equator, comes out as its complement.

A shape that really spans the world, such as the EPSG:3857 extent, is left whole.
So are lon/lat input and columns with non-planar edges, which have no seam at ±180.
In a CRS centred elsewhere, such as EPSG:3832, an edge over 180 degrees long needs
vertices between its ends: gpio reads each edge as the short way round.

A shape at ±180, at a pole, or over 90 degrees of longitude wide takes about 4 KB of
memory per vertex while it is checked and redrawn, and `--write-memory` does not limit
that. For many very detailed ones, convert a part of the file at a time.

### Geodesic Bounding Boxes for GEOGRAPHY

A 2.0 output whose column carries non-planar edges comes out as a native
Parquet `GEOGRAPHY`, and its bounding boxes — each row group's geospatial
statistics and the `geo` block's per-column `bbox` — are computed over the
**geodesic edges**, not just the vertices. A long east–west great-circle edge
at high latitude bulges poleward (`LINESTRING (-30 60, 30 60)` peaks near
63.4°N, not 60°), so a vertex-only box would let a reader prune row groups
that really match. gpio writes the bulged box instead:

- `spherical` edges get the exact great-circle bound; the ellipsoidal
  algorithms (`vincenty`, `thomas`, `andoyer`, `karney`) get the bound of the
  geodesic on the column CRS's ellipsoid (WGS84 when it names none), from the
  geodesic's own azimuths. Edges longer than 170° of arc on the ellipsoid,
  and antipodal edges on the sphere, bound to the whole globe.
- A polygon whose interior holds a pole reaches it. Without an `orientation`
  in the `geo` block, a ring's interior is the smaller of the two regions it
  bounds — the reading the GeoParquet spec says readers typically make; with
  `orientation: "counterclockwise"` it is the left of the ring.
- Geometry that crosses the antimeridian gets `xmin > xmax`, the wrap form
  both Parquet's statistics and RFC 7946 §5.2 define.
- A row group that cannot be bounded — unreadable WKB, or a NaN, infinite or
  out-of-range coordinate — loses its box (and the file-level `bbox` goes
  too), with a warning. A missing box is always legal; it only gives up
  pruning.

1.x outputs have no `GEOGRAPHY` type, but a `spherical` column's `geo` block
`bbox` is the geodesic bound there too. A bbox covering column is per-row
data and stays the vertex box of each row.

### Z and M Dimensions

Geometries with Z (elevation) and/or M (measure) values are preserved, and the
written `geometry_types` metadata carries the spec's dimension suffixes
(`"Point Z"`, `"LineString ZM"`). `gpio check spec` validates these suffixes
against the actual coordinate dimensions in both directions.

`--force-2d` drops Z and M instead (`ST_Force2D`), for sources that are 3D
throughout when the consumer is not: some tile renderers draw nothing for 3D
geometry. It applies to every input format, including a WKT column in CSV and
every geometry column of a GeoParquet input, and the bounds, bbox column and
Hilbert ordering are all computed from the flattened geometry. The written CRS
follows: a compound "horizontal + height" CRS (EST97 + EVRF2007 height, say) is
reduced to its horizontal component, and a 3D geographic CRS such as EPSG:4979
to its 2D counterpart, so the file does not describe a dimension it no longer
has. Without `--force-2d` a compound CRS is kept as declared.

=== "CLI"

    <!-- doctest: skip="needs a 3D source" -->
    ```bash
    gpio convert etak_3d.shp etak.parquet --force-2d
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="needs a 3D source" -->
    ```python
    gpio.convert("etak_3d.shp", force_2d=True).write("etak.parquet")
    ```

## Remote Files

Read from cloud storage or HTTPS:

<!-- doctest: skip="needs cloud credentials" -->
```bash
# Convert remote file
gpio convert https://example.com/data.geojson local.parquet

# Convert from S3
gpio convert s3://bucket/input.parquet local-optimized.parquet

# Convert remote to local format
gpio convert s3://bucket/data.parquet local.gpkg
```

A URL is used exactly as you paste it — gpio takes it as already percent-encoded and never re-encodes it. See [Remote Files Guide](remote-files.md) for authentication setup.

## Options

### Geometry Repair

Invalid geometry (self-intersections, unclosed rings — common in government and
municipal data) is repaired automatically with `ST_MakeValid` and a warning
reports how many features were fixed.

Repair is **on by default** across the pipeline (`convert`, `extract wfs`,
`extract arcgis`, `extract bigquery`, `extract carto`, `extract geoparquet`,
`convert geojson`, and `pmtiles create --backend tippecanoe`). It prevents
downstream failures such as tippecanoe `TopologyException` crashes during PMTiles
generation. By default `pmtiles create` leaves repair to its tylertoo tiler, which
reports no count and cannot opt out.

To preserve invalid geometry exactly (e.g. for round-tripping), opt out — gpio
still counts and warns about the invalid features it left untouched.

=== "CLI"

    <!-- doctest: skip="needs a GeoPackage containing invalid geometries to repair" -->
    ```bash
    # Default: repairs and warns ("Repaired 3 invalid geometries")
    gpio convert cordoba.gpkg output.parquet

    # Opt out: preserves invalid geometry, still warns
    # ("Left unrepaired 3 invalid geometries (--no-repair-geometry)")
    gpio convert cordoba.gpkg output.parquet --no-repair-geometry
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="needs a GeoPackage containing invalid geometries to repair" -->
    ```python
    # Default: repairs invalid geometry
    gpio.convert("cordoba.gpkg").write("output.parquet")

    # Opt out: preserve invalid geometry exactly
    gpio.convert("cordoba.gpkg", repair_geometry=False).write("output.parquet")
    ```

Only invalid geometry is touched: valid geometry is byte-identical, NULL is
preserved, and bounding boxes stay correct (`ST_MakeValid` never expands an
envelope).

#### Spherical (non-planar) edges are never planar-repaired

Planar validity is the wrong test for a column that declares non-planar edges —
`edges: spherical` (or an ellipsoidal algorithm such as `vincenty` or `karney`)
in the input's `geo` metadata, a GeoArrow non-planar edge type, or a native
Parquet `GEOGRAPHY` logical type (the normal shape of
BigQuery GEOGRAPHY exports and S2-based pipelines). A pole-enclosing ring like
`POLYGON ((0 80, 90 80, 180 80, -90 80, 0 80))` is valid on the sphere but
collinear (zero area) on the plane, and `ST_MakeValid` would collapse it into
line fragments.

For such columns gpio **skips** the planar repair and its invalid count
entirely and warns — even when repair is requested explicitly, because planar
repair is actively destructive on spherical data. The geometry passes through
unchanged. An `edges` value that is not a GeoParquet edge algorithm is not a
declaration gpio can honor, so that column keeps the planar repair. Repair on
the sphere (via the S2 `geography` extension) is a planned follow-up.

This pass-through applies to GeoParquet output. GeoJSON and PMTiles export
instead refuse a non-planar geometry declaration before writing anything.
Their Cartesian segments cannot carry geodesic edges, and their planar
precision reduction can destroy valid spherical shapes even with repair off.
`--no-repair-geometry` and `repair_geometry=False` do not bypass the refusal.
See [non-planar GeoJSON inputs](geojson.md#non-planar-edges) for the CLI and
Python API limitations.

=== "CLI"

    <!-- doctest: skip="needs an input declaring spherical edges" -->
    ```bash
    # Input declares edges: spherical — geometry passes through unchanged
    gpio convert geoparquet spherical.parquet output.parquet
    # Skipping planar geometry repair for column 'geometry': it declares 'spherical' edges, ...
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="needs an input declaring spherical edges" -->
    ```python
    # Same skip through the Python API — the warning is logged, and the
    # returned table's geo metadata keeps edges: spherical
    gpio.convert("spherical.parquet").write("output.parquet")
    ```

    The geometry bytes pass through unchanged, and `Table.write` restates the
    edges in the written file's metadata, as the CLI command above does.

### Curved Geometries

GeoParquet cannot represent curved geometry types (CircularString,
CompoundCurve, CurvePolygon, MultiCurve, MultiSurface — common in GeoPackage
and FileGDB exports from CAD or ArcGIS), so by default gpio strokes arcs into
line segments on read, the same operation as `ogr2ogr -nlt CONVERT_TO_LINEAR`
or PostGIS `ST_CurveToLine`. A warning reports how many features were
linearized.

Note this **alters the geometry**: arcs become chains of straight segments,
sampled every 4° of arc by default (GDAL's default; ~0.08% area error on a
full circle). Earlier gpio versions failed on curved input — linearizing
(`--linearize-curves`) is the default, and `--no-linearize-curves` keeps that
strict behavior.

=== "CLI"

    <!-- doctest: skip="needs a GeoPackage containing curved geometries to linearise" -->
    ```bash
    # Default: linearizes and warns ("Linearized 66 curved geometries ...")
    gpio convert curved.gpkg output.parquet

    # Denser sampling: 1 degree per segment
    gpio convert curved.gpkg output.parquet --max-angle-deg 1

    # Opt out: curved input fails with an actionable error
    gpio convert curved.gpkg output.parquet --no-linearize-curves
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="needs a GeoPackage containing curved geometries to linearise" -->
    ```python
    # Default: linearizes curved geometries
    gpio.convert("curved.gpkg").write("output.parquet")

    # Denser sampling: 1 degree per segment
    gpio.convert("curved.gpkg", max_angle_deg=1.0).write("output.parquet")

    # Opt out: raise on curved input instead
    gpio.convert("curved.gpkg", linearize_curves=False)
    ```

Linear geometries pass through untouched, NULL is preserved, and empty curves
become their empty linear counterpart. The surface family (PolyhedralSurface,
TIN, Triangle) is not linearized and still raises an error.

Curved input is spotted either by a header scan of local GeoPackages or on the
first pass that parses geometry. `--skip-hilbert` removes that pass, so for a
curved source which is not a local `.gpkg` (FileGDB, a GeoPackage on S3) the
write is where the curves first show up. gpio then linearizes the source and
converts again. That costs one extra read of the source, and only when it holds
geometry DuckDB cannot read; a file already at the output path is overwritten
by the second attempt or, if that fails too, left as it was.
`--no-linearize-curves` keeps the error instead.

### Source Text Encoding

Every string gpio writes is valid UTF-8, or the conversion stops. A shapefile
attribute table (DBF) is often in a Windows code page instead, such as Shift_JIS
(CP932) for Japanese data, GBK (CP936) for Chinese, CP1251 for Cyrillic or
CP1252 for Western European text.

For a shapefile, gpio finds the encoding the way GDAL does. It takes
`--encoding` first, then the `.cpg` sidecar, then the language driver id in the
DBF header. The GDAL that DuckDB bundles can only recode ISO-8859-1 by itself,
so for any other code page gpio reads the raw bytes and decodes them with
Python's codec of that name. Values and field names both come out as the
original text. A character cut in half at a DBF field's width becomes U+FFFD,
with a warning.

When nothing names the encoding and a string is not UTF-8, the conversion
fails. The error names the column and asks for `--encoding`. Nothing is
written, so a file no reader can open is never reported as a success.

=== "CLI"

    <!-- doctest: skip="needs a shapefile whose DBF is not UTF-8" -->
    ```bash
    # Japanese shapefile with no .cpg sidecar
    gpio convert tokyo.shp tokyo.parquet --encoding CP932

    # Western European shapefile with no .cpg sidecar
    gpio convert ehak.shp ehak.parquet --encoding ISO-8859-1

    # Latin-1 CSV with a WKT column
    gpio convert points.csv points.parquet --encoding ISO-8859-1
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: skip="needs a shapefile whose DBF is not UTF-8" -->
    ```python
    gpio.convert("tokyo.shp", encoding="CP932").write("tokyo.parquet")
    gpio.convert("ehak.shp", encoding="ISO-8859-1").write("ehak.parquet")
    gpio.convert("points.csv", encoding="ISO-8859-1").write("points.parquet")
    ```

A shapefile with a `.cpg` or a language driver id needs no option. Names follow
Python's codec registry, so `CP932`, `Shift_JIS`, `GBK`, `CP936`, `CP1251`,
`CP1252` and `latin1` all work. `Shift_JIS` and `GB2312` are read as their
Windows supersets CP932 and GBK, which is what files labeled that way hold.
gpio does not fetch the `.cpg` of a remote shapefile, so pass `--encoding` for
one that is not UTF-8. For other GDAL formats the name is passed to GDAL as its
`ENCODING` open option.

The CSV reader decodes UTF-8, UTF-16 and Latin-1 on its own, and the common
names are translated for it (`ISO-8859-1` and `latin1` both reach it as
Latin-1). Every other encoding, CP1252 included, comes from DuckDB's
`encodings` extension, which gpio loads on demand. Offline, without a cached
copy, the error names the extension. Parquet carries UTF-8 already, so the
option is refused there.

### Skip Hilbert Ordering

For faster conversion when spatial ordering isn't critical:

<!-- doctest: setup="gpio convert geopackage input.parquet large.gpkg" -->
```bash
gpio convert large.gpkg output.parquet --skip-hilbert
```

Trade-off: Faster conversion but less optimal for spatial queries.

### Memory on Very Large Inputs

Hilbert ordering sorts the whole input, so a conversion larger than memory
spills the sort to disk under `TMPDIR`. gpio caps DuckDB's write at half the
memory ceiling it detects — physical RAM, or the container or batch-job (Slurm)
cgroup limit when that is lower — leaving room for the memory DuckDB allocates
outside its limit. Set the cap yourself with `--write-memory`:

<!-- doctest: setup="gpio convert geopackage input.parquet large.gpkg" -->
```bash
gpio convert large.gpkg output.parquet --geoparquet-version 2.0 --write-memory 8GB
```

If DuckDB reports `Out of Memory Error` rather than spilling, raise the limit
or point `TMPDIR` at a volume with room for the spill. See
[Write Strategies](write-strategies.md#memory-configuration).

### Custom Compression

Control compression type and level:

<!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' input.shp places.geojson" -->
```bash
# GZIP compression
gpio convert input.shp output.parquet --compression GZIP --compression-level 6

# Uncompressed (not recommended)
gpio convert input.geojson uncompressed.parquet --compression UNCOMPRESSED
```

Available compression types:
- `ZSTD` (default, level 15) - Best compression + speed balance
- `GZIP` (level 1-9) - Wide compatibility
- `BROTLI` (level 1-11) - High compression
- `LZ4` - Fastest decompression
- `SNAPPY` - Fast compression
- `UNCOMPRESSED` (or `NONE`) - No compression

The level's range is the codec's, and an unset level is the codec's default
on every write path, the DuckDB `COPY` paths included. `LZ4_RAW` is not
accepted: `LZ4` already writes Parquet's `LZ4_RAW` codec.

### GeoParquet Version

Control the GeoParquet encoding version written to output.

**Auto-detection (default):** when `--geoparquet-version` is not specified, the
output version is resolved from the input:

- **GeoParquet 2.0 input** → stays 2.0 (no silent downgrade to 1.1)
- **Bare native geo types** (Parquet `GEOMETRY`/`GEOGRAPHY` columns without
  `geo` metadata) → upgraded to 2.0
- **GeoParquet 1.x input** → written as 1.1
- **Non-GeoParquet input** (Shapefile, GeoJSON, ...) → written as 1.1

Auto-detection applies to both `gpio convert` and `gpio convert reproject`. An
explicit `--geoparquet-version` always wins. The Python API resolves the
version the same way, so `gpio.read('native.parquet').write('out.parquet')`
writes true 2.0 native output just like the CLI.

The "bare native geo types" rule holds for an in-memory Arrow table too: a table
with no `geo` metadata whose geometry field declares a GeoArrow extension type —
whether PyArrow resolved that type or it arrives as an `ARROW:extension:name`
field-metadata key — is the same shape as a native-geo file, and auto mode
writes it as 2.0. A `geo` block that declares a version still wins over both.

=== "CLI"

    ```bash
    # Auto mode: a 2.0 input stays 2.0
    gpio convert input_v2.parquet output.parquet

    # Auto mode: reproject preserves the input version too
    gpio convert reproject input_v2.parquet output_3857.parquet --dst-crs EPSG:3857

    # Explicit version always wins
    gpio convert input_v2.parquet output_v1_1.parquet --geoparquet-version 1.1
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Auto mode: a 2.0 or native-geo input stays/becomes 2.0
    gpio.read('input_v2.parquet').write('output.parquet')

    # Explicit version always wins
    gpio.read('input_v2.parquet').write(
        'output.parquet', geoparquet_version='1.1'
    )
    ```

**Explicit versions:**

=== "CLI"

    <!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' input.shp places.geojson" -->
    ```bash
    # GeoParquet 1.1 with native GeoArrow nested-coordinate encoding
    # (no bbox column; incompatible mixed-geometry columns fall back to WKB)
    gpio convert input.geojson output.parquet --geoparquet-version 1.1-geoarrow

    # GeoParquet 1.0 with WKB encoding
    gpio convert input.shp v1_0.parquet --geoparquet-version 1.0

    # GeoParquet 1.1 with WKB encoding (default)
    gpio convert input.shp v1_1.parquet --geoparquet-version 1.1
    ```

=== "Python"

    <!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' input.shp places.geojson" -->
    ```python
    import geoparquet_io as gpio

    # GeoParquet 1.1 with native GeoArrow nested-coordinate encoding
    # Converts geometry from any input (GeoJSON, Shapefile, GeoPackage, CSV, WKB GeoParquet)
    # to native GeoArrow types. No bbox column is added.
    # Columns mixing incompatible geometry types fall back to WKB.
    gpio.convert('input.geojson').write(
        'output.parquet', geoparquet_version='1.1-geoarrow'
    )

    # GeoParquet 1.0 with WKB encoding
    gpio.convert('input.shp').write(
        'output.parquet', geoparquet_version='1.0'
    )
    ```

Available versions:
- `1.0` — GeoParquet 1.0 with WKB encoding
- `1.1` — GeoParquet 1.1 with WKB encoding (default for 1.x and non-GeoParquet inputs)
- `1.1-geoarrow` — GeoParquet 1.1 with native GeoArrow (nested-coordinate) encoding; no bbox
  column; compatible geometry type mixes are promoted (e.g. Polygon + MultiPolygon →
  MultiPolygon); incompatible mixes fall back to WKB
- `2.0` — GeoParquet 2.0 with native Parquet geo types
- `parquet-geo-only` — Native Parquet geo types without GeoParquet metadata

A GeoArrow-native input (a GeoParquet 1.1 file whose geometry is a coordinate
struct rather than WKB) keeps that encoding: auto mode and `1.1` both write
`1.1-geoarrow`, since GeoParquet 1.1 permits the six GeoArrow encodings beside
WKB. `1.0`, `2.0` and `parquet-geo-only` are WKB-only, and gpio does not
re-encode a coordinate struct as WKB, so asking for one of them over such an
input is refused rather than written as a file whose metadata contradicts its
schema.

### Verbose Output

Track progress and see detailed information:

<!-- doctest: setup="gpio convert geopackage input.parquet input.gpkg" -->
```bash
gpio convert input.gpkg output.parquet --verbose
```

Shows:
- Geometry column detection
- Dataset bounds calculation
- Bbox column creation
- Hilbert ordering progress
- File size and validation

### Output Validation

`gpio convert geoparquet` checks the metadata of the file it has written. If a check
fails, the command says which one and exits with code 1. A file that was already at the
output path is left as it was, also with `--overwrite`. If there was none, the new file
is kept, since it holds every converted row: look at it with
`gpio check spec output.parquet` before you use or delete it. When the output goes to
stdout, nothing is written there.

The cause is usually in the input's own `geo` metadata, which convert carries over: an
`epoch` on EPSG:4326, OGC:CRS84 or EPSG:3857, or an entry for a column that is gone.
Correct it at the source if you can. Otherwise drop the whole `geo` block, then write a
new one:

=== "CLI"

    ```bash
    gpio convert geoparquet data.parquet plain.parquet --geoparquet-version parquet-geo-only
    gpio convert geoparquet plain.parquet output.parquet --geoparquet-version 1.1
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    gpio.read('data.parquet').write('plain.parquet', geoparquet_version='parquet-geo-only')
    gpio.read('plain.parquet').write('output.parquet', geoparquet_version='1.1')
    ```

The rows and each column's CRS and edges stay. The epoch goes, and so does `orientation`. The
choice of primary column goes too: with several geometry columns, check it in the result
with `gpio inspect meta`. Without `--geoparquet-version` the second command writes 2.0.
The Python steps leave the geometry types of a second geometry column empty and give it no
bbox; the commands measure both.

A remote output is not checked, because that would read it back. Run `gpio check spec`
on its URL. In Python, `Table.write()` does not check either: call `gpio.validate(path)`.

## Examples

### Basic Shapefile Conversion

=== "CLI"

    <!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' buildings.shp places.geojson" -->
    ```bash
    gpio convert buildings.shp converted_buildings.parquet
    ```

    Output:
    ```
    Converting buildings.shp...
    Done in 2.3s
    Output: buildings.parquet (4.2 MB)
    ✓ Output passes GeoParquet validation
    ```

=== "Python"

    <!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' buildings.shp places.geojson" -->
    ```python
    import geoparquet_io as gpio

    gpio.convert('buildings.shp').sort_hilbert().write('buildings.parquet')
    ```

### Large Dataset Without Hilbert

=== "CLI"

    <!-- doctest: setup="gpio convert geopackage input.parquet large_dataset.gpkg" -->
    ```bash
    gpio convert large_dataset.gpkg output.parquet --skip-hilbert
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    ```

    <!-- doctest: setup="gpio convert geopackage input.parquet large_dataset.gpkg", prelude="import geoparquet_io as gpio" -->
    ```python
    # Python doesn't sort by default, so just skip sort_hilbert()
    gpio.convert('large_dataset.gpkg').write('output.parquet')
    ```

Skips Hilbert ordering for faster processing on large files.

### Custom Compression Settings

```bash
gpio convert roads.geojson roads_zstd22.parquet \
  --compression ZSTD \
  --compression-level 22 \
  --verbose
```

Maximum ZSTD compression with progress tracking.

### Convert and Inspect

<!-- doctest: needs-ogr, setup="ogr2ogr -f 'ESRI Shapefile' input.shp places.geojson" -->
```bash
# Convert
gpio convert input.shp output.parquet

# Verify
gpio inspect output.parquet

# Validate
gpio check all output.parquet
```

## Tabular Sources: CSV, TSV and Parquet Without Geometry

A source whose coordinates sit in ordinary columns — a CSV, or a **Parquet file
that carries no geometry column at all** — gets its geometry built from those
columns. Scientific archives are full of the second kind: a table of
observations with `LAT` and `LON` columns and no `geo` metadata, which used to
fail with "No geometry column detected".

=== "CLI"

    ```bash
    # Auto-detect WKT or lat/lon, CSV or Parquet alike
    gpio convert points.csv points.parquet
    ```

    <!-- doctest: skip="needs a CSV with a 'geom_wkt' column, and a Parquet file with no geometry" -->
    ```bash
    # Name the columns when auto-detection cannot
    gpio convert data.csv out.parquet --wkt-column geom_wkt
    gpio convert data.csv out.parquet --lat-column lat --lon-column lng

    # Same flags, Parquet input
    gpio convert observations.parquet out.parquet --lat-column LAT --lon-column LON

    # Custom delimiter (CSV/TSV only)
    gpio convert data.txt out.parquet --delimiter "|"
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    gpio.convert("points.csv").sort_hilbert().write("points.parquet")
    ```

    <!-- doctest: skip="needs a CSV with a 'geom_wkt' column, and a Parquet file with no geometry" -->
    ```python
    gpio.convert("data.csv", wkt_column="geom_wkt").write("out.parquet")
    gpio.convert("data.csv", lat_column="lat", lon_column="lng").write("out.parquet")
    gpio.convert(
        "observations.parquet", lat_column="LAT", lon_column="LON"
    ).write("out.parquet")
    ```

The lat/lon columns are replaced by a single `geometry` column; every other
column is carried through. A row missing a coordinate keeps its attributes and
gets NULL geometry.

When auto-detection finds no geometry and no columns are named, the conversion
fails with "No geometry column detected". Pass `--allow-no-geometry` to write
the table as plain Parquet instead.

### What Auto-Detection Looks For

WKT first, then a lat/lon pair:

| Step | Matches |
|------|---------|
| WKT column | `wkt`, `geometry`, `geom`, `the_geom`, `shape` — the value is parsed before it is believed |
| Exact lat/lon names | `lat`/`lon`, `latitude`/`longitude`, `lng`, `long`, and `y`/`x` |
| Matching numeric pair | Two numeric columns alike but for the axis word: `decimalLatitude`/`decimalLongitude`, `lat_dd`/`lon_dd`, `LATITUDE_WGS84`/`LONGITUDE_WGS84`, `location.lat`/`location.lon` |

Words are matched whole, so a column like `GCLONG01` is not mistaken for a
longitude. When several matching pairs exist — `pickup_latitude`/
`pickup_longitude` beside `dropoff_latitude`/`dropoff_longitude` — the first is
used and the others are named in a warning; pass `--lat-column`/`--lon-column`
to choose. A Parquet file that already has a geometry column is never
reinterpreted: those flags are refused for it, and auto-detection does not run.

A mistyped name is answered with the nearest column names rather than a bare
failure:

```
Error: column 'LONG' not found in input. Did you mean 'LON'?
Available columns: OBS_TIMESTAMP, MSG_TYPE, ... (+161 more)
```

### CRS and Validation

Default: WGS84 (EPSG:4326). Override with `--crs` for WKT data — in a CSV or
in a Parquet file whose geometry gpio is building from its columns:

<!-- doctest: skip="needs projected.csv, which the harness does not seed" -->
```bash
gpio convert projected.csv out.parquet --crs EPSG:3857
```

`--crs` is still refused for a source that states its own CRS (a GeoPackage,
a shapefile, a Parquet file with a `geo` block).

Validates lat/lon ranges (-90 to 90, -180 to 180). Warns on large coordinates suggesting projected CRS.

### Invalid Geometries

Fails on invalid WKT by default. Skip the unparsable rows with
`--skip-invalid`:

<!-- doctest: skip="needs messy.csv, which the harness does not seed" -->
```bash
gpio convert messy.csv out.parquet --skip-invalid
```

A row whose geometry column is *empty* is not invalid — it is a row without
geometry. Those rows are kept either way, with NULL geometry, so their
attributes survive the conversion; they sort after the ordered rows, as they do
for every other input format.

Skips rows whose geometry does not parse; the output is still Hilbert-ordered
(add `--skip-hilbert` to keep the input order). Mixed geometry types supported.

### Delimiters

Auto-detects comma and tab. Override with `--delimiter` for semicolon, pipe, or any single character.

<!-- doctest: skip="needs a CSV with the quirks the example describes" -->
```bash
gpio convert data.csv out.parquet --delimiter ";"
```

## Columns Whose Names Differ Only by Case

Some sources carry two columns whose names differ only by case -- most often a
GeoServer WFS response, where the driver materialises the feature-level `id`
member beside the publisher's own `Id`. DuckDB identifiers are
case-insensitive, so such a file cannot be read as it stands.

`convert` keeps both columns: the first spelling it meets keeps its name, and
each later collision is suffixed (`Id` becomes `Id_1`). Parquet field names are
case-sensitive, so nothing is dropped, and every rename is logged. Sources
without a collision are unaffected. An attribute with the geometry column's name,
such as a GeoJSON property called `geom`, also keeps its name, and the geometry
column is suffixed.

=== "CLI"

    <!-- doctest: skip="needs a source carrying both 'id' and 'Id'" -->
    ```bash
    gpio convert geoparquet counties.geojson counties.parquet
    # Renamed column "Id" to "Id_1": it collides with an earlier column
    # under DuckDB's case-insensitive identifiers
    ```

=== "Python"

    <!-- doctest: skip="needs a source carrying both 'id' and 'Id'" -->
    ```python
    import geoparquet_io as gpio

    # columns land as 'id' and 'Id_1'
    gpio.convert('counties.geojson').write('counties.parquet')
    ```

A Parquet input is different: DuckDB renames one of the columns by itself, without
a message, so the commands that rewrite a Parquet file through DuckDB refuse one
with two such columns and name them. Rename one of them first, for example with pyarrow.

## Column Types After a Rewrite

`convert`, `sort`, `add`, `extract`, `partition` and `check --fix` read a Parquet
file through DuckDB, which has fewer column types than Arrow. The values stay the
same, apart from the nanoseconds noted below, but some columns come back as
another type:

| Arrow type in the input | Type in the output |
|---|---|
| `duration` | `int64`, a count in the input's unit (the unit is not kept) |
| `timestamp` with a time zone | `timestamp[us, tz=UTC]`: the same instant, without the zone's name; nanoseconds are cut to microseconds |
| `timestamp[ms]` | `timestamp[us]` |
| `time32[ms]` | `time64[us]` |
| `fixed_size_list` | `list` |
| `fixed_size_binary` | `binary` |
| `dictionary` | the type of its values |
| `halffloat` | `float` |

With `gpio extract --write-strategy streaming` or `in-memory`, and in GeoParquet `1.1-geoarrow` output, a zoned timestamp carries your
session's time zone instead of UTC, still for the same instant, and lists, strings
and binary columns can come back as their `large_` variants.

With DuckDB 1.5, a `decimal` column wider than 38 digits would come back as wrong
numbers, so these commands refuse the file and name the column. Cast it to a
narrower decimal or to a string first, or leave it out with
`gpio extract --exclude-cols` and no `--where`. `gpio inspect` shows no value for
such a column.

## Performance

The convert command uses DuckDB's spatial extension - the fastest option for GeoParquet conversion, especially for large files.

**Benchmarks on representative datasets:**

| Dataset | Size | Features | DuckDB | PyOGRIO | ogr2ogr | Fiona |
|---------|------|----------|--------|---------|---------|-------|
| GAUL L2 Shapefile | 739 MB | 45k | **4.6s** | 5.9s | 4.1s | 187s |
| Argentina Roads | 1.1 GB | 3.5M | **30s** | 66s | 117s | 349s |

DuckDB also uses significantly less memory than alternatives (near-zero vs 600MB-2GB for GeoPandas).

To run your own benchmarks:

```bash
gpio benchmark compare input.geojson --iterations 3
```

See [`gpio benchmark`](../cli/benchmark.md) for details.

## See Also

- [CLI Reference: convert](../cli/convert.md)
- [benchmark command](../cli/benchmark.md) - Compare conversion performance
- [add command](add.md) - Add indices to existing GeoParquet
- [sort command](sort.md) - Sort existing GeoParquet spatially
- [check command](check.md) - Validate and fix GeoParquet files
