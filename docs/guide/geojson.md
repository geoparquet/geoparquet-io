# GeoJSON Conversion

gpio can convert GeoParquet files to GeoJSON format, with a focus on streaming output for vector tile generation workflows.

## Overview

The `gpio convert geojson` command supports two modes:

1. **Streaming Mode** (default): Outputs newline-delimited GeoJSON (GeoJSONSeq) to stdout, designed for piping to tools like tippecanoe
2. **File Mode**: Writes a standard GeoJSON FeatureCollection to a file

### Numbers That Are Not Finite

JSON has no `NaN` or `Infinity`, so every output writes them as `null`: in a property,
at any depth of a list, struct or map, and in a JSON column. Text such as `"NaN"` is
kept. A feature whose `--id-field` value is not finite has no `id`, as with a missing
value.

A geometry with a `NaN` or infinite Z or M is written in 2D. One with such an X or Y
has no place on the map: its `geometry` is `null` and it has no `bbox`. For an infinite
X or Y in a file that is not reprojected, gpio first has to know that the other
coordinates are lon/lat. If the file does not declare its extent, that cannot be
measured, and the export stops and names the geometry; `--keep-crs` skips the check.
With `--no-repair-geometry`, a polygon with such an X or Y stops the export with an error
from the geometry library, before anything is published.

### Non-planar edges

GeoJSON defines straight Cartesian segments, so the same coordinates cannot
preserve spherical or ellipsoidal edges. gpio refuses GeoJSON and PMTiles export
when the exported geometry column declares a recognized non-planar algorithm,
including a native Parquet `GEOGRAPHY` type or a GeoArrow edge declaration.
This prevents planar repair or precision reduction from turning a valid polar
polygon into lines or an empty polygon. See
[RFC 7946 section 3.1.1](https://www.rfc-editor.org/rfc/rfc7946#section-3.1.1).

The restriction applies to file and Arrow IPC input, GeoJSONSeq and
FeatureCollection output, and PMTiles create, chunks and pyramids. It also applies
to `Table.to_geojson()`, `Table.write('output.geojson')` and
`ops.convert_to_geojson()`. No output is written or overwritten when this check
fails. `--no-repair-geometry`, `repair_geometry=False` and `--keep-crs` do not
bypass it.

The declaration sets the conversion contract even for point-only, null or empty
input. A planar exported geometry can still be written when a secondary column
declares non-planar edges. An explicit `edges: planar` in the geo block takes
precedence over a GeoArrow or native edge type, matching GeoParquet writes.

The same refusal covers GeoPackage, FlatGeobuf, Shapefile and CSV output, which
say no more about edge interpolation than GeoJSON does — see
[Non-planar Edges Are Not Exportable](convert.md#non-planar-edges-are-not-exportable).

Keep non-planar data in GeoParquet, or first use a geodesic-aware tool to densify
and cut the shapes into a planar representation. gpio does not yet provide that
conversion. Removing the edge declaration alone changes the geometry's meaning.

`gpio pmtiles create` and `ops.create_pmtiles()` require an inspectable file
before starting the tiler. They reject `-` as input. First save an Arrow IPC
stream with `gpio extract geoparquet - saved.parquet`, then pass `saved.parquet`
to PMTiles. GeoJSON conversion still accepts planar Arrow IPC input directly.

## Streaming to tippecanoe for PMTiles

The primary use case is generating PMTiles or MBTiles from GeoParquet data by piping to [tippecanoe](https://github.com/felt/tippecanoe):

<!-- doctest: needs-tippecanoe -->
```bash
# Basic PMTiles generation
gpio convert geojson buildings.parquet | tippecanoe -P -o buildings.pmtiles

# With layer name
gpio convert geojson roads.parquet | tippecanoe -P -l roads -o roads.pmtiles

# Generate MBTiles instead
gpio convert geojson data.parquet | tippecanoe -P -o tiles.mbtiles
```

### Why Streaming Works with tippecanoe

The streaming output includes RFC 8142 record separators by default. These special characters (`\x1e`) enable tippecanoe's **parallel mode** (`-P` flag), which significantly speeds up tile generation by allowing tippecanoe to process features in parallel.

<!-- doctest: needs-tippecanoe -->
```bash
# The -P flag tells tippecanoe to read in parallel mode
gpio convert geojson data.parquet | tippecanoe -P -o output.pmtiles
```

If you're piping to a tool that doesn't support RFC 8142, disable the separators:

<!-- doctest: skip="pipes into a placeholder tool that stands in for the reader's own" -->
```bash
gpio convert geojson data.parquet --no-rs | some-other-tool
```

### Using gpio pmtiles (Built-in)

`gpio pmtiles create` uses [tylertoo](https://github.com/geoparquet-io/tylertoo),
installed with gpio. No separate tiler executable is needed. tylertoo is pre-1.0;
please report tiling problems to [tylertoo issues](https://github.com/geoparquet-io/tylertoo/issues)
and gpio integration problems to gpio.

The default layer name is the output filename without its extension. Attribution
defaults to a link to geoparquet.io. A lon/lat file goes directly to tylertoo.
Filters, column selection, an explicit `--src-crs`, a declared CRS other than
WGS84 lon/lat, or a directory, glob or `key=value` path go through gpio into
temporary GeoParquet, which is then tiled. This preserves DuckDB SQL support,
partition keys as properties, and PROJ's datum/grid shifts; tylertoo's own
reprojection does not apply grid shifts.

`--bbox` and `--where` apply in the file's own CRS, so a file in metres takes a
bbox in metres; the result is reprojected afterwards. With an explicit
`--src-crs` the file is reprojected first and both see lon/lat. Coordinates that
are not reprojected must lie within lon/lat range, or the run is refused with a
hint to name the CRS with `--src-crs`.

The archive's `name` is the output filename without its extension; change it
with `-- --name "My map"`. When selecting columns, gpio keeps the
`--layer-by-column` column too; tylertoo uses it for routing and omits it from
feature properties.

=== "CLI"

    <!-- doctest: menu -->
    ```bash
    gpio pmtiles create buildings.parquet buildings.pmtiles
    gpio pmtiles create buildings.parquet detail.pmtiles --min-zoom 4 --max-zoom 14
    gpio pmtiles create data.parquet selected.pmtiles --where "name IS NOT NULL" --include-cols name
    gpio pmtiles create data.parquet layers.pmtiles --where "name = 'Diare'" --layer-by-column address
    gpio pmtiles create buildings.parquet credited.pmtiles --attribution '&copy; OpenStreetMap contributors'
    gpio pmtiles create buildings.parquet buildings.pmtiles --force
    gpio pmtiles create buildings.parquet native.pmtiles -- --verbatim --partition-wave=2
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio
    from geoparquet_io.api import ops

    ops.create_pmtiles("buildings.parquet", "buildings.pmtiles")
    ops.create_pmtiles("data.parquet", "selected.pmtiles",
                      where="name IS NOT NULL", include_cols="name")
    ops.create_pmtiles("buildings.parquet", "buildings.pmtiles", force=True,
                      attribution="&copy; OpenStreetMap contributors")
    ops.create_pmtiles("buildings.parquet", "native.pmtiles",
                      tylertoo_args=["--verbatim", "--partition-wave=2"])
    gpio.read("data.parquet").head(50).create_pmtiles("sample.pmtiles", max_zoom=10)
    ```

A Table still viewing its source tiles that file; a derived Table writes its rows
to a temporary GeoParquet first. File input is required: save stdin before tiling.
Levelled overview files are refused; use `tylertoo export-pmtiles` to respect
their levels. Empty input is an error. A failed or interrupted run preserves the
previous archive and removes staged files; a killed run's stage is collected by a later run into
the same directory once it is a day old. Use `--force` / `force=True` to replace
an existing output. An output, or a native option's file, that is also an input
is refused, and so is a native option's file that is the archive itself.

#### Defaults and tuning

The backends produce different tiles. With no zoom or size options, tylertoo uses
max zoom **14**, a **500 KiB gzip-compressed tile cap** and a **2 MiB raw MVT
backstop**. Its native defaults thin features by zoom and reduce dense tiles
using its size valve, which can merge lines/polygons and drop features. These
are targets: some tiles can remain over the caps with warnings. Features dropped
by the caps are always reported, for example `113187 tile feature(s) dropped by
the size valve`; pass `--no-tile-size-limit` to lift both caps. Low zooms are
still thinned; `-- --verbatim` disables thinning, simplification and density
reduction, and removes the default caps. See `python -m tylertoo tiles --help`
for the native controls.

`--maximum-tile-bytes` / `maximum_tile_bytes` sets the compressed cap in bytes.
The 2 MiB raw cap still applies, so to raise the limit well above the default
also pass `--no-tile-size-limit` / `no_tile_size_limit=True`; your
compressed cap still applies. `--tile-size-limit` keeps native limits.
`--no-simplification-of-shared-nodes` preserves shared polygon borders;
`--simplification-of-shared-nodes` matches tylertoo's default. GPIO options left
as `None` in Python use the chosen backend's defaults.

=== "CLI"

    <!-- doctest: menu -->
    ```bash
    gpio pmtiles create dense.parquet tiles.pmtiles --no-tile-size-limit
    gpio pmtiles create dense.parquet tiles.pmtiles --maximum-tile-bytes 1000000
    ```

=== "Python"

    ```python
    from geoparquet_io.api import ops

    ops.create_pmtiles("dense.parquet", "uncapped.pmtiles", no_tile_size_limit=True)
    ops.create_pmtiles("dense.parquet", "capped.pmtiles", maximum_tile_bytes=1_000_000)
    ```

Native options follow CLI `--`, or use `tylertoo_args=[...]` in Python. They are
appended unchanged: duplicate flags and additional positional input/output paths
are rejected by tylertoo. They are refused with the tippecanoe backend.

`--precision`, `--no-repair-geometry`, either setting of
`--simplify-only-low-zooms` or `--drop-densest-as-needed`, and `--chunks` require
`--backend tippecanoe`. tylertoo repairs geometry itself; gpio does not translate
these controls into approximate native settings.

#### Returning to tippecanoe

Install tippecanoe (`brew install tippecanoe` on macOS or
`sudo apt install tippecanoe` on Ubuntu) and select it explicitly. This preserves
the historical defaults: guessed maximum zoom, precision 6, geometry repair,
`--simplify-only-low-zooms`, shared-node preservation, no tile size limit, and
`--drop-densest-as-needed`. With no size limit, drop-densest has nothing to drop
against; use `--tile-size-limit` or an explicit byte cap for dense data.

=== "CLI"

    <!-- doctest: needs-tippecanoe, menu -->
    ```bash
    gpio pmtiles create buildings.parquet buildings.pmtiles --backend tippecanoe
    gpio pmtiles create dense.parquet tiles.pmtiles --backend tippecanoe --tile-size-limit --max-zoom 14
    # Each default has an opposite flag
    gpio pmtiles create data.parquet tiles.pmtiles --backend tippecanoe \
      --no-simplify-only-low-zooms --simplification-of-shared-nodes --no-drop-densest-as-needed
    ```

=== "Python"

    <!-- doctest: needs-tippecanoe -->
    ```python
    from geoparquet_io.api import ops

    ops.create_pmtiles("buildings.parquet", "buildings.pmtiles", backend="tippecanoe")
    ops.create_pmtiles("dense.parquet", "tiles.pmtiles", backend="tippecanoe",
                      no_tile_size_limit=False, max_zoom=14)
    ```

Tippecanoe uses the output stem as the tileset name and description. Its recorded
command keeps the tiling options but names no local directory.

#### Chunking very large inputs (`--chunks`)

`--chunks` is tippecanoe-only. `--temporary-directory` puts the scratch somewhere it fits. `--chunks` stops it
being enormous in the first place: gpio splits the input into an `NxM` grid of
disjoint spatial chunks, tiles each one, and merges them with `tile-join`, so
peak scratch is bounded by the chunk rather than the dataset. `--max-zoom` is
required with it (see below).

=== "CLI"

    <!-- doctest: needs-tippecanoe -->
    ```bash
    gpio pmtiles create buildings.parquet out.pmtiles --backend tippecanoe --chunks 2x2 --max-zoom 14
    ```

=== "Python"

    <!-- doctest: needs-tippecanoe -->
    ```python
    from geoparquet_io.api import ops

    ops.create_pmtiles('buildings.parquet', 'out.pmtiles', backend='tippecanoe', chunks='2x2', max_zoom=14)
    ```

**The input is split once, on disk.** One DuckDB pass — the same single-scan
partitioned write `gpio partition` uses — writes each non-empty chunk to
`<output>.parts/chunk_<row>_<col>.parquet`. Each chunk is then streamed to
tippecanoe the way a whole file is, so memory stays flat; an ocean chunk with
no features is simply absent and never fails the join.

**Features are assigned by centroid, not by bounding box.** `--bbox` selects
features that *intersect* a box, so a polygon straddling a chunk edge would be
tiled by both neighbours and appear twice in the joined archive — a visible
seam under translucent fills. Each feature lands in exactly one chunk by its
centroid, and the grid index is clamped so a centroid that a rounded bbox
covering places just outside the dataset bounds still tiles. For the same
reason `--bbox` cannot be combined with `--chunks`: filter first with
`gpio extract --bbox`, then chunk the result. `--where` and `--include-cols`
are applied while splitting. With `--src-crs`, `--where` sees longitude and
latitude, so the matching rows are first reprojected into a scratch file.

**Failed runs resume.** These runs take hours; losing the last chunk should not
cost the first eleven. A chunk's archive gets its final name only once
tippecanoe has finished it, so a re-run reuses exactly the complete parts, and
a `manifest.json` records the input, grid, filters and tiling flags the parts
were built with — a re-run with different options is refused rather than
joining a stale grid into the archive. The directory is removed once the join
succeeds.

!!! note "Why `--max-zoom` is required"

    Without it tippecanoe guesses a maximum zoom per run (`-zg`), and it would
    guess differently for a dense chunk and a sparse one. The joined archive
    would claim the dense chunk's maximum while the sparse regions had no
    tiles above their own guess — blank map past that zoom.

!!! note "Chunking is not bit-identical to a single pass"

    Every source feature survives and none is duplicated, but
    `--simplify-only-low-zooms` generalizes each chunk against only its own
    neighbours, so low-zoom geometry can differ slightly from a whole-dataset
    run. Use the smallest grid that fits your disk rather than the largest.

    A levelled overview GeoParquet (one carrying the `geo:overviews` footer
    key) is rejected: in `duplicating` mode every feature appears at every
    level, so chunking would stack all levels into the same tiles. Tile those
    with `tylertoo export-pmtiles`, which reads the levels as written.

#### Scratch space (`--temporary-directory`)

tippecanoe sorts the whole input on disk before it writes a tile, and that
scratch is **several times the input, not the output**. Tiling 168M polygons at
`-Z 12 -z 14` (~12 GB of GeoParquet in, ~34 GB of PMTiles out) accumulated
**~270 GB** of scratch. Budget for it.

By default it goes to the OS temp directory (`$TMPDIR`, or `/tmp` when that is
unset) — on macOS the boot volume, which is usually not where your data lives.
Point the run at an existing directory with room; the tiler's scratch and the
temp files of the `gpio` processes feeding it all follow:

=== "CLI"

    <!-- doctest: setup="mkdir -p scratch", setup="gpio process aggregate h3 input.parquet cells.parquet --resolution 5" -->
    ```bash
    gpio pmtiles create buildings.parquet out.pmtiles --temporary-directory scratch

    # Same flag on pyramid, where it also parents the intermediate band archives
    gpio pmtiles pyramid cells.parquet pyramid.pmtiles -t scratch
    ```

=== "Python"

    <!-- doctest: setup="mkdir -p scratch", setup="gpio process aggregate h3 input.parquet cells.parquet --resolution 5" -->
    ```python
    from geoparquet_io.api import ops

    ops.create_pmtiles('buildings.parquet', 'out.pmtiles', temporary_directory='scratch')
    ops.create_pmtiles_pyramid(
        'cells.parquet', 'pyramid.pmtiles', temporary_directory='scratch'
    )
    ```

Without the flag, `TMPDIR` is the knob — the same one every other gpio command
follows, described under [Where Spilled Data Goes](write-strategies.md#where-spilled-data-goes).
tippecanoe does not read that variable itself; gpio passes the resolved
directory to it. tylertoo receives `--spill-dir` and the child's `TMPDIR`.
An explicit AWS profile sets the child's `AWS_PROFILE` and takes precedence over
static environment credentials, while native providers can refresh credentials.
Remote reads and spill behavior follow tylertoo's
[documented behavior](https://geoparquet-io.github.io/tylertoo/reference/tuning/#memory).

!!! warning "A full scratch volume is hard to diagnose"

    tippecanoe creates these files with `mkstemp` + `unlink`, so they have no
    directory entry: they are invisible to `ls` and `du`, and `rm` cannot
    reclaim them. From outside, the disk simply fills with nothing visible
    consuming it, and only killing the process releases the space.

    `tile-join`, used by `--chunks` and by `gpio pmtiles pyramid --backend
    tippecanoe`, accepts no equivalent flag upstream, so its own spill stays
    wherever it puts it.

## PMTiles Pyramids

A fine-grained aggregate (say A5 resolution 10 over billions of buildings) renders beautifully zoomed in but overflows tile limits at low zooms, forcing the tiler to drop the densest cells — exactly the hotspots you care about. `gpio pmtiles pyramid` fixes this by building a **banded archive**: coarser aggregate levels serve low zooms, finer levels take over as you zoom in, and (optionally) the raw features appear at the highest zooms.

Levels come from [`gpio process overview`](process-overview.md) — existing `_r*` siblings are reused, missing ones are built automatically — and each level is pinned to the zoom band where its worst tile fits `--max-tile-kb` (default 500 KB). The bundled tylertoo tiler writes all bands in one run, and they are recorded in the archive metadata under `gpio:pyramid`.

Aggregate bands have no tile-size cap and no thinning, so every cell large enough to draw at a zoom is in its tiles; a cell smaller than one step of the tile's 4096-unit grid is not. The features band has size caps, and is thinned as in `gpio pmtiles create` unless it holds only points.

Without `--max-zoom`, the last aggregate band ends at a zoom that suits its cells: level + 4 for H3 (level 6 ends at zoom 10), the level itself for A5, and 10 for admin areas, or the zoom the band starts at if that is higher. Map clients keep drawing the last zoom's tiles beyond it, and cells stay sharp there. **Admin borders soften when a map is zoomed in much further, so a street-level map may need a higher `--max-zoom`.** The features band always ends at zoom 14, or at `--features-min-zoom` if that is higher.

In the features band, a file of only points (or multipoints) keeps every point from the band's first zoom, up to the 500 KiB tile cap; gpio warns when the cap drops some. **Small polygons such as buildings are thinned heavily near the zoom where the band starts**: of 60,000 building-sized boxes, a band starting at zoom 7 shows 215 there, 16,273 at zoom 10 and all of them from about zoom 11 or 12, depending on building size. Start the band at a higher zoom if you need them all.

`--backend tippecanoe` keeps the previous output: one tippecanoe run per band, merged with `tile-join` (ships with tippecanoe), and a top zoom that tippecanoe guesses. Differences of the default tiler: a `centroid` column (`--out-geometry both`) is not written as a property, a timestamp with time zone is written only when its zone is `UTC` or `+00:00` (gpio warns about the others, `Etc/UTC` included), and with `--layer-mode single` the output name must not contain `:`, `=` or a backslash.

=== "CLI"

    <!-- doctest: skip="needs cells.parquet, which the harness does not seed" -->
    ```bash
    # Auto bands from the tile budget (builds temp overviews if missing)
    gpio pmtiles pyramid cells.parquet cells.pmtiles

    # Explicit overview levels and a capped base band
    gpio pmtiles pyramid cells.parquet out.pmtiles --levels 5 --max-zoom 10

    # Country cells -> region cells -> raw polygons in one archive
    gpio pmtiles pyramid by_region.parquet out.pmtiles \
        --include-features --features-source buildings.parquet --max-zoom 8

    # Start the raw features at zoom 12 (default: one past the base band's
    # max zoom), with an attribution line
    gpio pmtiles pyramid by_region.parquet out.pmtiles \
        --include-features --features-source buildings.parquet --features-min-zoom 12 \
        --attribution '&copy; OpenStreetMap contributors'

    # The previous tiler
    gpio pmtiles pyramid cells.parquet cells.pmtiles --backend tippecanoe
    ```

=== "Python"

    <!-- doctest: needs-tippecanoe, setup="gpio process aggregate h3 input.parquet cells.parquet --resolution 5" -->
    ```python
    from geoparquet_io.api import ops

    ops.create_pmtiles_pyramid('cells.parquet', 'cells.pmtiles')

    ops.create_pmtiles_pyramid(
        'cells.parquet',
        'pyramid.pmtiles',
        include_features=True,
        features_source='buildings.parquet',
        max_zoom=8,
    )

    # The previous tiler
    ops.create_pmtiles_pyramid('cells.parquet', 'previous.pmtiles', backend='tippecanoe')
    ```

### Memory

Band planning (the worst-tile probe) and any overview level built on the fly run
in DuckDB under gpio's usual memory bound: half the memory ceiling (physical RAM,
or the container or Slurm job cap when lower). `--write-memory` (`memory_limit=`
in Python) sets that limit explicitly; the tiler is a separate process and is
not bounded by it.

=== "CLI"

    <!-- doctest: setup="gpio process aggregate h3 input.parquet cells.parquet --resolution 5" -->
    ```bash
    gpio pmtiles pyramid cells.parquet cells.pmtiles --write-memory 8GB
    ```

=== "Python"

    <!-- doctest: setup="gpio process aggregate h3 input.parquet cells.parquet --resolution 5" -->
    ```python
    from geoparquet_io.api import ops

    ops.create_pmtiles_pyramid('cells.parquet', 'cells.pmtiles', memory_limit='8GB')
    ```

### Layer Modes

`--layer-mode` controls how bands map to vector tile layers, which drives how you style them in MapLibre:

| Mode | Layers | MapLibre styling |
|------|--------|------------------|
| `single` | one layer named after the output file | One `source-layer` for everything. Bands never overlap zooms, so a single style layer renders seamlessly across the whole zoom range. |
| `grouped` *(default)* | `aggregate` + `features` | Two style layers: one for `source-layer: "aggregate"` (all cell levels share the schema, so one `fill-color` ramp on `count` just works), one for `source-layer: "features"` (raw attributes differ). |
| `per-level` | `r5`, `r10`, … (or `country`, `region`) + `features` | One style layer per `source-layer` — style each resolution independently, or toggle levels client-side for comparison. |

For example, with the default `grouped` mode:

```js
map.addLayer({
  id: 'cells',
  type: 'fill',
  source: 'pyramid',            // your pmtiles source
  'source-layer': 'aggregate',  // every aggregate band lands here
  paint: {
    'fill-color': ['interpolate', ['linear'], ['get', 'count'],
                   1, '#ffffcc', 10000, '#800026'],
  },
});
```

Because each zoom is served by exactly one band, no zoom-range filtering is needed in the style. The `gpio:pyramid` metadata key lists every band (`level`, `layer`, `minzoom`, `maxzoom`) if a client wants to introspect the archive.

## Common Workflows

### Filter Before Converting

Use `gpio extract` to filter data before conversion to reduce output size:

<!-- doctest: needs-tippecanoe -->
```bash
# Limit rows for testing
gpio extract data.parquet --limit 1000 | \
  gpio convert geojson - | \
  tippecanoe -P -o sample.pmtiles
```

<!-- doctest: skip="filters on 'population', a column the sample data does not have" -->
```bash
# Filter by bounding box
gpio extract data.parquet --bbox "-122.5,37.5,-122,38" | \
  gpio convert geojson - | \
  tippecanoe -P -o sf.pmtiles

# Filter by column values
gpio extract data.parquet --where "population > 10000" | \
  gpio convert geojson - | \
  tippecanoe -P -o cities.pmtiles
```

```bash
# End the pipeline in a GeoJSON file instead of a pipe
gpio extract data.parquet --limit 1000 | \
  gpio convert geojson - sample.geojson
```

Reading from stdin with `-` works in both modes: pipe onward without an output
file to get newline-delimited GeoJSON, or name an output file to get a
`FeatureCollection` written there.

### Select Specific Columns

Reduce output size by selecting only needed columns:

<!-- doctest: needs-tippecanoe -->
```bash
gpio extract data.parquet --include-cols name,address | \
  gpio convert geojson - | \
  tippecanoe -P -o output.pmtiles
```

### Transform Before Converting

Apply spatial operations before conversion:

<!-- doctest: needs-tippecanoe, menu -->
```bash
# Add bbox and sort, then convert
gpio add bbox data.parquet | \
  gpio sort hilbert - | \
  gpio convert geojson - | \
  tippecanoe -P -o output.pmtiles

# Reproject before converting
gpio convert reproject data.parquet - --dst-crs EPSG:4326 | \
  gpio convert geojson - | \
  tippecanoe -P -o output.pmtiles
```

**Tip:** The built-in `gpio pmtiles` command handles reprojection automatically:

=== "CLI"

    <!-- doctest: needs-tippecanoe -->
    ```bash
    # Automatically reproject from EPSG:3857 to WGS84
    gpio pmtiles create data.parquet tiles.pmtiles --src-crs EPSG:3857
    ```

=== "Python"

    <!-- doctest: needs-tippecanoe -->
    ```python
    from geoparquet_io.api import ops

    # Automatically reproject from EPSG:3857 to WGS84
    ops.create_pmtiles(
        input_path="data.parquet",
        output_path="tiles.pmtiles",
        src_crs="EPSG:3857"
    )
    ```

### How the source CRS is read

GeoJSON output is lon/lat (RFC 7946), so gpio reprojects any other input CRS first. It reads the CRS from the `geo` metadata, or from the Parquet GEOMETRY type when there is no `geo` block, and the same rules apply to a file, a stream on stdin and a Python `Table`. A shape that crosses longitude ±180 is [cut there](convert.md#shapes-at-the-date-line), for PMTiles too, and a polygon at a pole gets an edge along it.

| Input CRS | What gpio does |
|-----------|----------------|
| Absent, `OGC:CRS84` or `EPSG:4326` | Writes coordinates as they are |
| A plain lon/lat WGS 84 string such as `WGS84` or `+proj=longlat +datum=WGS84 +no_defs` | Writes coordinates as they are |
| A compound CRS over lon/lat WGS 84, such as `EPSG:4326+5773` | Writes coordinates as they are |
| Another name or PROJ string, such as `NAD83`, `Tokyo` or `+proj=longlat +ellps=GRS80` | Reprojects from the code PROJ matches exactly, or else from the definition PROJ reads |
| Has an authority code PROJ knows (`EPSG:32631`) | Reprojects from that code |
| PROJJSON or WKT with no authority code (a custom Transverse Mercator) | Reprojects from the definition itself |
| An `id` that is malformed or that PROJ does not know, next to a valid definition | Warns once and reprojects from the definition |
| A PROJ string with an `init=` parameter | Fails without reading the file it names |
| Anything PROJ cannot read | Fails and asks for an explicit source CRS |
| Written as it is (absent, unknown or lon/lat CRS) but the extent lies outside lon/lat | Fails and suggests `--src-crs` on `convert reproject`; the extent is the `geo` block's `bbox`, else the bbox column or the geometry |

`--keep-crs` skips all of this, the extent check included, and writes the input coordinates unchanged. When the CRS cannot be read, reproject with an explicit source CRS first:

=== "CLI"

    ```bash
    gpio convert reproject data.parquet fixed.parquet --src-crs EPSG:3857
    gpio convert geojson fixed.parquet out.geojson
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    gpio.read("data.parquet").reproject(source_crs="EPSG:3857").to_geojson("out.geojson")
    ```

## Writing to File

To write a standard GeoJSON FeatureCollection, specify an output file:

=== "CLI"

    ```bash
    # Write to GeoJSON file
    gpio convert geojson data.parquet output.geojson
    ```

    ```bash
    # With options
    gpio convert geojson data.parquet output.geojson --precision 5 --write-bbox
    ```

=== "Python"

    ```python
    import geoparquet_io as gpio

    # Write to GeoJSON file
    gpio.read('data.parquet').to_geojson('output.geojson')

    # With options
    gpio.read('data.parquet').to_geojson(
        'output.geojson',
        precision=5,
        write_bbox=True
    )

    # Get as string (no file output)
    geojson_str = gpio.read('data.parquet').to_geojson()
    ```

File output is generated directly from query results as RFC 7946-compliant GeoJSON; no GDAL is involved.

## Options Reference

| Option | Default | Description |
|--------|---------|-------------|
| `--no-rs` | false | Disable RFC 8142 record separators (streaming only) |
| `--precision N` | 7 | Coordinate decimal precision (RFC 7946 recommends 7) |
| `--write-bbox` | false | Include bbox property for each feature |
| `--id-field COLUMN` | none | Use this column as the GeoJSON feature `id` |
| `--description TEXT` | none | Add a description to the FeatureCollection |
| `--feature-collection` | false | Output a FeatureCollection instead of GeoJSONSeq (streaming only) |
| `--pretty` | false | Pretty-print the JSON output with indentation |
| `--keep-crs` | false | Keep the original CRS instead of reprojecting to WGS84 |
| `--no-repair-geometry` | false | Preserve invalid geometry instead of repairing it with `ST_MakeValid` |
| `--verbose` | false | Show debug output |
| `--aws-profile NAME` | none | AWS profile for S3 files |

### Coordinate Precision

The `--precision` option controls decimal places for coordinates. Lower precision reduces output size but decreases accuracy:

| Precision | Accuracy | Use Case |
|-----------|----------|----------|
| 7 (default) | ~1cm | High accuracy, RFC 7946 default |
| 6 | ~10cm | Most mapping applications |
| 5 | ~1m | City-level visualization |
| 4 | ~10m | Regional maps |

<!-- doctest: needs-tippecanoe -->
```bash
# Reduce precision for smaller output
gpio convert geojson data.parquet --precision 5 | tippecanoe -P -o output.pmtiles
```

### Feature ID Field

Use `--id-field` to specify which column should become the GeoJSON feature `id`:

<!-- doctest: skip="uses attribute columns the sample dataset does not carry" -->
```bash
gpio convert geojson buildings.parquet --id-field osm_id | tippecanoe -P -o output.pmtiles
```

This is useful for feature state in map rendering or for joining data.

### Bounding Box

Include per-feature bounding boxes with `--write-bbox`:

```bash
gpio convert geojson data.parquet output.geojson --write-bbox
```

### Description

Add a description to the FeatureCollection:

```bash
gpio convert geojson data.parquet output.geojson --description "My dataset"
```

### Pretty Print

For human-readable output with indentation:

```bash
gpio convert geojson data.parquet output.geojson --pretty
```

### FeatureCollection Mode (Streaming)

By default, streaming outputs newline-delimited GeoJSONSeq. To output a complete FeatureCollection instead:

```bash
gpio convert geojson data.parquet --feature-collection > output.geojson
```

### No GDAL Layer Creation Options

`gpio convert geojson` does not use GDAL, so there are no layer creation
options to pass: the writer generates GeoJSON directly from query results. The
settings that matter for GeoJSON output are available as dedicated flags
(`--precision`, `--write-bbox`, `--id-field`, `--feature-collection`,
`--pretty`). If you need a GDAL driver option that has no dedicated flag, run
`ogr2ogr` on the output file.

## Performance Tips

1. **Filter first**: Use `gpio extract` to reduce row count before conversion
2. **Select columns**: Only include columns needed for visualization
3. **Lower precision**: Use `--precision 5` or `--precision 6` for smaller output
4. **Pipeline processing**: Chain commands to avoid intermediate files

### Large File Example

<!-- doctest: skip="pipes into tippecanoe and filters on a column the sample data lacks" -->
```bash
# Efficient pipeline for large files
gpio extract large.parquet \
  --bbox "-122.5,37.5,-122,38" \
  --include-cols name,type,height | \
  gpio convert geojson - --precision 5 | \
  tippecanoe -P -z14 -o sf_buildings.pmtiles
```

## Remote Files

Read from S3, GCS, or Azure:

<!-- doctest: skip="needs cloud credentials" -->
```bash
# From S3 with profile
gpio convert geojson s3://bucket/data.parquet --aws-profile my-aws | tippecanoe -P -o output.pmtiles

# From public URL
gpio convert geojson https://example.com/data.parquet | tippecanoe -P -o output.pmtiles
```

## See Also

- [tippecanoe documentation](https://github.com/felt/tippecanoe)
- [PMTiles specification](https://github.com/protomaps/PMTiles)
- [Command Piping](piping.md) - More on gpio piping
- [Extract Guide](extract.md) - Filtering before conversion
- [Convert Guide](convert.md) - Other conversion options
