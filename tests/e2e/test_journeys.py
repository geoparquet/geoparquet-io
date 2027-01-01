"""Ten end-to-end user journeys, run through the installed ``gpio`` binary.

Each ends with ``gpio check all`` plus assertions on rows, columns, CRS and spatial order.
"""

from __future__ import annotations

import json
from collections import Counter

import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path
from tests.conftest import safe_rmtree
from tests.e2e.journey_support import (
    BUILDINGS_GEOJSON,
    BUILDINGS_ROWS,
    FIELDS_5070,
    FIELDS_ROWS,
    PLACES,
    PLACES_ROWS,
    assert_check_all,
    bbox_extent,
    columns,
    leaf_files,
    q,
    requires_gpio,
    rows,
    run_gpio,
    run_pipeline,
    spatial_skip_rate,
    total_rows,
)

pytestmark = [pytest.mark.integration, requires_gpio, pytest.mark.slow]

# Public GeoParquet used by docs/guide/extract.md; journey 9 reads it remotely.
REMOTE_PARQUET_URL = "https://data.source.coop/fiboa/data/si/si-2024.parquet"


def geo_metadata(path) -> dict | None:
    """Return the parsed GeoParquet ``geo`` key, or None for parquet-geo-only files."""
    metadata = pq.read_schema(path).metadata or {}
    raw = metadata.get(b"geo")
    return json.loads(raw) if raw else None


def test_journey_01_geojson_to_geoparquet_and_back(tmp_path):
    """geojson -> convert -> sort hilbert (2.0) -> add bbox -> check all -> geojson."""
    imported = tmp_path / "buildings.parquet"
    sorted_v2 = tmp_path / "buildings_sorted.parquet"
    with_bbox = tmp_path / "buildings_bbox.parquet"
    exported = tmp_path / "buildings_out.geojson"

    run_gpio(["convert", "geoparquet", BUILDINGS_GEOJSON, imported], 1)
    run_gpio(["sort", "hilbert", "--geoparquet-version", "2.0", imported, sorted_v2], 1)
    # convert already wrote a bbox column, so re-adding needs --force; without it gpio exits 0
    # and writes nothing.
    run_gpio(["add", "bbox", "--force", sorted_v2, with_bbox], 1)

    report = assert_check_all(with_bbox, 1)
    assert "Version 2.0.0" in report
    assert "native Parquet GEOMETRY/GEOGRAPHY types" in report

    run_gpio(["convert", "geojson", with_bbox, exported], 1)

    # Row and geometry parity across the whole round trip.
    assert rows(imported) == rows(with_bbox) == BUILDINGS_ROWS
    assert geo_metadata(with_bbox)["version"] == "2.0.0"
    # Explicit encoding: gpio writes UTF-8, and these fixtures carry non-ASCII
    # place names that the Windows locale codec (cp1252) cannot decode.
    features = json.loads(exported.read_text(encoding="utf-8"))["features"]
    assert len(features) == BUILDINGS_ROWS
    assert {f["geometry"]["type"] for f in features} == {"Polygon"}


def test_journey_02_h3_index_then_partition(tmp_path):
    """parquet -> add h3 -> partition h3 -> check all on every leaf; rows conserved."""
    indexed = tmp_path / "places_h3.parquet"
    partitions = tmp_path / "h3_partitions"

    # Finer resolutions trip the tiny-partition guard. `partition h3` reuses the h3_cell column,
    # so the index and partition resolutions must agree.
    run_gpio(["add", "h3", "--resolution", "2", PLACES, indexed], 2)
    assert "h3_cell" in columns(indexed)
    assert rows(indexed) == PLACES_ROWS

    run_gpio(["partition", "h3", "--resolution", "2", indexed, partitions], 2)

    leaves = leaf_files(partitions)
    assert len(leaves) > 1, f"expected several H3 partitions, got {leaves}"
    assert total_rows(partitions) == PLACES_ROWS
    # Every leaf is named after a 15-character H3 cell id.
    assert all(len(leaf.stem) == 15 for leaf in leaves), [leaf.name for leaf in leaves]

    assert_check_all(partitions, 2, all_files=True)
    safe_rmtree(partitions)


def test_journey_03_documented_piping_chains(tmp_path):
    """Two piping chains, run through a real shell; the second is near-verbatim from piping.md."""
    partitions = tmp_path / "quadkey_partitions"
    multi_index = tmp_path / "multi_index.parquet"

    # `partition string` can read from stdin but only writes to a directory; this is the smallest
    # chain that exercises it.
    run_pipeline(
        [
            f"gpio add quadkey {q(PLACES)} -",
            f"gpio partition string --column quadkey --chars 2 - {q(partitions)}",
        ],
        3,
    )
    leaves = leaf_files(partitions)
    assert {leaf.stem for leaf in leaves} == {"03", "12"}
    assert total_rows(partitions) == PLACES_ROWS
    assert_check_all(partitions, 3, all_files=True)

    # piping.md "Add Multiple Spatial Indices", plus `--force` on the first stage: the input
    # already carries a bbox column, and `add bbox` otherwise emits nothing.
    run_pipeline(
        [
            f"gpio add bbox --force {q(PLACES)}",
            "gpio add h3 --resolution 9 -",
            "gpio add quadkey -",
            f"gpio sort hilbert - {q(multi_index)}",
        ],
        3,
    )
    assert rows(multi_index) == PLACES_ROWS
    for expected in ("bbox", "h3_cell", "quadkey"):
        assert expected in columns(multi_index)
    assert_check_all(multi_index, 3)
    safe_rmtree(partitions)


def test_journey_03b_extract_into_partition_chain(tmp_path):
    """piping.md 'Spatial Filter and Partition': filter, index, partition.

    The filtered Arrow IPC stream must carry the `geometry_types` key, or DuckDB refuses the file.
    """
    partitions = tmp_path / "bbox_partitions"
    result = run_pipeline(
        [
            f'gpio extract --bbox "-0.5,10.0,1.0,12.0" {q(PLACES)} -',
            "gpio add quadkey -",
            f"gpio partition string --column quadkey --chars 4 - {q(partitions)}",
        ],
        3,
    )
    assert result.returncode == 0, result.stderr
    assert "Traceback (most recent call last)" not in result.stderr
    assert total_rows(partitions) > 0
    assert_check_all(partitions, 3, all_files=True)


def test_journey_04_stdout_format_bridge(tmp_path):
    """Arrow IPC -> `convert geojson` on stdout -> back to GeoParquet; parity."""
    bridge = tmp_path / "bridge.geojson"
    round_tripped = tmp_path / "round_tripped.parquet"

    # The redirect makes this a streaming bridge: stdout carries the GeoJSONSeq record-separator
    # stream asserted below, while a file output would be a FeatureCollection.
    run_pipeline(
        [
            f"gpio add bbox --force {q(PLACES)} -",
            f"gpio convert geojson - > {q(bridge)}",
        ],
        4,
    )
    stream = bridge.read_text(encoding="utf-8")
    assert "\x1e" in stream, "expected RFC 8142 record separators in the GeoJSONSeq stream"
    assert len([line for line in stream.splitlines() if line.strip()]) == PLACES_ROWS

    run_gpio(["convert", "geoparquet", bridge, round_tripped], 4)
    assert rows(round_tripped) == PLACES_ROWS
    # Attribute columns survive the GeoJSON hop (geometry is renamed by GDAL).
    for expected in ("fsq_place_id", "name", "address"):
        assert expected in columns(round_tripped)
    assert_check_all(round_tripped, 4)


def test_journey_05_reproject_crs_metadata(tmp_path):
    """reproject -> add bbox -> check all, with CRS metadata and round-trip parity."""
    wgs84 = tmp_path / "fields_4326.parquet"
    wgs84_bbox = tmp_path / "fields_4326_bbox.parquet"
    back_to_5070 = tmp_path / "fields_5070.parquet"
    back_bbox = tmp_path / "fields_5070_bbox.parquet"

    source_meta = run_gpio(["inspect", "meta", "--parquet-geo", FIELDS_5070], 5).stdout
    assert "NAD83 / Conus Albers" in source_meta  # the file's declared CRS

    run_gpio(["convert", "reproject", "--dst-crs", "EPSG:4326", FIELDS_5070, wgs84], 5)
    run_gpio(["add", "bbox", wgs84, wgs84_bbox], 5)
    assert_check_all(wgs84_bbox, 5)
    assert rows(wgs84_bbox) == FIELDS_ROWS

    # An absent `crs` means OGC:CRS84. The fixture is labelled EPSG:5070 but its data lies in
    # Europe (~18E, 47N), so assert that extent and not CONUS.
    assert geo_metadata(wgs84_bbox)["columns"]["geometry"].get("crs") is None
    xmin, ymin, xmax, ymax = bbox_extent(wgs84_bbox)
    assert (18.0 < xmin < 18.1) and (18.0 < xmax < 18.1)
    assert (47.1 < ymin < 47.2) and (47.1 < ymax < 47.2)

    # Reprojection consistency: 5070 -> 4326 -> 5070 returns the source extent.
    run_gpio(["convert", "reproject", "--dst-crs", "EPSG:5070", wgs84, back_to_5070], 5)
    run_gpio(["add", "bbox", back_to_5070, back_bbox], 5)
    projected = bbox_extent(back_bbox)
    assert projected[0] == pytest.approx(6753224.77, abs=1.0)
    assert projected[1] == pytest.approx(7301719.76, abs=1.0)
    assert projected[2] == pytest.approx(6758125.10, abs=1.0)
    assert projected[3] == pytest.approx(7306052.75, abs=1.0)


def test_journey_06_aggregate_overview_pyramid(tmp_path):
    """process aggregate h3 -> process overview -> pmtiles pyramid; header sanity."""
    cells = tmp_path / "cells.parquet"
    pmtiles = tmp_path / "cells.pmtiles"

    run_gpio(["process", "aggregate", "h3", PLACES, cells, "--resolution", "6"], 6)
    assert "h3_cell" in columns(cells)
    assert "count" in columns(cells)
    cell_count = rows(cells)
    assert 0 < cell_count < PLACES_ROWS  # 766 points collapse into fewer cells
    counts = pq.read_table(cells, columns=["count"]).column("count").to_pylist()
    assert sum(counts) == PLACES_ROWS  # aggregation conserves the input rows
    assert_check_all(cells, 6)

    # The base level fits the tile budget here, so ask for a coarser level
    # explicitly rather than relying on auto-selection.
    run_gpio(["process", "overview", cells, "--levels", "4"], 6)
    overview = tmp_path / "cells_r4.parquet"
    assert overview.exists()
    assert 0 < rows(overview) < cell_count
    overview_counts = pq.read_table(overview, columns=["count"]).column("count").to_pylist()
    assert sum(overview_counts) == PLACES_ROWS  # roll-up is exact

    run_gpio(["pmtiles", "pyramid", cells, pmtiles], 6)
    header = pmtiles.read_bytes()[:8]
    assert header[:7] == b"PMTiles", header
    assert header[7] == 3, "expected a PMTiles v3 archive"


def test_journey_07_csv_roundtrip(tmp_path):
    """CSV -> convert geoparquet -> add bbox -> sort hilbert -> check all."""
    exported_csv = tmp_path / "places.csv"
    imported = tmp_path / "from_csv.parquet"
    with_bbox = tmp_path / "from_csv_bbox.parquet"
    sorted_out = tmp_path / "from_csv_sorted.parquet"

    # --no-bbox: a re-imported JSON-encoded bbox string cannot back covering
    # metadata, and the import then fails GeoParquet metadata validation.
    run_gpio(["convert", "csv", "--no-bbox", PLACES, exported_csv], 7)
    header = exported_csv.read_text(encoding="utf-8").splitlines()[0]
    assert "wkt" in header

    run_gpio(["convert", "geoparquet", exported_csv, imported], 7)
    run_gpio(["add", "bbox", "--force", imported, with_bbox], 7)
    run_gpio(["sort", "hilbert", with_bbox, sorted_out], 7)

    assert rows(sorted_out) == PLACES_ROWS
    assert "bbox" in columns(sorted_out)
    report = assert_check_all(sorted_out, 7)
    # 766 rows sort into one row group, below the footer check's floor: the
    # report carries the numbers and withholds the verdict rather than pass it.
    assert "Spatial ordering not judged" in report
    assert "may not be optimally spatially ordered" not in report


# Boundaries cut through the places at these lines, so a plain comparison says which country a
# point is in: BF north of the latitude, GH and BJ south of it, west and east of the longitude.
_SPLIT_LAT, _SPLIT_LON = 11.0, 0.5


def _serve_local_overture(tmp_path, monkeypatch) -> dict[str, int]:
    """Replace the Overture release by three boxes; return the places expected in each country."""
    from geoparquet_io.core import admin_datasets, overture

    boxes = {
        "BF": (-5, _SPLIT_LAT, 5, 20),
        "GH": (-5, 0, _SPLIT_LON, _SPLIT_LAT),
        "BJ": (_SPLIT_LON, 0, 5, _SPLIT_LAT),
    }
    release = tmp_path / "division_area.parquet"
    values = ", ".join(f"('{code}', {', '.join(map(str, box))})" for code, box in boxes.items())
    con = get_duckdb_connection()
    con.execute(
        "COPY (SELECT 'country' subtype, code country, NULL::VARCHAR region, true is_land, "
        "ST_MakeEnvelope(x0, y0, x1, y1) geometry, "
        "{'xmin': x0, 'xmax': x1, 'ymin': y0, 'ymax': y1} bbox "
        f"FROM (VALUES {values}) t(code, x0, y0, x1, y1)) TO {sql_path(release)} (FORMAT PARQUET)"
    )
    monkeypatch.setattr(overture, "_cached_release", "2026-01-01.0")
    monkeypatch.setattr(overture, "OVERTURE_S3_TEMPLATE", str(release))
    monkeypatch.setattr(admin_datasets, "get_cache_dir", lambda: tmp_path / "admin-cache")

    points = pq.read_table(PLACES, columns=["bbox"]).column("bbox").to_pylist()
    return dict(
        Counter(
            "BF" if p["ymin"] > _SPLIT_LAT else "GH" if p["xmin"] < _SPLIT_LON else "BJ"
            for p in points
        )
    )


def _invoke_gpio(args: list, journey: int) -> None:
    """Run ``gpio`` in this process, where the local boundaries are patched in."""
    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize("boundaries", ["local", pytest.param("live", marks=pytest.mark.network)])
def test_journey_08_admin_divisions_then_partition(tmp_path, monkeypatch, boundaries):
    """add admin-divisions -> partition admin -> check every leaf.

    ``local`` gates main and needs no network; ``live`` reads Overture in the network lane.
    """
    enriched = tmp_path / "places_admin.parquet"
    partitions = tmp_path / "admin_partitions"
    overture = ["--dataset", "overture", "--levels", "country"]
    if boundaries == "local":
        expected, run = _serve_local_overture(tmp_path, monkeypatch), _invoke_gpio
    else:
        expected, run = {"BF", "BJ", "GH", "TG"}, run_gpio

    run(["add", "admin-divisions", *overture, PLACES, enriched], 8)
    assert rows(enriched) == PLACES_ROWS
    # Check the values here: `partition admin` joins again, so the leaves do not show them.
    added = Counter(pq.read_table(enriched)["overture_country"].to_pylist())
    assert (added if boundaries == "local" else set(added)) == expected

    run(["partition", "admin", *overture, enriched, partitions], 8)
    leaves = {leaf.stem: rows(leaf) for leaf in leaf_files(partitions)}
    assert sum(leaves.values()) == PLACES_ROWS
    assert (leaves if boundaries == "local" else set(leaves)) == expected
    assert_check_all(partitions, 8, all_files=True)
    safe_rmtree(partitions)


@pytest.mark.network
def test_journey_09_remote_extract_then_sort(tmp_path):
    """extract --limit from a public URL -> sort hilbert -> check all; meta over HTTP."""
    subset = tmp_path / "remote_subset.parquet"
    sorted_out = tmp_path / "remote_sorted.parquet"

    run_gpio(["extract", REMOTE_PARQUET_URL, subset, "--limit", "500"], 9)
    assert rows(subset) == 500

    run_gpio(["sort", "hilbert", subset, sorted_out], 9)
    assert rows(sorted_out) == 500
    assert_check_all(sorted_out, 9)

    remote_meta = run_gpio(["inspect", "meta", REMOTE_PARQUET_URL], 9).stdout
    assert "GeoParquet" in remote_meta or "Geo" in remote_meta


@pytest.mark.slow
def test_journey_10_sorting_improves_spatial_pushdown(tmp_path):
    """200k random points -> sort hilbert -> partition quadkey; skip rate improves."""
    import csv
    import random

    source_csv = tmp_path / "points.csv"
    unsorted = tmp_path / "unsorted.parquet"
    hilbert = tmp_path / "hilbert.parquet"
    partitions = tmp_path / "quadkey_partitions"
    point_count = 200_000

    random.seed(667)
    with open(source_csv, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["id", "wkt"])
        for i in range(point_count):
            lon = random.uniform(-180, 180)
            lat = random.uniform(-85, 85)
            writer.writerow([i, f"POINT ({lon:.5f} {lat:.5f})"])

    # --skip-hilbert keeps the input in random order; small row groups give the
    # spatial-order check enough row groups to produce a meaningful metric.
    run_gpio(
        [
            "convert",
            "geoparquet",
            "--skip-hilbert",
            "--row-group-size",
            "10000",
            source_csv,
            unsorted,
        ],
        10,
    )
    assert rows(unsorted) == point_count
    before = spatial_skip_rate(unsorted, 10)

    run_gpio(["sort", "hilbert", "--row-group-size", "10000", unsorted, hilbert], 10)
    assert rows(hilbert) == point_count
    after = spatial_skip_rate(hilbert, 10)

    assert before < 10.0, f"randomly ordered input should barely skip, got {before}%"
    assert after > 50.0, f"Hilbert order should skip most row groups, got {after}%"
    assert after > before + 40.0

    run_gpio(["partition", "quadkey", "--auto", "--target-rows", "50000", hilbert, partitions], 10)
    leaves = leaf_files(partitions)
    assert len(leaves) > 1
    assert total_rows(partitions) == point_count
    assert_check_all(leaves[0], 10)
    safe_rmtree(partitions)


def test_oracle_rejects_a_damaged_journey_output(tmp_path):
    """The oracle must fail on a damaged intermediate, not just on a non-zero exit."""
    good = tmp_path / "good.parquet"
    damaged = tmp_path / "damaged.parquet"
    run_gpio(["convert", "geoparquet", BUILDINGS_GEOJSON, good], 1)
    assert_check_all(good, 1)

    payload = bytearray(good.read_bytes())
    del payload[len(payload) // 2 : len(payload) // 2 + 1500]
    damaged.write_bytes(bytes(payload))

    assert run_gpio(["check", "all", damaged], 1, expect_success=False).returncode == 1
    with pytest.raises(AssertionError):
        assert_check_all(damaged, 1)
