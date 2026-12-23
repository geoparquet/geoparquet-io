"""``gpio extract arcgis`` declares geometry_types computed from the fetched WKB.

When the data does not say, the file says ``[]``; an excluded geometry column has no geo block.
"""

import json
import logging
import re

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from shapely import wkb as shapely_wkb
from shapely.geometry import LineString, Point, Polygon

from geoparquet_io.core.arcgis import ArcGISLayerInfo, arcgis_to_table

#: The GeoParquet JSON schema's pattern for one geometry_types entry.
GEOMETRY_TYPE_PATTERN = re.compile(
    r"^(GeometryCollection|(Multi)?(Point|LineString|Polygon))( Z| M| ZM)?$"
)


def _layer(geometry_type: str) -> ArcGISLayerInfo:
    return ArcGISLayerInfo(
        name="Test",
        geometry_type=geometry_type,
        spatial_reference={"wkid": 4326},
        fields=[{"name": "OBJECTID", "type": "esriFieldTypeOID", "nullable": False}],
        max_record_count=1000,
        total_count=1,
    )


def _stub_stream(tmp_path, geometries):
    """Stand in for ``_stream_features_to_parquet``, yielding ``geometries`` as WKB."""
    import shutil

    temp_parquet = str(tmp_path / "streamed.parquet")
    pq.write_table(
        pa.table(
            {
                "geometry": pa.array(geometries, type=pa.binary()),
                "OBJECTID": list(range(1, len(geometries) + 1)),
            }
        ),
        temp_parquet,
    )

    def side_effect(*args, **kwargs):
        output_path = kwargs.get("output_path") or args[2]
        shutil.copy(temp_parquet, output_path)
        return len(geometries), None

    return side_effect


@pytest.fixture
def run_extract(tmp_path, monkeypatch):
    """Run ``arcgis_to_table`` over stubbed network calls, returning its geo block."""

    def _run(geometry_type, geometries, **kwargs):
        from geoparquet_io.core import arcgis

        monkeypatch.setattr(arcgis, "get_layer_info", lambda *a, **k: _layer(geometry_type))
        monkeypatch.setattr(
            arcgis, "_stream_features_to_parquet", _stub_stream(tmp_path, geometries)
        )
        table = arcgis_to_table("https://example.com/FeatureServer/0", **kwargs)
        _run.table = table
        metadata = table.schema.metadata or {}
        if b"geo" not in metadata:
            # --exclude-cols geometry drops the whole block.
            return None
        return json.loads(metadata[b"geo"])["columns"]["geometry"]

    return _run


def test_unknown_esri_geometry_type_is_computed_not_invented(run_extract):
    """An Esri type outside the mapping table must not write ``"Geometry"``."""
    # esriGeometryMultiPatch is a real Esri type the mapping table never covered.
    column = run_extract("esriGeometryMultiPatch", [shapely_wkb.dumps(Point(1, 2))])

    assert column["geometry_types"] == ["Point"]
    for name in column["geometry_types"]:
        assert GEOMETRY_TYPE_PATTERN.match(name), f"{name!r} is not a valid geometry_types entry"


@pytest.mark.parametrize("esri_type", ["esriGeometryMultiPatch", "esriGeometryPolygon"])
def test_unreadable_wkb_declares_nothing_whatever_the_layer_says(run_extract, esri_type):
    """Unreadable WKB declares nothing, whatever Esri type the layer advertises."""
    column = run_extract(esri_type, [b"not wkb at all"])

    # An empty array is the spec's way to say the types are not known.
    assert column["geometry_types"] == []


def test_computed_types_beat_the_declared_mapping(run_extract):
    """Single Polygons stay ``Polygon`` even though the layer says polygon->Multi."""
    polygon = shapely_wkb.dumps(Polygon([(0, 0), (1, 0), (1, 1), (0, 0)]))
    column = run_extract("esriGeometryPolygon", [polygon])

    assert column["geometry_types"] == ["Polygon"]


def test_computed_types_carry_dimension_suffixes(run_extract):
    """Z data is spelled ``"LineString Z"``, which the old table could never say."""
    line_z = shapely_wkb.dumps(LineString([(0, 0, 1), (1, 1, 2)]), output_dimension=3)
    column = run_extract("esriGeometryPolyline", [line_z])

    assert column["geometry_types"] == ["LineString Z"]


def test_mixed_geometries_are_all_declared(run_extract):
    """Every type present in the data is declared, not just the advertised one."""
    geometries = [
        shapely_wkb.dumps(Point(0, 0)),
        shapely_wkb.dumps(Polygon([(0, 0), (1, 0), (1, 1), (0, 0)])),
    ]
    column = run_extract("esriGeometryMultiPatch", geometries)

    assert sorted(column["geometry_types"]) == ["Point", "Polygon"]


#: A self-intersecting "bowtie". ``ST_MakeValid`` splits it into two triangles, so its type
#: changes to MultiPolygon under repair.
BOWTIE = Polygon([(0, 0), (2, 2), (2, 0), (0, 2), (0, 0)])


def _actual_types(table):
    """The geometry types really present in a table's WKB, read back independently."""
    return sorted({shapely_wkb.loads(bytes(v.as_py())).geom_type for v in table.column("geometry")})


def test_repair_runs_before_the_geo_block_is_built(run_extract):
    """The declaration describes the repaired data that is written, not the input's types.

    ``ST_MakeValid`` can change a geometry's type, so the repair must run before the geo block.
    """
    column = run_extract("esriGeometryPolygon", [shapely_wkb.dumps(BOWTIE)])

    assert column["geometry_types"] == ["MultiPolygon"]
    # ...and that is genuinely what landed in the column, not just what was claimed.
    assert _actual_types(run_extract.table) == ["MultiPolygon"]


def test_declaration_follows_the_data_when_repair_is_off(run_extract):
    """With repair off the type does not change, so the declaration stays ``Polygon``."""
    column = run_extract("esriGeometryPolygon", [shapely_wkb.dumps(BOWTIE)], repair_geometry=False)

    assert column["geometry_types"] == ["Polygon"]
    assert _actual_types(run_extract.table) == ["Polygon"]


VALID_POLYGON = shapely_wkb.dumps(Polygon([(0, 0), (1, 0), (1, 1), (0, 0)]))


def test_one_malformed_row_does_not_resurrect_the_declared_guess(run_extract):
    """A single unreadable row must not turn the whole column into the layer's declared type.

    ``unique_geometry_types`` is all-or-nothing: it raises on the bad row.
    """
    column = run_extract("esriGeometryPolygon", [VALID_POLYGON, b"junk"])

    assert column["geometry_types"] == []
    # The guess is not merely different from the data, it names a type the file
    # does not contain -- which is why [] is the honest answer and not a cop-out.
    readable = []
    for value in run_extract.table.column("geometry"):
        try:
            readable.append(shapely_wkb.loads(bytes(value.as_py())).geom_type)
        except Exception:  # the malformed row, which is the whole point
            pass
    assert readable == ["Polygon"]


def test_all_null_geometry_column_declares_nothing(run_extract):
    """Zero geometries means zero types, not the layer's advertised one."""
    column = run_extract("esriGeometryPolygon", [None, None])

    assert column["geometry_types"] == []


def test_excluding_the_geometry_column_declares_nothing(run_extract):
    """``--exclude-cols geometry`` writes plain Parquet with no ``geo`` metadata."""
    column = run_extract("esriGeometryPolygon", [VALID_POLYGON], exclude_cols="geometry")

    assert "geometry" not in run_extract.table.column_names
    assert column is None
    assert b"geo" not in (run_extract.table.schema.metadata or {})


def test_an_excluded_column_is_not_blamed_on_the_fetch(run_extract, caplog):
    """The warning names ``--exclude-cols geometry`` as the cause, not the service."""
    with caplog.at_level(logging.WARNING, logger="geoparquet_io"):
        run_extract("esriGeometryPolygon", [VALID_POLYGON], exclude_cols="geometry")

    assert "was excluded" in caplog.text
    assert "Fetched data holds no geometries" not in caplog.text


def test_could_not_read_and_nothing_to_read_are_told_apart(run_extract, caplog):
    """Unreadable and absent geometries both declare ``[]``, but the user is told which happened."""
    with caplog.at_level(logging.WARNING, logger="geoparquet_io"):
        assert run_extract("esriGeometryPolygon", [VALID_POLYGON, b"junk"])
        unreadable = caplog.text
        caplog.clear()
        assert run_extract("esriGeometryPolygon", [None, None])
        empty = caplog.text

    assert "could not be read" in unreadable
    # The layer's declared type survives as context for the warning, not as a
    # value written to the file.
    assert "esriGeometryPolygon" in unreadable
    assert "could not be read" not in empty
    assert "no geometries" in empty


def test_written_file_validates_for_an_unknown_esri_type(tmp_path, monkeypatch):
    """End to end: the file an unknown Esri type produces passes ``gpio check spec``."""
    from geoparquet_io.core import arcgis
    from geoparquet_io.core.validate import CheckStatus, validate_geoparquet

    monkeypatch.setattr(arcgis, "get_layer_info", lambda *a, **k: _layer("esriGeometryMultiPatch"))
    monkeypatch.setattr(
        arcgis,
        "_stream_features_to_parquet",
        _stub_stream(tmp_path, [shapely_wkb.dumps(Point(1, 2))]),
    )

    output = tmp_path / "out.parquet"
    arcgis.convert_arcgis_to_geoparquet(
        "https://example.com/FeatureServer/0",
        str(output),
        skip_hilbert=True,
        skip_bbox=True,
    )

    result = validate_geoparquet(str(output))
    failures = [c for c in result.checks if c.status == CheckStatus.FAILED]
    assert failures == [], [c.message for c in failures]
