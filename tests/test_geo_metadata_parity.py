"""The ``geo`` metadata readers must agree, and so must the CRS-equality helpers.
Readers: ``read_raw_geo``, ``raw_geo_of_file`` and the kv leg of ``get_parquet_metadata``.
"""

import json
from itertools import product
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from geoparquet_io.core.common import get_parquet_metadata
from geoparquet_io.core.crs_utils import CRS_ABSENT, crs_equal, crs_from_column_meta
from geoparquet_io.core.geo_metadata import parse_column_meta, raw_geo_of_file, read_raw_geo
from geoparquet_io.core.validate import (
    CheckStatus,
    _check_crs_valid,
    _is_crs84_equivalent,
    _version_at_least,
)

DATA = Path(__file__).parent / "data"
CORPUS = DATA / "geoparquet-testing"


def _read_common_kv(path: Path, _metadata: dict | None) -> dict | None:
    """Parse the ``geo`` entry out of the raw kv bytes ``get_parquet_metadata`` returns."""
    kv, _schema = get_parquet_metadata(str(path))
    return read_raw_geo(kv).value


READERS = {
    "geo_metadata.read_raw_geo": lambda path, md: read_raw_geo(md).value,
    "geo_metadata.raw_geo_of_file": lambda path, md: raw_geo_of_file(str(path)).value,
    "common.get_parquet_metadata[kv]": _read_common_kv,
}


def _normalize(parsed: dict | None) -> str:
    """Order-insensitive comparable form; key order must not count as divergence."""
    return json.dumps(parsed, sort_keys=True)


def _schema_metadata(path: Path) -> dict | None:
    return pq.ParquetFile(path).schema_arrow.metadata


def _assert_geo_key_sources_agree(path: Path) -> None:
    """Guard: ``schema_arrow.metadata`` and the footer kv must carry the same ``geo``.
    pyarrow rebuilds the former from ``ARROW:schema``, which can hide a footer entry.
    """
    pf = pq.ParquetFile(path)
    from_schema = (pf.schema_arrow.metadata or {}).get(b"geo")
    from_footer = (pf.metadata.metadata or {}).get(b"geo")
    assert from_schema == from_footer, (
        f"{path.name}: the two metadata sources this harness uses disagree, so any "
        f"reader disagreement below would be a harness artifact, not a reader bug. "
        f"schema_arrow.metadata[geo]={from_schema!r} "
        f"footer kv[geo]={from_footer!r} "
        f"(ARROW:schema present: {b'ARROW:schema' in (pf.metadata.metadata or {})})"
    )


def _assert_readers_agree(path: Path) -> None:
    """Every reader must produce the same parsed ``geo`` dict for ``path``."""
    _assert_geo_key_sources_agree(path)
    metadata = _schema_metadata(path)
    results = {name: _normalize(reader(path, metadata)) for name, reader in READERS.items()}
    distinct = set(results.values())
    assert len(distinct) == 1, f"geo-metadata readers disagree on {path.name}:\n" + "\n".join(
        f"  {name}: {value}" for name, value in sorted(results.items())
    )


def _has_geo_key(path: Path) -> bool:
    """Whether ``path`` carries a ``geo`` kv key. Runs at COLLECTION time.
    A corrupt file counts as non-geo, so it fails one test instead of the whole collection.
    """
    try:
        metadata = _schema_metadata(path)
    except Exception:
        return False
    return bool(metadata) and b"geo" in metadata


def _local_fixtures() -> list[Path]:
    """Every non-corpus parquet fixture under tests/data/."""
    return sorted(p for p in DATA.rglob("*.parquet") if CORPUS not in p.parents)


GEO_FIXTURES = [p for p in _local_fixtures() if _has_geo_key(p)]
NON_GEO_FIXTURES = [p for p in _local_fixtures() if not _has_geo_key(p)]

# Representative corpus slice: one file per corpus dimension that could plausibly change how
# the ``geo`` blob is written.
CORPUS_SAMPLE = [
    "data/bbox/bbox-present.parquet",
    "data/crs/crs-default.parquet",
    "data/crs/crs-epsg-3857.parquet",
    "data/crs/crs-projjson-full.parquet",
    "data/edges/edges-spherical.parquet",
    "data/encodings/point-native-geography.parquet",
    "data/epoch/epoch-itrf2014-2020.parquet",
    "data/geometry_types/geometrycollection.parquet",
    "data/multi_geometry/two-geom-columns-different-crs.parquet",
    "data/zm/linestring-xyzm-native-geometry.parquet",
    "samples/us-states.parquet",
]

# Floor just under the fixture count: an empty parameter set would silently SKIP the parity
# test instead of failing it.
MIN_GEO_FIXTURES = 14

# Same guard for the non-geo half, in case _has_geo_key wrongly reports True for everything.
MIN_NON_GEO_FIXTURES = 5


def test_geo_fixture_inventory_is_populated():
    """Guard: a vanished fixture set must fail loudly, not silently skip."""
    assert len(GEO_FIXTURES) >= MIN_GEO_FIXTURES, (
        f"expected >= {MIN_GEO_FIXTURES} geo fixtures under {DATA}, "
        f"found {len(GEO_FIXTURES)}: {[p.name for p in GEO_FIXTURES]}"
    )


def test_non_geo_fixture_inventory_is_populated():
    """Guard: the absent-geo-key cases must not silently vanish either."""
    assert len(NON_GEO_FIXTURES) >= MIN_NON_GEO_FIXTURES, (
        f"expected >= {MIN_NON_GEO_FIXTURES} non-geo fixtures under {DATA}, "
        f"found {len(NON_GEO_FIXTURES)}: {[p.name for p in NON_GEO_FIXTURES]}"
    )


@pytest.mark.parametrize("fixture", GEO_FIXTURES, ids=lambda p: p.name)
def test_readers_agree_on_local_fixtures(fixture):
    """All five readers parse every geo fixture to the identical dict."""
    _assert_readers_agree(fixture)


@pytest.mark.parametrize("fixture", NON_GEO_FIXTURES, ids=lambda p: p.name)
def test_readers_agree_on_non_geo_fixtures(fixture):
    """Files with no ``geo`` key: every reader returns None, none of them raise."""
    # Run first: a file whose footer ``geo`` is hidden from ``schema_arrow.metadata`` was misfiled
    # into this list, and the source guard says so.
    _assert_geo_key_sources_agree(fixture)
    metadata = _schema_metadata(fixture)
    for name, reader in READERS.items():
        assert reader(fixture, metadata) is None, f"{name} returned non-None for {fixture.name}"


@pytest.mark.corpus
@pytest.mark.integration
@pytest.mark.parametrize("relative_path", CORPUS_SAMPLE)
def test_readers_agree_on_corpus_files(relative_path):
    """The same parity holds on the official geoparquet-testing corpus."""
    if not (CORPUS / "data").exists():
        pytest.skip("run: git submodule update --init")
    path = CORPUS / relative_path
    assert path.exists(), f"corpus file moved or removed: {relative_path}"
    _assert_readers_agree(path)


# Reader 1's verdict on each unusual shape. ``None`` means "no value" (absent or undecodable);
# a dict means "parsed to that dict".
STR_KEY_META = {"geo": '{"version": "1.1.0", "columns": {}}'}
PARSED_STR_KEY = {"version": "1.1.0", "columns": {}}

EDGE_CASES = {
    # name: (metadata_in, expected value)
    # str keys are read like bytes keys.
    "str_key_str_value": (STR_KEY_META, PARSED_STR_KEY),
    "bytes_key_invalid_json": ({b"geo": b"{not valid json"}, None),
    "str_key_invalid_json": ({"geo": "{not valid json"}, None),
    "bytes_key_invalid_utf8": ({b"geo": b"\xff\xfe{}"}, None),
    "absent_geo_key": ({b"other": b"value"}, None),
    "empty_dict": ({}, None),
    "none_metadata": (None, None),
    "empty_geo_value": ({b"geo": b""}, None),
}


@pytest.mark.parametrize("case_name", sorted(EDGE_CASES))
def test_edge_case_verdicts(case_name):
    """Pin the raw decoder's verdict; it never raises."""
    metadata, want = EDGE_CASES[case_name]
    got = read_raw_geo(metadata).value
    assert got == want, f"{case_name}: read_raw_geo returned {got!r}, pinned {want!r}"


# Compact but valid PROJJSON. Each has an ``id``, so the helpers take their authority:code
# fast path and the pinned matrices stay stable across pyproj versions.
CRS84_PROJJSON = {
    "type": "GeographicCRS",
    "name": "WGS 84 (CRS84)",
    "datum_ensemble": {
        "name": "World Geodetic System 1984 ensemble",
        "members": [{"name": "World Geodetic System 1984 (G2296)"}],
        "accuracy": "2.0",
    },
    "coordinate_system": {
        "subtype": "ellipsoidal",
        "axis": [
            {
                "name": "Geodetic longitude",
                "abbreviation": "Lon",
                "direction": "east",
                "unit": "degree",
            },
            {
                "name": "Geodetic latitude",
                "abbreviation": "Lat",
                "direction": "north",
                "unit": "degree",
            },
        ],
    },
    "id": {"authority": "OGC", "code": "CRS84"},
}

EPSG4326_PROJJSON = {
    "type": "GeographicCRS",
    "name": "WGS 84",
    "datum_ensemble": {
        "name": "World Geodetic System 1984 ensemble",
        "members": [{"name": "World Geodetic System 1984 (G2296)"}],
        "accuracy": "2.0",
    },
    "coordinate_system": {
        "subtype": "ellipsoidal",
        "axis": [
            {
                "name": "Geodetic latitude",
                "abbreviation": "Lat",
                "direction": "north",
                "unit": "degree",
            },
            {
                "name": "Geodetic longitude",
                "abbreviation": "Lon",
                "direction": "east",
                "unit": "degree",
            },
        ],
    },
    "id": {"authority": "EPSG", "code": 4326},
}

EPSG5070_PROJJSON = {
    "type": "ProjectedCRS",
    "name": "NAD83 / Conus Albers",
    "base_crs": {
        "name": "NAD83",
        "datum": {
            "type": "GeodeticReferenceFrame",
            "name": "North American Datum 1983",
            "ellipsoid": {
                "name": "GRS 1980",
                "semi_major_axis": 6378137,
                "inverse_flattening": 298.257222101,
            },
        },
        "coordinate_system": {
            "subtype": "ellipsoidal",
            "axis": [
                {
                    "name": "Geodetic latitude",
                    "abbreviation": "Lat",
                    "direction": "north",
                    "unit": "degree",
                },
                {
                    "name": "Geodetic longitude",
                    "abbreviation": "Lon",
                    "direction": "east",
                    "unit": "degree",
                },
            ],
        },
        "id": {"authority": "EPSG", "code": 4269},
    },
    "conversion": {
        "name": "Conus Albers",
        "method": {"name": "Albers Equal Area", "id": {"authority": "EPSG", "code": 9822}},
        "parameters": [
            {
                "name": "Latitude of false origin",
                "value": 23,
                "unit": "degree",
                "id": {"authority": "EPSG", "code": 8821},
            },
            {
                "name": "Longitude of false origin",
                "value": -96,
                "unit": "degree",
                "id": {"authority": "EPSG", "code": 8822},
            },
            {
                "name": "Latitude of 1st standard parallel",
                "value": 29.5,
                "unit": "degree",
                "id": {"authority": "EPSG", "code": 8823},
            },
            {
                "name": "Latitude of 2nd standard parallel",
                "value": 45.5,
                "unit": "degree",
                "id": {"authority": "EPSG", "code": 8824},
            },
            {
                "name": "Easting at false origin",
                "value": 0,
                "unit": "metre",
                "id": {"authority": "EPSG", "code": 8826},
            },
            {
                "name": "Northing at false origin",
                "value": 0,
                "unit": "metre",
                "id": {"authority": "EPSG", "code": 8827},
            },
        ],
    },
    "coordinate_system": {
        "subtype": "Cartesian",
        "axis": [
            {"name": "Easting", "abbreviation": "X", "direction": "east", "unit": "metre"},
            {"name": "Northing", "abbreviation": "Y", "direction": "north", "unit": "metre"},
        ],
    },
    "id": {"authority": "EPSG", "code": 5070},
}

# The matrix inputs as the geo *column* metadata a caller holds. An absent ``crs`` means the
# OGC:CRS84 default; an explicit ``null`` means an unknown CRS.
CRS_COLUMN_META = {
    "absent": {},
    "null": {"crs": None},
    "crs84": {"crs": CRS84_PROJJSON},
    "epsg4326": {"crs": EPSG4326_PROJJSON},
    "epsg5070": {"crs": EPSG5070_PROJJSON},
}
CRS_NAMES = ["absent", "null", "crs84", "epsg4326", "epsg5070"]


def crs_value(name: str):
    """Extract a CRS the way every call site does: ``crs_from_column_meta``."""
    return crs_from_column_meta(CRS_COLUMN_META[name])


# Generated by running each helper over the matrix. Absent is the OGC:CRS84 default, null
# equals only another unknown, and OGC:CRS84 == EPSG:4326. Never relax a cell to pass.

IS_CRS84_EQUIVALENT = {
    "absent": True,
    "null": False,
    "crs84": True,
    "epsg4326": True,
    "epsg5070": False,
}

CRS_EQUALS = {
    "absent": {"absent": True, "null": False, "crs84": True, "epsg4326": True, "epsg5070": False},
    "null": {"absent": False, "null": True, "crs84": False, "epsg4326": False, "epsg5070": False},
    "crs84": {"absent": True, "null": False, "crs84": True, "epsg4326": True, "epsg5070": False},
    "epsg4326": {"absent": True, "null": False, "crs84": True, "epsg4326": True, "epsg5070": False},
    "epsg5070": {
        "absent": False,
        "null": False,
        "crs84": False,
        "epsg4326": False,
        "epsg5070": True,
    },
}


# Inputs where ``_is_crs84_equivalent(x)`` and ``crs_equal(x, crs84)`` may differ: none. The
# guard recomputes the split by CALLING the helpers.
UNARY_DECISIONS: dict[str, str] = {}


def _param_id_pair(name_a: str, name_b: str) -> str:
    return f"{name_a}-{name_b}"


CRS_PAIRS = [
    pytest.param(name_a, name_b, id=_param_id_pair(name_a, name_b))
    for name_a, name_b in product(CRS_NAMES, repeat=2)
]

CRS_UNARY_PARAMS = [pytest.param(name, id=name) for name in CRS_NAMES]


@pytest.mark.parametrize("name", CRS_UNARY_PARAMS)
def test_is_crs84_equivalent_matrix(name):
    """Pin ``validate._is_crs84_equivalent`` (unary) over the five CRS values.
    Absent is the OGC:CRS84 default (True); an explicit null is unknown (False).
    """
    assert _is_crs84_equivalent(crs_value(name)) is IS_CRS84_EQUIVALENT[name]


@pytest.mark.parametrize(("name_a", "name_b"), CRS_PAIRS)
def test_crs_equal_matrix(name_a, name_b):
    """Pin ``crs_utils.crs_equal`` over the full 5x5 matrix."""
    assert crs_equal(crs_value(name_a), crs_value(name_b)) is CRS_EQUALS[name_a][name_b]


def test_unary_vs_binary_disagreement_inventory_is_exact():
    """Asking "is x CRS84?" and "does x equal CRS84?" must give the same answer."""
    crs84 = crs_value("crs84")
    observed = {
        name
        for name in CRS_NAMES
        if _is_crs84_equivalent(crs_value(name)) is not crs_equal(crs_value(name), crs84)
    }
    assert observed == set(UNARY_DECISIONS), (
        "unary-vs-binary CRS84 disagreements changed.\n"
        f"  newly agreeing (drop from UNARY_DECISIONS): {sorted(set(UNARY_DECISIONS) - observed)}\n"
        f"  newly disagreeing (add to UNARY_DECISIONS): {sorted(observed - set(UNARY_DECISIONS))}"
    )


def test_absent_and_explicit_null_survive_the_helper_boundary():
    """An absent ``crs`` and an explicit ``"crs": null`` must stay distinguishable.
    ``crs_from_column_meta`` yields ``CRS_ABSENT`` for the first and ``None`` for the second.
    """
    absent_col = CRS_COLUMN_META["absent"]
    null_col = CRS_COLUMN_META["null"]

    # Production path that has always distinguished them: different outcomes.
    assert (
        _check_crs_valid(parse_column_meta("geometry", absent_col), "geometry").status
        is CheckStatus.PASSED
    )
    assert (
        _check_crs_valid(parse_column_meta("geometry", null_col), "geometry").status
        is CheckStatus.WARNING
    )

    assert "crs" not in absent_col and "crs" in null_col, (
        "fixture shapes must differ, otherwise the assertions below are trivial"
    )

    # The old idiom still collapses them — which is why call sites must not use it.
    assert absent_col.get("crs") is None
    assert null_col.get("crs") is None

    # The extraction the equality helpers now receive: distinct for the two shapes.
    assert crs_from_column_meta(absent_col) is CRS_ABSENT
    assert crs_from_column_meta(null_col) is None


def test_id_less_projjson_axis_order_agrees():
    """The pyproj fallback, reached only by PROJJSON without an ``id``, ignores axis order.
    pyproj generates the input, because a hand-trimmed datum ensemble does not parse.
    """
    from pyproj import CRS as PyprojCRS

    lon_lat = PyprojCRS.from_user_input("OGC:CRS84").to_json_dict()
    lat_lon = PyprojCRS.from_epsg(4326).to_json_dict()
    for projjson in (lon_lat, lat_lon):
        projjson.pop("id", None)

    # Preconditions, or the assertions below could pass through the fast path.
    assert "id" not in lon_lat and "id" not in lat_lon
    assert [axis["abbreviation"] for axis in lon_lat["coordinate_system"]["axis"]] == ["Lon", "Lat"]
    assert [axis["abbreviation"] for axis in lat_lon["coordinate_system"]["axis"]] == ["Lat", "Lon"]
    # Both must be pyproj-parseable, else the fallback fails closed.
    assert PyprojCRS.from_json_dict(lon_lat) and PyprojCRS.from_json_dict(lat_lon)

    assert crs_equal(lon_lat, lat_lon) is True


@pytest.mark.parametrize(
    ("version", "major", "minor", "expected"),
    [
        # The boundary itself: >= must include the equal case. An off-by-one
        # (">=" turned into ">") is invisible to every other test in the repo.
        ("1.1.0", 1, 1, True),
        ("1.1", 1, 1, True),
        ("2.0.0", 2, 0, True),
        ("1.0.0", 1, 0, True),
        # Just below the boundary.
        ("1.0.0", 1, 1, False),
        ("1.9.0", 2, 0, False),
        # Parsed numerically, not lexicographically: "1.10.0" > "1.2.0".
        ("1.10.0", 1, 2, True),
        ("1.2.0", 1, 10, False),
        # Missing minor defaults to 0; pre-release/build tags are stripped.
        ("2", 2, 0, True),
        ("1.0.0-beta.1", 1, 0, True),
        ("1.1.0-beta.1", 1, 1, True),
        ("1.0.0+build.5", 1, 0, True),
        # Unparsable or non-string input fails closed.
        ("not-a-version", 1, 0, False),
        ("", 1, 0, False),
        (None, 1, 0, False),
        (1.1, 1, 1, False),
    ],
)
def test_version_at_least_boundary(version, major, minor, expected):
    """Pin ``validate._version_at_least``, which picks the spec version whose rules apply."""
    assert _version_at_least(version, major, minor) is expected
