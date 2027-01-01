"""A file whose ``geo`` block and logical type state different CRSs must not be resolved silently.
A rewrite writes the winner into both places, which hides the conflict, so a warning names it.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from geoparquet_io.core.crs_utils import crs_of, reset_crs_disagreement_warnings
from tests.native_geo_probes import (
    conus_wkb,
    geo_block_crs_id,
    logical_crs_id,
    projjson,
    spec_problems,
    write_native_geo_only,
)

EPSG_5070 = {"authority": "EPSG", "code": 5070}
EPSG_3857 = {"authority": "EPSG", "code": 3857}


def _with_geo_block(path: Path, crs_epsg: int | None) -> Path:
    """Add a ``geo`` block to a native-geo file, naming ``crs_epsg`` (or no CRS)."""
    table = pq.read_table(str(path))
    column: dict = {"encoding": "WKB", "geometry_types": ["Polygon"]}
    if crs_epsg is not None:
        column["crs"] = json.loads(projjson(crs_epsg))
    block = {"version": "2.0.0", "primary_column": "geometry", "columns": {"geometry": column}}
    metadata = dict(table.schema.metadata or {})
    metadata[b"geo"] = json.dumps(block).encode("utf-8")
    pq.write_table(table.replace_schema_metadata(metadata), str(path), compression="zstd")
    return path


@pytest.fixture(scope="module")
def _native_rows():
    return conus_wkb("ST_Transform(cell, 'EPSG:4326', 'EPSG:5070', always_xy := true)")


def _native_file(tmp_path: Path, name: str, logical_epsg: int, rows) -> Path:
    import geoarrow.pyarrow as ga

    return write_native_geo_only(
        tmp_path / name, rows, {"geometry": (2, ga.wkb().with_crs(projjson(logical_epsg)))}
    )


@pytest.fixture
def disagreeing(tmp_path, _native_rows) -> Path:
    """``geo`` block says EPSG:3857; the Parquet logical type says EPSG:5070."""
    return _with_geo_block(_native_file(tmp_path, "disagree.parquet", 5070, _native_rows), 3857)


@pytest.fixture
def agreeing(tmp_path, _native_rows) -> Path:
    """Both sources say EPSG:5070."""
    return _with_geo_block(_native_file(tmp_path, "agree.parquet", 5070, _native_rows), 5070)


@pytest.fixture
def logical_type_only(tmp_path, _native_rows) -> Path:
    """Only the Parquet logical type answers -- there is no ``geo`` block."""
    return _native_file(tmp_path, "pgo.parquet", 5070, _native_rows)


@pytest.fixture
def geo_block_only(tmp_path, _native_rows) -> Path:
    """Only the ``geo`` block answers; the logical type declares no CRS."""
    import geoarrow.pyarrow as ga

    path = write_native_geo_only(
        tmp_path / "block_only.parquet", _native_rows, {"geometry": (2, ga.wkb())}
    )
    return _with_geo_block(path, 5070)


def _disagreement_warnings(records) -> list[str]:
    return [r.message for r in records if "EPSG:3857" in r.message and "EPSG:5070" in r.message]


@pytest.fixture(autouse=True)
def _fresh_warning_cache():
    """The warning is deduped per file; every test starts from an empty cache."""
    reset_crs_disagreement_warnings()
    yield
    reset_crs_disagreement_warnings()


def test_the_fixture_really_states_two_different_crss(disagreeing):
    assert geo_block_crs_id(disagreeing) == EPSG_3857
    assert logical_crs_id(disagreeing) == EPSG_5070
    assert any("CRS in geo metadata must match" in p for p in spec_problems(disagreeing)), (
        "`check spec` does not report the fixture as inconsistent; "
        "the warning under test would have nothing to be louder than"
    )


def test_disagreeing_sources_warn_naming_both_and_the_winner(disagreeing, caplog):
    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(disagreeing))

    assert (resolved or {}).get("id") == EPSG_3857, "the documented preference must not change"

    warnings = _disagreement_warnings(caplog.records)
    assert len(warnings) == 1, caplog.records
    message = warnings[0]
    assert "EPSG:3857" in message and "EPSG:5070" in message
    assert str(disagreeing) in message
    # Which one won has to be readable off the line, not inferred from the order
    # the two CRSs happen to appear in.
    assert "Using EPSG:3857" in message


def test_the_warning_is_emitted_once_per_file(disagreeing, caplog):
    """Several commands read the same input through this function in one run."""
    with caplog.at_level(logging.WARNING):
        crs_of(str(disagreeing))
        crs_of(str(disagreeing))

    assert len(_disagreement_warnings(caplog.records)) == 1


def test_two_distinct_disagreeing_files_each_warn(disagreeing, tmp_path, _native_rows, caplog):
    """The dedup key must not be so broad that a second bad file goes unreported."""
    second = _with_geo_block(_native_file(tmp_path, "second.parquet", 5070, _native_rows), 3857)

    with caplog.at_level(logging.WARNING):
        crs_of(str(disagreeing))
        crs_of(str(second))

    assert len(_disagreement_warnings(caplog.records)) == 2


def test_agreeing_sources_do_not_warn(agreeing, caplog):
    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(agreeing))

    assert (resolved or {}).get("id") == EPSG_5070
    assert caplog.records == []


def test_a_logical_type_only_file_does_not_warn(logical_type_only, caplog):
    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(logical_type_only))

    assert (resolved or {}).get("id") == EPSG_5070
    assert caplog.records == []


def test_a_geo_block_only_file_does_not_warn(geo_block_only, caplog):
    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(geo_block_only))

    assert (resolved or {}).get("id") == EPSG_5070
    assert caplog.records == []


def test_a_crs_less_file_does_not_warn(tmp_path, _native_rows, caplog):
    """Neither source answers: nothing to disagree about, and nothing to say."""
    import geoarrow.pyarrow as ga

    path = write_native_geo_only(
        tmp_path / "none.parquet", _native_rows, {"geometry": (2, ga.wkb())}
    )

    with caplog.at_level(logging.WARNING):
        assert crs_of(str(path)) is None
    assert caplog.records == []


def _id_less_logical_file(tmp_path: Path, rows, *, logical_epsg: int, block_epsg: int) -> Path:
    """Logical type: ``logical_epsg``'s full PROJJSON with its ``id`` stripped.
    The ``geo`` block names ``block_epsg`` with its ``id``, so only one side has a code.
    """
    import geoarrow.pyarrow as ga

    body = json.loads(projjson(logical_epsg))
    body.pop("id")
    path = write_native_geo_only(
        tmp_path / f"idless_{logical_epsg}_{block_epsg}.parquet",
        rows,
        {"geometry": (2, ga.wkb().with_crs(json.dumps(body)))},
    )
    return _with_geo_block(path, block_epsg)


def test_a_one_sided_id_disagreement_warns(tmp_path, _native_rows, caplog):
    """Block says EPSG:3857 by id; the logical type is EPSG:5070's body without one."""
    path = _id_less_logical_file(tmp_path, _native_rows, logical_epsg=5070, block_epsg=3857)
    assert geo_block_crs_id(path) == EPSG_3857
    assert not isinstance(logical_crs_id(path), dict), "the logical type must carry no id"

    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(path))

    assert (resolved or {}).get("id") == EPSG_3857, "the documented preference must not change"
    warnings = [r.message for r in caplog.records if "Using EPSG:3857" in r.message]
    assert len(warnings) == 1, caplog.records


def test_a_one_sided_id_rendering_of_the_same_crs_does_not_warn(tmp_path, _native_rows, caplog):
    """Block names EPSG:5070 by id; the logical type is the same body without one."""
    path = _id_less_logical_file(tmp_path, _native_rows, logical_epsg=5070, block_epsg=5070)
    assert not isinstance(logical_crs_id(path), dict), "the logical type must carry no id"

    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(path))

    assert (resolved or {}).get("id") == EPSG_5070
    assert caplog.records == []


def _id_less(epsg: int) -> dict:
    body = json.loads(projjson(epsg))
    body.pop("id")
    return body


@pytest.mark.parametrize(
    ("block", "native", "disagree"),
    [
        # A bare code against the same CRS spelled out without one: the same CRS.
        pytest.param("EPSG:3857", _id_less(3857), False, id="string-block-same-crs"),
        pytest.param(_id_less(3857), "EPSG:3857", False, id="string-native-same-crs"),
        pytest.param("EPSG:3857", _id_less(32633), True, id="string-block-different-crs"),
        # A side pyproj cannot read proves nothing, so it never warns.
        pytest.param("not a crs", _id_less(3857), False, id="unreadable-string"),
        pytest.param(
            {"id": {"authority": "EPSG", "code": 999999}},
            _id_less(3857),
            False,
            id="unreadable-id-stub",
        ),
    ],
)
def test_a_one_sided_id_warns_only_when_pyproj_proves_a_difference(block, native, disagree):
    """A warning fails open where ``crs_equal`` fails closed."""
    from geoparquet_io.core.crs_utils import _crs_sources_disagree

    assert _crs_sources_disagree(block, native) is disagree


def _two_column_file(tmp_path: Path, *, block_primary_epsg: int) -> Path:
    """``aux`` (EPSG:5070) ahead of the primary ``geometry`` (EPSG:3857) in schema order.
    A ``block_primary_epsg`` other than 3857 makes only the *primary* column disagree.
    """
    import geoarrow.pyarrow as ga

    rows = conus_wkb(
        "ST_Transform(cell, 'EPSG:4326', 'EPSG:5070', always_xy := true)",
        "ST_Transform(cell, 'EPSG:4326', 'EPSG:3857', always_xy := true)",
    )
    path = write_native_geo_only(
        tmp_path / "two_columns.parquet",
        rows,
        {
            "aux": (2, ga.wkb().with_crs(projjson(5070))),
            "geometry": (3, ga.wkb().with_crs(projjson(3857))),
        },
    )
    table = pq.read_table(str(path))
    block = {
        "version": "2.0.0",
        "primary_column": "geometry",
        "columns": {
            "aux": {
                "encoding": "WKB",
                "geometry_types": ["Polygon"],
                "crs": json.loads(projjson(5070)),
            },
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Polygon"],
                "crs": json.loads(projjson(block_primary_epsg)),
            },
        },
    }
    metadata = dict(table.schema.metadata or {})
    metadata[b"geo"] = json.dumps(block).encode("utf-8")
    pq.write_table(table.replace_schema_metadata(metadata), str(path), compression="zstd")
    return path


def test_a_valid_second_geometry_column_ahead_of_the_primary_does_not_warn(tmp_path, caplog):
    """A valid file does not warn when a second geometry column comes before the primary.
    The block's primary CRS must not be compared with the *first* logical type in the schema.
    """
    path = _two_column_file(tmp_path, block_primary_epsg=3857)
    assert spec_problems(path) == [], "the fixture itself must be a valid file"

    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(path))

    assert (resolved or {}).get("id") == EPSG_3857
    assert caplog.records == []


def test_the_disagreement_is_judged_on_the_primary_column(tmp_path, caplog):
    """The block misstates the primary column while the earlier ``aux`` is fine: gpio warns."""
    path = _two_column_file(tmp_path, block_primary_epsg=5070)

    with caplog.at_level(logging.WARNING):
        resolved = crs_of(str(path))

    assert (resolved or {}).get("id") == EPSG_5070, "the documented preference must not change"
    warnings = _disagreement_warnings(caplog.records)
    assert len(warnings) == 1, caplog.records
    assert "Using EPSG:5070" in warnings[0]
    assert "logical type says EPSG:3857" in warnings[0]


def test_a_rewrite_of_a_disagreeing_input_says_so(disagreeing, tmp_path, caplog):
    """``gpio add bbox`` writes the winning CRS into both places; it must say which."""
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli

    out = tmp_path / "bbox.parquet"
    with caplog.at_level(logging.WARNING):
        result = CliRunner().invoke(cli, ["add", "bbox", str(disagreeing), str(out)])
    assert result.exit_code == 0, result.output

    assert _disagreement_warnings(caplog.records), "the rewrite resolved the conflict in silence"
