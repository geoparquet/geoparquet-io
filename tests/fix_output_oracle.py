"""The oracle every ``gpio check --fix`` output has to satisfy.

It does not see row values, or whether the fix did anything; each fix's own check covers that.
"""

from __future__ import annotations

import os
from collections.abc import Mapping

import pyarrow as pa
import pyarrow.parquet as pq

from geoparquet_io.core.duckdb_utils import fetch_one
from tests.native_geo_probes import (
    DEFAULTED_CRS,
    SILENT_CRS,
    geo_block,
    geo_block_crs_id,
    geo_version,
    logical_crs_id,
    spec_failures,
)

StrPath = str | os.PathLike[str]
#: A PROJJSON ``id`` mapping (``{"authority": "EPSG", "code": 5070}``) or :data:`CRS84`.
CrsId = Mapping[str, object] | str
NormalisedCrs = str | tuple[object, object] | None

#: What both carriers say when they mean "the GeoParquet default".
CRS84 = "OGC:CRS84"

#: ``expected_version_prefix`` sentinel: the output must carry no ``geo`` key at all.
NO_GEO_BLOCK = "<no geo block>"

#: The two fixtures most ``--fix`` tests are built from.
PLACES_ROWS = 766  # tests/data/places_test.parquet: 1.0, CRS84, has a bbox column
BUILDINGS_ROWS = 42  # tests/data/buildings_test.parquet: 1.0, CRS84, no bbox column

#: ``places_v11_file`` declares 1.1.0 over a native GEOMETRY type, which is 2.0-only, so it fails
#: ``check spec`` before any fix. An explicit baseline still catches any second failure.
PLACES_V11_FIXTURE_BASELINE = {
    "version_features_match": (
        "tests/conftest.py::places_v11_file declares 1.1.0 while DuckDB gives it "
        "a native Parquet GEOMETRY logical type -- a fixture defect, not a fix "
        "defect (gpio #1037)"
    )
}


def run_cli(*args: object) -> str:
    """Invoke ``gpio`` and insist it succeeded."""
    from click.testing import CliRunner

    from geoparquet_io.cli.main import cli

    result = CliRunner().invoke(cli, [str(a) for a in args])
    assert result.exit_code == 0, result.output
    return result.output


def covering_of(path: StrPath, geometry_column: str = "geometry") -> dict | None:
    """One column's declared ``covering``, read off the ``geo`` block and nothing else."""
    columns = (geo_block(path) or {}).get("columns") or {}
    return (columns.get(geometry_column) or {}).get("covering")


def _normalise_crs(raw: object) -> NormalisedCrs:
    """One carrier's answer as a comparable value, or None when it does not speak."""
    if isinstance(raw, Mapping):
        authority, code = raw.get("authority"), raw.get("code")
        if (authority, code) == ("OGC", "CRS84"):
            return CRS84
        return (authority, code)
    if raw in SILENT_CRS:
        return None
    if raw in DEFAULTED_CRS:
        return CRS84
    # "<crs: null -- unknown>" and anything unexpected compare literally.
    return raw


def _resolve_field(schema: pa.Schema, parts: list[str]) -> pa.DataType | None:
    """Walk a ``covering`` path (``["bbox", "xmin"]``) down the real Arrow schema."""
    if not parts or parts[0] not in schema.names:
        return None
    current = schema.field(parts[0]).type
    for part in parts[1:]:
        if not pa.types.is_struct(current):
            return None
        index = current.get_field_index(part)
        if index < 0:
            return None
        current = current.field(index).type
    return current


def _assert_covering_resolves(path: StrPath, covering: Mapping, schema: pa.Schema) -> None:
    """Every corner the covering names must exist and be a float."""
    bbox = covering.get("bbox") or {}
    assert set(bbox) == {"xmin", "ymin", "xmax", "ymax"}, (
        f"{path}: a covering names all four corners, found {sorted(bbox)!r}"
    )
    for corner, parts in bbox.items():
        resolved = _resolve_field(schema, list(parts))
        assert resolved is not None, (
            f"{path}: covering names {corner} at {list(parts)!r}, which does not "
            f"exist in the output schema {schema.names!r}"
        )
        assert pa.types.is_floating(resolved), (
            f"{path}: covering's {corner} at {list(parts)!r} is {resolved}, "
            "but the spec requires a float"
        )


def assert_fix_output_is_sound(
    path: StrPath,
    *,
    expected_rows: int,
    expected_crs: CrsId,
    geometry_column: str = "geometry",
    expects_covering: bool | None = None,
    expected_version_prefix: str | None = None,
    known_spec_failures: Mapping[str, str] | None = None,
) -> None:
    """Assert gpio accepts a ``--fix`` output: spec checks, row count, CRS, covering, version.

    ``known_spec_failures`` maps check name to reason and is compared as an exact set.
    """
    expected_failures = dict(known_spec_failures or {})
    assert all(expected_failures.values()), (
        "every entry in known_spec_failures needs a reason -- an unexplained "
        "baseline is how an oracle gets quietly weakened"
    )

    # 1. gpio's own validator, compared as a set.
    failures = spec_failures(path)
    unexpected = {name: text for name, text in failures.items() if name not in expected_failures}
    repaired = sorted(set(expected_failures) - set(failures))
    assert set(failures) == set(expected_failures), (
        f"{path}: `gpio check spec` disagrees with the expected baseline.\n"
        f"  unexpected failures: {unexpected}\n"
        f"  expected but absent: {repaired}"
    )

    # 2. The rows.
    actual_rows = pq.read_metadata(str(path)).num_rows
    assert actual_rows == expected_rows, (
        f"{path}: the fix changed the row count -- {expected_rows} in, {actual_rows} out"
    )

    # 3. Both CRS carriers, read separately (never through source_crs_string).
    expected = _normalise_crs(expected_crs)
    stated = {
        "geo block": _normalise_crs(geo_block_crs_id(path, geometry_column)),
        "Parquet logical type": _normalise_crs(logical_crs_id(path, geometry_column)),
    }
    speaking = {carrier: value for carrier, value in stated.items() if value is not None}
    assert speaking, (
        f"{path}: the output states no CRS in either carrier -- neither the "
        f"`geo` block nor the Parquet logical type names {expected_crs!r}"
    )
    wrong = {carrier: value for carrier, value in speaking.items() if value != expected}
    assert not wrong, (
        f"{path}: expected {expected!r} from every carrier that speaks, but "
        f"{wrong!r} disagrees (all carriers: {stated!r})"
    )

    # 4. The covering, when the fix touches the bbox.
    if expects_covering is not None:
        covering = covering_of(path, geometry_column)
        if expects_covering:
            assert covering, (
                f"{path}: no covering on column {geometry_column!r} -- "
                "a bbox column a client cannot find is a bbox column that does nothing"
            )
            _assert_covering_resolves(path, covering, pq.read_schema(str(path)))
        else:
            assert not covering, f"{path}: expected no covering, found {covering!r}"

    # 5. The version the user's file came in as.
    if expected_version_prefix == NO_GEO_BLOCK:
        assert geo_block(path) is None, (
            f"{path}: a native-geo-only input must stay native-geo-only, "
            f"found a geo block: {geo_block(path)!r}"
        )
    elif expected_version_prefix is not None:
        found = geo_version(path)
        assert (found or "").startswith(expected_version_prefix), (
            f"{path}: expected GeoParquet {expected_version_prefix}.x, found {found!r}"
        )


def assert_bbox_column_matches_geometry(
    path: StrPath, *, geometry_column: str = "geometry"
) -> None:
    """Every row's declared bbox is its geometry's envelope, which ``check spec`` does not read.

    The tolerance admits float32 storage of float64 bounds.
    """
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, quote_identifier, sql_path

    covering = covering_of(path, geometry_column)
    assert covering, f"{path}: no covering on {geometry_column!r} to check the values of"
    corners = {corner: list(parts) for corner, parts in (covering.get("bbox") or {}).items()}

    def field(parts: list[str]) -> str:
        return ".".join(quote_identifier(part) for part in parts)

    geom = quote_identifier(geometry_column)
    con = get_duckdb_connection(load_spatial=True)
    try:
        kind = fetch_one(con.execute(f"SELECT typeof({geom}) FROM {sql_path(str(path))} LIMIT 1"))
        if kind and kind[0] == "BLOB":
            geom = f"ST_GeomFromWKB({geom})"
        checks = " AND ".join(
            f"abs({field(corners[corner])} - {fn}({geom})) <= 1e-6 * greatest(1, abs({fn}({geom})))"
            for corner, fn in (
                ("xmin", "ST_XMin"),
                ("ymin", "ST_YMin"),
                ("xmax", "ST_XMax"),
                ("ymax", "ST_YMax"),
            )
        )
        wrong = fetch_one(
            con.execute(
                f"SELECT count(*) FROM {sql_path(str(path))} "
                f"WHERE {geom} IS NOT NULL AND NOT ({checks})"
            )
        )[0]
    finally:
        con.close()
    assert wrong == 0, f"{path}: {wrong} rows whose bbox is not their geometry's envelope"


def assert_places_output_is_sound(
    path: StrPath,
    *,
    version: str,
    covering: bool,
    known_spec_failures: Mapping[str, str] | None = None,
) -> None:
    """The oracle for anything derived from ``places_test.parquet``."""
    assert_fix_output_is_sound(
        path,
        expected_rows=PLACES_ROWS,
        expected_crs=CRS84,
        expects_covering=covering,
        expected_version_prefix=version,
        known_spec_failures=known_spec_failures,
    )


def assert_buildings_output_is_sound(
    path: StrPath, *, version: str = "1.1", covering: bool = True
) -> None:
    """The oracle for anything derived from ``buildings_test.parquet``.

    Defaults to a bbox fix, whose 1.1-only ``covering`` turns the 1.0 input into a 1.1 output.
    """
    assert_fix_output_is_sound(
        path,
        expected_rows=BUILDINGS_ROWS,
        expected_crs=CRS84,
        expects_covering=covering,
        expected_version_prefix=version,
    )
