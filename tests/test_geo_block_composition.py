"""One ``geo`` block per input, whichever path writes it: each cell is compared with ``extract``'s.

This asserts agreement only; ``tests/test_compose_geo_block.py`` pins the block's content.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from click.testing import CliRunner

import geoparquet_io as gpio
from geoparquet_io.cli.main import cli
from tests._defrag_fixtures import geo_block, grid_points_table, write_with_geo
from tests.native_geo_probes import projjson

N_ROWS = 400
VERSIONS = ("auto", "1.0", "1.1", "2.0")
STRATEGIES = ("duckdb-kv", "in-memory", "streaming", "disk-rewrite")
PATHS = (
    "convert_geoparquet",
    "sort_hilbert",
    "simplify",
    "stream",
    *(f"table_write_{s}" for s in STRATEGIES),
)
SOURCES = ("covered_projected", "bare_bbox_1_0", "spherical", "geojson")
REFERENCE = "extract"


def _write_source(kind: str, path: Path) -> Path:
    if kind == "covered_projected":
        covering = {"bbox": {a: ["bbox", a] for a in ("xmin", "ymin", "xmax", "ymax")}}
        geo = geo_block(crs=json.loads(projjson(32630)), covering=covering)
        return write_with_geo(path, grid_points_table(N_ROWS), geo)
    if kind == "bare_bbox_1_0":
        return write_with_geo(path, grid_points_table(N_ROWS), geo_block(version="1.0.0"))
    if kind == "spherical":
        geo = geo_block(edges="spherical")
        return write_with_geo(path, grid_points_table(N_ROWS, with_bbox=False), geo)
    out = path.with_suffix(".geojson")
    features = [
        {
            "type": "Feature",
            "properties": {"id": i},
            "geometry": {"type": "Point", "coordinates": [-10 + i * 0.01, 5 + i * 0.01]},
        }
        for i in range(N_ROWS)
    ]
    out.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    return out


def _invoke(*args, input=None):
    result = CliRunner().invoke(cli, [str(a) for a in args], input=input)
    assert result.exit_code == 0, f"gpio {' '.join(map(str, args))}: {result.output[-1500:]}"
    return result


def _version_args(version: str) -> list[str]:
    return [] if version == "auto" else ["--geoparquet-version", version]


def _run(path_name: str, src: Path, out: Path, version: str) -> Path:
    v = _version_args(version)
    parquet_src = src
    if path_name == REFERENCE:
        _invoke("extract", "geoparquet", parquet_src, out, *v)
    elif path_name == "convert_geoparquet":
        _invoke("convert", "geoparquet", src, out, *v)
    elif path_name == "sort_hilbert":
        _invoke("sort", "hilbert", parquet_src, out, *v)
    elif path_name == "simplify":
        _invoke("process", "simplify", parquet_src, out, "--tolerance", "0", *v)
    elif path_name == "stream":
        # ``pq.write_table`` persists the stream's block as it is. The stream takes no version: its
        # block is the input's, gated.
        streamed = _invoke("extract", "geoparquet", parquet_src, "-").stdout_bytes
        pq.write_table(pa.ipc.open_stream(streamed).read_all(), str(out))
    else:
        strategy = path_name.removeprefix("table_write_")
        gpio.read(str(parquet_src)).write(
            str(out),
            write_strategy=strategy,
            geoparquet_version=None if version == "auto" else version,
        )
    return out


def _geo(path: Path) -> dict | None:
    raw = (pq.ParquetFile(str(path)).metadata.metadata or {}).get(b"geo")
    return None if raw is None else json.loads(raw)


@pytest.fixture(scope="module")
def sources(tmp_path_factory) -> dict[str, Path]:
    root = tmp_path_factory.mktemp("composition_src")
    parquet = {}
    for kind in SOURCES:
        src = _write_source(kind, root / f"{kind}.parquet")
        if src.suffix != ".parquet":
            # Every path but convert reads GeoParquet: the GeoJSON source goes
            # through convert once (no carried block), then each path.
            converted = root / f"{kind}_converted.parquet"
            _invoke("convert", "geoparquet", src, converted)
            src = converted
        parquet[kind] = src
    return parquet


class _References(dict):
    """``extract``'s block per (source, version), written the first time a cell asks."""

    def __init__(self, sources: dict[str, Path], root: Path):
        super().__init__()
        self._sources, self._root = sources, root

    def __missing__(self, key: tuple[str, str]) -> dict | None:
        kind, version = key
        out = self._root / f"{kind}_{version}.parquet"
        self[key] = _geo(_run(REFERENCE, self._sources[kind], out, version))
        return self[key]


@pytest.fixture(scope="module")
def references(sources, tmp_path_factory) -> dict:
    return _References(sources, tmp_path_factory.mktemp("composition_ref"))


#: ``convert`` adds a bbox column when the input has none, so it is compared only on sources that
#: carry one. The stream takes no ``--geoparquet-version``.
SKIP = {
    **{("spherical", v, "convert_geoparquet"): "convert adds a bbox column" for v in VERSIONS},
    **{(k, v, "stream"): "the stream takes no version" for k in SOURCES for v in VERSIONS[1:]},
}

#: Paths run on every version; the rest run in auto mode (and ``Table.write``
#: at 2.0 too).
EVERY_VERSION_PATHS = {"simplify", "stream"}
TABLE_WRITE_PATHS = {f"table_write_{s}" for s in STRATEGIES}


def _runs(version: str, path_name: str) -> bool:
    if path_name in EVERY_VERSION_PATHS or version == "auto":
        return True
    return version == "2.0" and path_name in TABLE_WRITE_PATHS


def _cases():
    for kind in SOURCES:
        for version in VERSIONS:
            for path_name in PATHS:
                if (kind, version, path_name) in SKIP or not _runs(version, path_name):
                    continue
                yield pytest.param(kind, version, path_name, id=f"{kind}-{version}-{path_name}")


@pytest.mark.parametrize(("kind", "version", "path_name"), list(_cases()))
def test_every_path_declares_the_same_block(
    kind, version, path_name, sources, references, tmp_path
):
    out = _run(path_name, sources[kind], tmp_path / "out.parquet", version)
    got, want = _geo(out), references[(kind, version)]
    assert got == want, _diff(got, want)


def _diff(got, want, prefix="") -> str:
    """The differing leaves, one per line (``crs`` bodies abbreviated to their id)."""
    if isinstance(got, dict) and isinstance(want, dict):
        lines = []
        for key in sorted(set(got) | set(want), key=str):
            lines.append(
                _diff(got.get(key, "<absent>"), want.get(key, "<absent>"), f"{prefix}.{key}")
            )
        return "\n".join(line for line in lines if line)
    if got == want:
        return ""
    short = lambda v: v.get("id", "projjson") if isinstance(v, dict) and "type" in v else v  # noqa: E731
    return f"{prefix}: {short(got)!r} != {short(want)!r}"


@pytest.mark.parametrize("strategy", ["duckdb-kv", "disk-rewrite", "in-memory", "streaming"])
def test_a_non_covering_custom_key_lands_on_the_block_for_every_strategy(
    strategy, test_data_dir, tmp_path
):
    """Keys of ``custom_metadata`` other than ``covering`` land on the block's top level."""
    from geoparquet_io.core.duckdb_utils import get_duckdb_connection, sql_path
    from geoparquet_io.core.write_funnels import write_parquet_with_metadata

    src = str(test_data_dir / "buildings_test.parquet")
    out = str(tmp_path / "out.parquet")
    con = get_duckdb_connection(load_spatial=True, load_httpfs=False)
    try:
        write_parquet_with_metadata(
            con,
            f"SELECT * FROM read_parquet({sql_path(src)})",
            out,
            original_metadata=pq.read_schema(src).metadata,
            custom_metadata={"note": "x"},
            geoparquet_version="1.1",
            write_strategy=strategy,
        )
    finally:
        con.close()
    geo = _geo(Path(out))
    assert geo["note"] == "x"
    assert "note" not in geo["columns"][geo["primary_column"]]
