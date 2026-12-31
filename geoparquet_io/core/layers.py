"""Layer enumeration for multi-layer spatial formats."""

from __future__ import annotations

import logging
import os
import sqlite3
import zipfile
from pathlib import Path
from urllib.parse import quote as url_quote

import duckdb

from geoparquet_io.core.duckdb_utils import sql_path
from geoparquet_io.core.exceptions import InvalidParameterError
from geoparquet_io.core.logging_config import debug
from geoparquet_io.core.remote import is_remote_url

logger = logging.getLogger(__name__)


def _is_geopackage(path: str) -> bool:
    """Check if file is a GeoPackage based on extension."""
    normalized = os.path.normpath(path).lower()
    return normalized.endswith(".gpkg")


def _is_filegdb(path: str) -> bool:
    """Check if path is a FileGDB directory based on extension."""
    normalized = os.path.normpath(path).lower()
    return normalized.endswith(".gdb")


def _list_geopackage_layers(path: str) -> list[str] | None:
    """List feature layers (not tiles) in a GeoPackage, or None if fewer than 2.
    Raises FileNotFoundError if it is missing and ValueError if it is not a valid GeoPackage.
    """
    # Normalize path for consistent handling
    path = os.path.normpath(path)
    debug(f"Listing layers in GeoPackage: {path}")

    # sqlite3 URI format is file:path?mode=ro, so the path must be URL-encoded.
    encoded_path = url_quote(path, safe="/:\\")
    uri = f"file:{encoded_path}?mode=ro"

    try:
        con = sqlite3.connect(uri, uri=True)
    except sqlite3.OperationalError as e:
        # File doesn't exist or can't be opened
        if "unable to open" in str(e).lower():
            raise FileNotFoundError(f"GeoPackage file not found: {path}") from e
        raise ValueError(f"Cannot open GeoPackage: {path}. Error: {e}") from e

    try:
        # Query only feature layers (data_type='features')
        # Tiles are not considered "layers" in gpio's context
        cursor = con.execute(
            """
            SELECT table_name FROM gpkg_contents
            WHERE data_type = 'features'
            ORDER BY table_name
            """
        )
        layers = [row[0] for row in cursor.fetchall()]
        debug(f"Found {len(layers)} feature layer(s) in GeoPackage")

    except sqlite3.DatabaseError as e:
        error_msg = str(e).lower()
        if "no such table" in error_msg:
            raise ValueError(f"Invalid GeoPackage (missing gpkg_contents table): {path}") from e
        raise ValueError(f"Invalid GeoPackage file: {path}. Error: {e}") from e

    finally:
        con.close()

    # Return None for 0 or 1 layers (consistent API contract)
    if len(layers) <= 1:
        debug(f"GeoPackage has {len(layers)} layer(s), returning None")
        return None

    return layers


def _list_filegdb_layers(path: str) -> list[str] | None:
    """List layers in a FileGDB directory (.gdb), or None if fewer than 2.
    Raises FileNotFoundError if it is missing and RuntimeError if DuckDB can't read it.
    """
    path = os.path.normpath(path)
    if not os.path.isdir(path):
        raise FileNotFoundError(f"FileGDB directory not found: {path}")

    from geoparquet_io.core.duckdb_utils import get_duckdb_connection

    con = get_duckdb_connection(load_spatial=True)
    try:
        layers = _filegdb_layer_names(con, path)
    finally:
        con.close()
    debug(f"Found {len(layers)} layer(s) in FileGDB")
    return layers if len(layers) > 1 else None


def _filegdb_layer_names(con, path: str) -> list[str]:
    """The layers GDAL opens in a FileGDB; ``ST_Read_Meta`` returns nothing for a directory.
    Raises RuntimeError if its catalog is missing or unreadable.
    """

    def table_file(table_id: int) -> str:
        return os.path.join(path, f"a{table_id:08x}.gdbtable")

    try:
        # Only the catalog's own ID is fixed; it maps every other table, GDB_Items included.
        tables = dict(
            con.execute(
                f"SELECT Name, ID FROM ST_Read({sql_path(table_file(1))}) WHERE Name IS NOT NULL"
            ).fetchall()
        )
        # shortcut: a FileGDB 9 has no GDB_Items, so its rasters are listed too.
        rasters = []
        if "GDB_Items" in tables:
            # GDAL's order: a table or feature class first, whatever else its XML mentions.
            rasters = con.execute(
                f"SELECT Name FROM ST_Read({sql_path(table_file(tables['GDB_Items']))}) "
                "WHERE contains(Definition, 'DERasterDataset') "
                "AND NOT regexp_matches(Definition, 'DEFeatureClassInfo|DETableInfo')"
            ).fetchall()
    except duckdb.Error as e:
        raise RuntimeError(f"Failed to read the FileGDB catalog: {path}. Error: {e}") from e

    def readable(table_id: int) -> bool:
        table = table_file(table_id)
        compressed = os.path.exists(f"{table}.sdc") or os.path.exists(f"{table}.cdf")
        return os.path.exists(table) and not compressed

    # GDAL shows neither a raster nor its backing tables as layers.
    hidden = {
        prefix + name
        for (name,) in rasters
        if name in tables
        for prefix in ("", "fras_ras_", "fras_aux_", "fras_bnd_", "fras_blk_")
    }
    return sorted(
        name
        for name, table_id in tables.items()
        if name not in hidden
        and not name.upper().startswith(("GDB_", "VAT_"))
        and readable(table_id)
    )


def require_layer(con, path: str, layer: str) -> None:
    """Raise unless ``layer`` is in the dataset, matching case exactly.
    Call it before ``ST_Read`` binds the name: DuckDB 1.5 ends the process on a missing layer.
    """
    if _is_filegdb(path):
        # A path that is not there is ST_Read's own error to raise.
        names = _filegdb_layer_names(con, path) if os.path.isdir(path) else None
    elif path.lower().endswith((".shp", ".dbf")):
        # One layer, named after the file. ST_Read_Meta refuses a field name that is not UTF-8.
        names = [Path(path).stem]
    else:
        try:
            rows = con.execute(f"SELECT layers FROM ST_Read_Meta({sql_path(path)})").fetchall()
            names = [entry["name"] for entry in rows[0][0]] if rows else None
        except duckdb.InvalidInputException as e:  # the same, in a zipped shapefile
            if not zipfile.is_zipfile(path):
                raise InvalidParameterError(
                    "layer",
                    f"cannot check for layer '{layer}' in {path}: {e} "
                    "Leave the layer out, or download and unzip the file first.",
                ) from e
            with zipfile.ZipFile(path) as archive:
                members = [Path(name) for name in archive.namelist()]
            # GDAL shows a .dbf with no .shp as a layer too.
            names = sorted({m.stem for m in members if m.suffix.lower() in (".shp", ".dbf")})
    if names is None or layer in names:
        return
    raise InvalidParameterError(
        "layer",
        f"layer '{layer}' not found in {path}. Available layers: {', '.join(names) or '(none)'}",
    )


def list_layers(path: str | os.PathLike) -> list[str] | None:
    """List layers of a local GeoPackage or FileGDB; None if fewer than 2 or for other formats.
    Raises FileNotFoundError, ValueError (empty path or URL) or RuntimeError (unreadable GDB).
    """
    if not path:
        raise ValueError("Path cannot be empty")

    # Convert to string (but don't normalize yet - URLs break with normpath)
    path_str = str(path)

    # Remote URLs are not supported - layer enumeration requires random access
    # Check BEFORE normalizing since normpath mangles URL schemes (s3:// -> s3:/)
    if is_remote_url(path_str):
        raise ValueError(
            f"Remote URLs are not supported for layer enumeration: {path_str}. "
            "Download the file locally first."
        )

    # Now safe to normalize for local paths
    path_str = os.path.normpath(path_str)

    debug(f"list_layers called with path: {path_str}")

    # GeoPackage: sqlite-based, use direct query
    if _is_geopackage(path_str):
        return _list_geopackage_layers(path_str)

    # FileGDB: directory-based, use DuckDB
    if _is_filegdb(path_str):
        return _list_filegdb_layers(path_str)

    # For other formats, check existence then return None
    path_obj = Path(path_str)
    if not path_obj.exists():
        raise FileNotFoundError(f"File not found: {path_str}")

    debug(f"Unrecognized or single-layer format: {path_str}")
    # Single-layer formats: GeoJSON, Shapefile, Parquet, FlatGeobuf, etc.
    return None
