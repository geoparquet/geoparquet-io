#!/usr/bin/env python3
"""Write the ``stac-geoparquet`` footer key into a local Parquet file."""

import functools
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

from geoparquet_io.core.exceptions import GeoParquetError
from geoparquet_io.core.file_utils import handle_output_overwrite, is_same_file_path
from geoparquet_io.core.logging_config import debug, success, warn
from geoparquet_io.core.parquet_footer import patch_or_rewrite
from geoparquet_io.core.remote import is_remote_url
from geoparquet_io.core.write_funnels import rewrite_footer_kv

if TYPE_CHECKING:
    import pyarrow as pa

#: The footer key the stac-geoparquet specification reserves.
STAC_GEOPARQUET_KEY = "stac-geoparquet"

#: The specification versions that define the key's shape. There is no third.
SUPPORTED_STAC_GEOPARQUET_VERSIONS = ("1.0.0", "1.1.0")

DEFAULT_STAC_GEOPARQUET_VERSION = "1.1.0"

#: The columns the 1.1.0 specification lists as required for an Item row.
REQUIRED_ITEM_COLUMNS = ("id", "geometry", "bbox", "links", "assets", "stac_extensions")

#: The payload fields this module interprets; any other top-level field an
#: existing value carries is passed through untouched.
_INTERPRETED_FIELDS = ("version", "collection", "collections")


def _validated_version(version: str) -> str:
    """The stac-geoparquet spec version, or a refusal naming the ones that exist."""
    if version in SUPPORTED_STAC_GEOPARQUET_VERSIONS:
        return version
    allowed = ", ".join(SUPPORTED_STAC_GEOPARQUET_VERSIONS)
    raise GeoParquetError(
        f"Unsupported stac-geoparquet version '{version}'. "
        f"The specification defines {allowed} and nothing else, and the "
        f"version written into the footer is the one a reader dispatches on."
    )


def load_collection(collection: "dict | str | Path") -> dict:
    """A STAC Collection as a dict, read from a path when one is given.
    Raises GeoParquetError if the file cannot be read or does not hold a JSON object.
    """
    if isinstance(collection, dict):
        return collection

    source = Path(collection)
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as exc:
        raise GeoParquetError(f"Cannot read the STAC Collection at {source}: {exc}") from exc

    try:
        parsed = json.loads(text)
    # RecursionError: a pathologically nested document, which the decoder
    # reports by blowing the stack rather than as a JSONDecodeError.
    except (json.JSONDecodeError, RecursionError) as exc:
        raise GeoParquetError(f"{source} is not valid JSON: {exc}") from exc

    if not isinstance(parsed, dict):
        raise GeoParquetError(
            f"{source} does not hold a JSON object, so it is not a STAC Collection."
        )
    return parsed


def _collection_id(collection: dict) -> str:
    """The id the ``collections`` map is keyed by, or a refusal when the Collection has none.
    The spec requires the map key to match the Collection's own id.
    """
    identifier = collection.get("id")
    if isinstance(identifier, str) and identifier:
        kind = collection.get("type")
        if kind is not None and kind != "Collection":
            warn(
                f"The STAC object '{identifier}' has type '{kind}', not 'Collection'. "
                "stac-geoparquet's footer holds the Collections the rows belong to; "
                "writing it anyway."
            )
        return identifier
    raise GeoParquetError(
        "The STAC Collection has no 'id'. stac-geoparquet keys its 'collections' "
        "map by collection id -- it is what an Item's 'collection' field points "
        "at -- so a Collection without one cannot be written into the footer."
    )


def stac_geoparquet_metadata(
    collection: "dict | str | Path",
    version: str = DEFAULT_STAC_GEOPARQUET_VERSION,
) -> dict:
    """The value of the ``stac-geoparquet`` footer key, holding one Collection keyed by its id.
    Raises GeoParquetError on an unknown spec version or an unreadable or id-less Collection.
    """
    version = _validated_version(version)
    parsed = load_collection(collection)
    return {"version": version, "collections": {_collection_id(parsed): parsed}}


def _parsed_existing_payload(raw: bytes | None, source: str) -> dict | None:
    """Any ``stac-geoparquet`` value `source` already carries, parsed, or ``None``.
    Raises on invalid JSON, a non-object, or a ``collections`` entry that is not an object.
    """
    if raw is None:
        return None
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, RecursionError) as exc:
        raise GeoParquetError(
            f"{source} already carries a stac-geoparquet key that is not valid JSON: {exc}"
        ) from exc
    if not isinstance(parsed, dict):
        raise GeoParquetError(
            f"{source} already carries a stac-geoparquet key that is not a JSON object, "
            "so it has no 'collections' map to merge the new Collection into."
        )
    carried = parsed.get("collections")
    if carried is not None and not isinstance(carried, dict):
        raise GeoParquetError(
            f"{source} already carries a stac-geoparquet 'collections' entry that is not "
            "a JSON object (a map keyed by collection id), so it cannot be merged with."
        )
    singular = parsed.get("collection")
    if singular is not None and not (
        isinstance(singular, dict) and isinstance(singular.get("id"), str) and singular["id"]
    ):
        raise GeoParquetError(
            f"{source} already carries a stac-geoparquet singular 'collection' that is not "
            "a Collection object with an 'id', so it cannot be folded into 'collections'."
        )
    return parsed


def _carried_collections(existing: dict) -> dict[str, Any]:
    """Every Collection an existing value names, keyed by id.
    Includes a 1.0.0 singular ``collection``; the map's entry wins if both name the id.
    """
    collections: dict[str, Any] = {}
    singular = existing.get("collection")
    if singular is not None:
        collections[singular["id"]] = singular
    collections.update(existing.get("collections") or {})
    return collections


def _merged_payload(existing: dict | None, payload: dict) -> dict[str, Any]:
    """`payload`'s one collection, unioned into any ``collections`` map already there.
    A repeated id is replaced; under 1.0.0 more than one Collection is refused.
    """
    existing = existing or {}
    collections = {**_carried_collections(existing), **payload["collections"]}

    version = payload["version"]
    merged = {k: v for k, v in existing.items() if k not in _INTERPRETED_FIELDS}
    merged["version"] = version
    merged["collections"] = collections
    if version == "1.0.0":
        if len(collections) > 1:
            raise GeoParquetError(
                "stac-geoparquet 1.0.0 holds a single 'collection', but the result would "
                f"name {len(collections)} ({', '.join(collections)}). Use version 1.1.0, "
                "whose 'collections' map holds several."
            )
        merged["collection"] = next(iter(collections.values()))
    return merged


def _serialized(payload: dict) -> str:
    """`payload` as strict JSON, or a refusal.
    ``NaN``/``Infinity`` are refused: strict readers would reject the whole footer value.
    """
    try:
        return json.dumps(payload, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise GeoParquetError(f"The stac-geoparquet value is not valid JSON: {exc}") from exc


def _warn_if_not_items(column_names: "list[str]", source: str) -> None:
    """Warn, never refuse, when `source` lacks columns the spec requires of an Item row."""
    missing = [name for name in REQUIRED_ITEM_COLUMNS if name not in column_names]
    if missing:
        warn(
            f"{source} has no {', '.join(missing)} column(s), which stac-geoparquet "
            "requires of a STAC Item row. Writing the footer key anyway."
        )


def _summary(payload: dict, added: str) -> str:
    """The success line: the Collection this call wrote, then any already there."""
    line = f"Added stac-geoparquet {payload['version']} metadata for collection '{added}'"
    others = [name for name in payload["collections"] if name != added]
    if others:
        line += f" (the file also names {', '.join(others)})"
    return line


def add_stac_metadata_table(
    table: "pa.Table",
    collection: "dict | str | Path",
    *,
    version: str = DEFAULT_STAC_GEOPARQUET_VERSION,
) -> "pa.Table":
    """Merge a Collection into an Arrow table's ``stac-geoparquet`` schema metadata key.
    Raises GeoParquetError on a bad version or Collection, or an existing value that is not valid.
    """
    payload = stac_geoparquet_metadata(collection, version)
    schema_metadata = dict(table.schema.metadata) if table.schema.metadata else {}
    existing = _parsed_existing_payload(
        schema_metadata.get(STAC_GEOPARQUET_KEY.encode("utf-8")), "the table"
    )
    merged = _serialized(_merged_payload(existing, payload))
    _warn_if_not_items(table.column_names, "The table")
    schema_metadata[STAC_GEOPARQUET_KEY.encode("utf-8")] = merged.encode("utf-8")
    return table.replace_schema_metadata(schema_metadata)


def _refuse_remote(*paths: "str | None") -> None:
    """The footer patch reads and writes a local file; a URL is not one."""
    for path in paths:
        if path is not None and is_remote_url(path):
            raise GeoParquetError(
                f"Remote URLs are not supported for footer metadata: {path}\n"
                "Download the file locally, add the metadata, then upload it."
            )


def _existing_payload(parquet_file: str) -> "tuple[dict | None, list[str]]":
    """`parquet_file`'s current ``stac-geoparquet`` value, and its column names.
    Unions the plain footer entry and the ``ARROW:schema`` copy; the Arrow copy wins an id.
    """
    key = STAC_GEOPARQUET_KEY.encode("utf-8")
    try:
        schema = pq.read_schema(parquet_file)
        plain = pq.read_metadata(parquet_file).metadata or {}
    except Exception as exc:  # pyarrow raises assorted error types here
        raise GeoParquetError(f"Cannot read {parquet_file}'s existing metadata: {exc}") from exc
    arrow_value = _parsed_existing_payload((schema.metadata or {}).get(key), parquet_file)
    plain_value = _parsed_existing_payload(plain.get(key), parquet_file)
    names = list(schema.names)
    if plain_value is None or plain_value == arrow_value:
        return arrow_value, names
    if arrow_value is None:
        return plain_value, names
    union = {**plain_value, **arrow_value}
    union.pop("collection", None)
    union["collections"] = {
        **_carried_collections(plain_value),
        **_carried_collections(arrow_value),
    }
    return union, names


def add_stac_metadata(
    parquet_file: str,
    collection: "dict | str | Path",
    *,
    version: str = DEFAULT_STAC_GEOPARQUET_VERSION,
    output_file: str | None = None,
    overwrite: bool = False,
    verbose: bool = False,
) -> None:
    """Merge a Collection into a local file's ``stac-geoparquet`` footer key.
    In place unless `output_file` is set; a refusal leaves the input untouched.
    """
    payload = stac_geoparquet_metadata(collection, version)
    _serialized(payload)  # refuse a non-JSON Collection before opening anything
    added = next(iter(payload["collections"]))

    _refuse_remote(parquet_file, output_file)
    if not os.path.exists(parquet_file):
        raise GeoParquetError(f"Input file not found: {parquet_file}")
    destination = output_file or parquet_file
    if is_same_file_path(destination, parquet_file):
        # `./a.parquet` for `a.parquet` is the in-place patch, not an output.
        destination = parquet_file
    else:
        handle_output_overwrite(destination, overwrite)

    existing, column_names = _existing_payload(parquet_file)
    payload = _merged_payload(existing, payload)
    serialized = _serialized(payload)
    _warn_if_not_items(column_names, parquet_file)

    if verbose:
        debug(f"stac-geoparquet payload:\n{json.dumps(payload, indent=2)}")

    patch_or_rewrite(
        parquet_file,
        {STAC_GEOPARQUET_KEY: serialized},
        output_file=destination,
        rewrite=functools.partial(rewrite_footer_kv, verbose=verbose),
        verbose=verbose,
    )

    success(_summary(payload, added))
