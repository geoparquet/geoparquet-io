"""A minimal, single-writer Apache Iceberg REST catalog over a local file:// warehouse.

Vendored for the tests of ``write_iceberg_snapshot`` from
https://github.com/cholmes/iceberg-testbed/blob/e9404132/scripts/rest_catalog.py
(CC0 1.0). The code is unchanged apart from formatting and the HTTP method
handlers, which are set by name after the class.
It is a test stand-in: no authentication, one writer lock, ``file://`` storage only.

Why this exists
---------------
DuckDB 2.0.1's catalog-free ``COPY ... TO <dir> (FORMAT iceberg, "format-version" 3)``
only ever CREATES a table with exactly one snapshot; a second COPY, an APPEND and
an OVERWRITE are all refused ("only creates new tables"). Multiple snapshots --
which is what time travel needs -- therefore require a catalog. There is no Java
and no Docker on this machine, so instead of running a reference catalog we
implement just enough of the Iceberg REST Catalog API for DuckDB's iceberg
extension to drive: config, namespaces, create table, load table, commit.

DuckDB does all the real work. It writes the Parquet data files, the Avro
manifests and manifest lists, and the Puffin deletion vectors. This server only
owns ``<table>/metadata/vN.metadata.json``: on every commit it applies the
spec's TableUpdate actions to the current metadata document and writes the next
version.

Usage
-----
    python scripts/rest_catalog.py --warehouse build/warehouse --port 8181

then, in DuckDB::

    ATTACH 'build/warehouse' AS ice (
        TYPE iceberg,
        URI 'http://127.0.0.1:8181',
        AUTHORIZATION_TYPE 'none',
        ACCESS_DELEGATION_MODE 'none',
        DISABLE_MULTI_TABLE_COMMIT true
    );

Every request and every commit body is appended to ``<warehouse>/_requests.log``
so that what DuckDB actually sends can be inspected rather than guessed at.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlparse

# DuckDB's NAMESPACE_SEPARATOR default is the ASCII unit separator.
UNIT_SEP = "\x1f"

LOCK = threading.Lock()


class CatalogError(Exception):
    def __init__(self, status: int, kind: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.kind = kind
        self.message = message


class Catalog:
    """Namespaces and tables as directories under a local warehouse root."""

    def __init__(self, warehouse: Path) -> None:
        self.warehouse = warehouse.resolve()
        self.warehouse.mkdir(parents=True, exist_ok=True)
        self.log_path = self.warehouse / "_requests.log"
        # Tables created with stage-create=true exist only here until committed.
        self.staged: dict[str, dict] = {}

    # ---------------------------------------------------------------- logging
    def log(self, *parts: object) -> None:
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(" ".join(str(p) for p in parts) + "\n")

    # ------------------------------------------------------------- filesystem
    def ns_dir(self, levels: list[str]) -> Path:
        path = self.warehouse
        for level in levels:
            if not level or "/" in level or level in (".", ".."):
                raise CatalogError(400, "BadRequestException", f"bad namespace level {level!r}")
            path = path / level
        return path

    def table_dir(self, levels: list[str], table: str) -> Path:
        if not table or "/" in table or table in (".", ".."):
            raise CatalogError(400, "BadRequestException", f"bad table name {table!r}")
        return self.ns_dir(levels) / table

    def table_uri(self, levels: list[str], table: str) -> str:
        return (self.table_dir(levels, table)).as_uri()

    @staticmethod
    def _versions(meta_dir: Path) -> list[tuple[int, Path]]:
        found = []
        for path in meta_dir.glob("v*.metadata.json"):
            match = re.fullmatch(r"v(\d+)\.metadata\.json", path.name)
            if match:
                found.append((int(match.group(1)), path))
        return sorted(found)

    def current_metadata(self, levels: list[str], table: str) -> tuple[int, Path, dict]:
        meta_dir = self.table_dir(levels, table) / "metadata"
        versions = self._versions(meta_dir)
        if not versions:
            raise CatalogError(
                404, "NoSuchTableException", f"table does not exist: {'.'.join([*levels, table])}"
            )
        version, path = versions[-1]
        return version, path, json.loads(path.read_text(encoding="utf-8"))

    def write_metadata(self, levels: list[str], table: str, version: int, metadata: dict) -> str:
        meta_dir = self.table_dir(levels, table) / "metadata"
        meta_dir.mkdir(parents=True, exist_ok=True)
        path = meta_dir / f"v{version}.metadata.json"
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
        os.replace(tmp, path)
        # version-hint.text is what a catalog-free reader (and DuckDB's own
        # iceberg_scan on a plain directory) uses to find the current version.
        (meta_dir / "version-hint.text").write_text(str(version), encoding="utf-8")
        return path.as_uri()

    # ------------------------------------------------------------ table model
    def new_metadata(self, location: str, request: dict) -> dict:
        props = dict(request.get("properties") or {})
        format_version = int(props.pop("format-version", 2))
        schema = dict(request.get("schema") or {})
        schema.setdefault("schema-id", 0)
        schema.setdefault("type", "struct")
        spec = request.get("partition-spec") or {"spec-id": 0, "fields": []}
        spec = dict(spec)
        spec.setdefault("spec-id", 0)
        spec.setdefault("fields", [])
        order = request.get("write-order") or {"order-id": 0, "fields": []}
        order = dict(order)
        order.setdefault("order-id", 0)
        order.setdefault("fields", [])

        metadata = {
            "format-version": format_version,
            "table-uuid": str(uuid.uuid4()),
            "location": location.rstrip("/"),
            "last-sequence-number": 0,
            "last-updated-ms": int(time.time() * 1000),
            "last-column-id": _max_field_id(schema),
            "schemas": [schema],
            "current-schema-id": schema["schema-id"],
            "partition-specs": [spec],
            "default-spec-id": spec["spec-id"],
            "last-partition-id": _max_partition_id(spec),
            "properties": props,
            "current-snapshot-id": -1,
            "snapshots": [],
            "snapshot-log": [],
            "metadata-log": [],
            "sort-orders": [order],
            "default-sort-order-id": order["order-id"],
            "refs": {},
        }
        if format_version >= 3:
            metadata["next-row-id"] = 0
        return metadata

    # ----------------------------------------------------------- the commit
    def apply_updates(self, metadata: dict, updates: list[dict]) -> dict:
        meta = json.loads(json.dumps(metadata))  # a copy; all-or-nothing
        last_added_schema: int | None = None
        last_added_spec: int | None = None
        last_added_order: int | None = None

        for update in updates:
            action = update.get("action")
            if action == "assign-uuid":
                meta["table-uuid"] = update["uuid"]

            elif action == "upgrade-format-version":
                new = int(update["format-version"])
                if new < meta.get("format-version", 2):
                    raise CatalogError(
                        400, "BadRequestException", "cannot downgrade format-version"
                    )
                meta["format-version"] = new
                if new >= 3:
                    meta.setdefault("next-row-id", 0)

            elif action == "add-schema":
                schema = dict(update["schema"])
                ids = {s.get("schema-id") for s in meta["schemas"]}
                if "schema-id" not in schema:
                    schema["schema-id"] = (max(ids) + 1) if ids else 0
                if schema["schema-id"] in ids:
                    meta["schemas"] = [
                        schema if s.get("schema-id") == schema["schema-id"] else s
                        for s in meta["schemas"]
                    ]
                else:
                    meta["schemas"].append(schema)
                last_added_schema = schema["schema-id"]
                declared = update.get("last-column-id")
                meta["last-column-id"] = max(
                    meta.get("last-column-id", 0),
                    int(declared) if declared is not None else 0,
                    _max_field_id(schema),
                )

            elif action == "set-current-schema":
                sid = int(update["schema-id"])
                if sid == -1:
                    if last_added_schema is None:
                        raise CatalogError(
                            400, "BadRequestException", "set-current-schema -1 with no added schema"
                        )
                    sid = last_added_schema
                if sid not in {s.get("schema-id") for s in meta["schemas"]}:
                    raise CatalogError(400, "BadRequestException", f"no such schema-id {sid}")
                meta["current-schema-id"] = sid

            elif action in ("add-spec", "add-partition-spec"):
                spec = dict(update["spec"])
                ids = {s.get("spec-id") for s in meta["partition-specs"]}
                if "spec-id" not in spec:
                    spec["spec-id"] = (max(ids) + 1) if ids else 0
                if spec["spec-id"] in ids:
                    meta["partition-specs"] = [
                        spec if s.get("spec-id") == spec["spec-id"] else s
                        for s in meta["partition-specs"]
                    ]
                else:
                    meta["partition-specs"].append(spec)
                last_added_spec = spec["spec-id"]
                meta["last-partition-id"] = max(
                    meta.get("last-partition-id", 999), _max_partition_id(spec)
                )

            elif action in ("set-default-spec", "set-default-partition-spec"):
                sid = int(update["spec-id"])
                if sid == -1:
                    if last_added_spec is None:
                        raise CatalogError(
                            400, "BadRequestException", "set-default-spec -1 with no added spec"
                        )
                    sid = last_added_spec
                meta["default-spec-id"] = sid

            elif action in ("add-sort-order", "add-order"):
                order = dict(update["sort-order"])
                ids = {o.get("order-id") for o in meta["sort-orders"]}
                if "order-id" not in order:
                    order["order-id"] = (max(ids) + 1) if ids else 0
                if order["order-id"] in ids:
                    meta["sort-orders"] = [
                        order if o.get("order-id") == order["order-id"] else o
                        for o in meta["sort-orders"]
                    ]
                else:
                    meta["sort-orders"].append(order)
                last_added_order = order["order-id"]

            elif action == "set-default-sort-order":
                oid = int(update["sort-order-id"])
                if oid == -1:
                    if last_added_order is None:
                        raise CatalogError(
                            400,
                            "BadRequestException",
                            "set-default-sort-order -1 with no added order",
                        )
                    oid = last_added_order
                meta["default-sort-order-id"] = oid

            elif action == "add-snapshot":
                snapshot = dict(update["snapshot"])
                seq = snapshot.get("sequence-number")
                if seq is None:
                    seq = int(meta.get("last-sequence-number", 0)) + 1
                    snapshot["sequence-number"] = seq
                meta["last-sequence-number"] = max(
                    int(meta.get("last-sequence-number", 0)), int(seq)
                )
                if meta.get("format-version", 2) >= 3:
                    # Row lineage: the catalog hands out the next-row-id range.
                    if snapshot.get("first-row-id") is None:
                        snapshot["first-row-id"] = int(meta.get("next-row-id", 0))
                    added = snapshot.get("added-rows")
                    if added is None:
                        added = int((snapshot.get("summary") or {}).get("added-records", 0) or 0)
                    meta["next-row-id"] = max(
                        int(meta.get("next-row-id", 0)),
                        int(snapshot["first-row-id"]) + int(added),
                    )
                meta["snapshots"] = [
                    s
                    for s in meta.get("snapshots", [])
                    if s.get("snapshot-id") != snapshot.get("snapshot-id")
                ]
                meta["snapshots"].append(snapshot)

            elif action == "remove-snapshots":
                drop = {int(i) for i in update.get("snapshot-ids", [])}
                meta["snapshots"] = [
                    s for s in meta.get("snapshots", []) if int(s["snapshot-id"]) not in drop
                ]
                meta["snapshot-log"] = [
                    e for e in meta.get("snapshot-log", []) if int(e["snapshot-id"]) not in drop
                ]

            elif action == "remove-snapshot-ref":
                meta.get("refs", {}).pop(update["ref-name"], None)

            elif action == "set-snapshot-ref":
                name = update["ref-name"]
                ref = {
                    "snapshot-id": int(update["snapshot-id"]),
                    "type": update.get("type", "branch"),
                }
                for key in (
                    "min-snapshots-to-keep",
                    "max-snapshot-age-ms",
                    "max-ref-age-ms",
                ):
                    if update.get(key) is not None:
                        ref[key] = update[key]
                meta.setdefault("refs", {})[name] = ref
                if name == "main":
                    meta["current-snapshot-id"] = ref["snapshot-id"]
                    snap = next(
                        (
                            s
                            for s in meta.get("snapshots", [])
                            if int(s["snapshot-id"]) == ref["snapshot-id"]
                        ),
                        None,
                    )
                    stamp = int(snap["timestamp-ms"]) if snap else int(time.time() * 1000)
                    meta.setdefault("snapshot-log", []).append(
                        {"timestamp-ms": stamp, "snapshot-id": ref["snapshot-id"]}
                    )

            elif action == "set-properties":
                meta.setdefault("properties", {}).update(
                    {k: str(v) for k, v in (update.get("updates") or {}).items()}
                )

            elif action == "remove-properties":
                for key in update.get("removals") or []:
                    meta.get("properties", {}).pop(key, None)

            elif action == "set-location":
                meta["location"] = str(update["location"]).rstrip("/")

            elif action == "set-statistics":
                stats = update.get("statistics") or update
                meta.setdefault("statistics", [])
                sid = stats.get("snapshot-id", update.get("snapshot-id"))
                meta["statistics"] = [
                    s for s in meta["statistics"] if s.get("snapshot-id") != sid
                ] + [stats]

            elif action == "remove-statistics":
                sid = update.get("snapshot-id")
                meta["statistics"] = [
                    s for s in meta.get("statistics", []) if s.get("snapshot-id") != sid
                ]

            elif action == "set-partition-statistics":
                stats = update.get("partition-statistics") or update
                meta.setdefault("partition-statistics", [])
                sid = stats.get("snapshot-id")
                meta["partition-statistics"] = [
                    s for s in meta["partition-statistics"] if s.get("snapshot-id") != sid
                ] + [stats]

            elif action == "remove-partition-statistics":
                sid = update.get("snapshot-id")
                meta["partition-statistics"] = [
                    s for s in meta.get("partition-statistics", []) if s.get("snapshot-id") != sid
                ]

            elif action == "enable-row-lineage":
                meta.setdefault("next-row-id", 0)

            elif action in ("remove-schemas", "remove-partition-specs"):
                key = "schemas" if action == "remove-schemas" else "partition-specs"
                idkey = "schema-id" if action == "remove-schemas" else "spec-id"
                drop = {int(i) for i in (update.get(f"{idkey}s") or [])}
                meta[key] = [s for s in meta[key] if int(s[idkey]) not in drop]

            else:
                raise CatalogError(
                    400, "BadRequestException", f"unsupported TableUpdate action {action!r}"
                )

        meta["last-updated-ms"] = int(time.time() * 1000)
        return meta

    def check_requirements(self, metadata: dict | None, requirements: list[dict]) -> None:
        for req in requirements:
            kind = req.get("type")
            if kind == "assert-create":
                if metadata is not None:
                    raise CatalogError(409, "AlreadyExistsException", "table already exists")
            elif metadata is None:
                raise CatalogError(404, "NoSuchTableException", "table does not exist")
            elif kind == "assert-table-uuid":
                if metadata.get("table-uuid") != req.get("uuid"):
                    raise CatalogError(409, "CommitFailedException", "table-uuid mismatch")
            elif kind == "assert-ref-snapshot-id":
                ref = (metadata.get("refs") or {}).get(req.get("ref"))
                want = req.get("snapshot-id")
                have = ref["snapshot-id"] if ref else None
                if want is None:
                    if have is not None:
                        raise CatalogError(
                            409, "CommitFailedException", f"ref {req.get('ref')} already exists"
                        )
                elif have != want:
                    raise CatalogError(
                        409,
                        "CommitFailedException",
                        f"ref {req.get('ref')} is {have}, expected {want}",
                    )
            elif kind == "assert-current-schema-id":
                if metadata.get("current-schema-id") != req.get("current-schema-id"):
                    raise CatalogError(409, "CommitFailedException", "current-schema-id mismatch")
            elif kind == "assert-last-assigned-field-id":
                if metadata.get("last-column-id") != req.get("last-assigned-field-id"):
                    raise CatalogError(409, "CommitFailedException", "last-column-id mismatch")
            elif kind == "assert-last-assigned-partition-id":
                if metadata.get("last-partition-id") != req.get("last-assigned-partition-id"):
                    raise CatalogError(409, "CommitFailedException", "last-partition-id mismatch")
            elif kind == "assert-default-spec-id":
                if metadata.get("default-spec-id") != req.get("default-spec-id"):
                    raise CatalogError(409, "CommitFailedException", "default-spec-id mismatch")
            elif kind == "assert-default-sort-order-id":
                if metadata.get("default-sort-order-id") != req.get("default-sort-order-id"):
                    raise CatalogError(
                        409, "CommitFailedException", "default-sort-order-id mismatch"
                    )
            # Unknown requirement types are ignored: this is a single-writer
            # local catalog, so there is no concurrent commit to lose to.


def _max_field_id(node: object) -> int:
    """The largest ``id`` anywhere in a schema/type tree."""
    best = 0
    if isinstance(node, dict):
        for key, val in node.items():
            if key in ("id", "field-id", "element-id", "key-id", "value-id") and isinstance(
                val, int
            ):
                best = max(best, val)
            else:
                best = max(best, _max_field_id(val))
    elif isinstance(node, list):
        for item in node:
            best = max(best, _max_field_id(item))
    return best


def _max_partition_id(spec: dict) -> int:
    ids = [f.get("field-id", 0) for f in spec.get("fields", []) if isinstance(f, dict)]
    return max([999, *[i for i in ids if isinstance(i, int)]])


class Handler(BaseHTTPRequestHandler):
    catalog: Catalog = None  # set on the server class

    # ------------------------------------------------------------------ plumbing
    def log_message(self, fmt: str, *args) -> None:  # quieter stderr
        pass

    def _body(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        raw = self.rfile.read(length)
        self.catalog.log("   body:", raw.decode("utf-8", "replace")[:20000])
        try:
            return json.loads(raw)
        except Exception as exc:
            raise CatalogError(400, "BadRequestException", f"bad JSON body: {exc}") from exc

    def _send(self, status: int, payload: object | None) -> None:
        data = b"" if payload is None else json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _error(self, exc: CatalogError) -> None:
        self.catalog.log("   ERROR", exc.status, exc.kind, exc.message)
        self._send(
            exc.status,
            {
                "error": {
                    "message": exc.message,
                    "type": exc.kind,
                    "code": exc.status,
                }
            },
        )

    def _route(self, method: str) -> None:
        parsed = urlparse(self.path)
        self.catalog.log(f"{method} {self.path}")
        parts = [unquote(p) for p in parsed.path.strip("/").split("/") if p]
        try:
            with LOCK:
                self.dispatch(method, parts, parsed.query)
        except CatalogError as exc:
            self._error(exc)
        except Exception as exc:  # pragma: no cover - surfaced to the client
            import traceback

            self.catalog.log("   TRACEBACK", traceback.format_exc())
            self._error(CatalogError(500, "InternalServerError", repr(exc)))

    # -------------------------------------------------------------------- routes
    def dispatch(self, method: str, parts: list[str], query: str) -> None:
        cat = self.catalog
        if parts and parts[0] == "v1":
            parts = parts[1:]
        if not parts:
            raise CatalogError(404, "NotFound", "no route")

        if parts[0] == "config" and method == "GET":
            return self._send(
                200,
                {
                    "defaults": {},
                    "overrides": {"warehouse": str(cat.warehouse)},
                    "endpoints": [
                        "GET /v1/{prefix}/namespaces",
                        "POST /v1/{prefix}/namespaces",
                        "GET /v1/{prefix}/namespaces/{namespace}",
                        "DELETE /v1/{prefix}/namespaces/{namespace}",
                        "GET /v1/{prefix}/namespaces/{namespace}/tables",
                        "POST /v1/{prefix}/namespaces/{namespace}/tables",
                        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    ],
                },
            )

        if parts[0] == "oauth":  # a token for the asking; auth is not the point here
            return self._send(
                200, {"access_token": "unused", "token_type": "bearer", "expires_in": 86400}
            )

        if parts[0] != "namespaces":
            raise CatalogError(404, "NotFound", f"no route for /{'/'.join(parts)}")

        # /namespaces
        if len(parts) == 1:
            if method == "GET":
                found = []
                for path in sorted(cat.warehouse.iterdir()):
                    if path.is_dir() and not path.name.startswith("_"):
                        found.append([path.name])
                return self._send(200, {"namespaces": found})
            if method == "POST":
                body = self._body()
                levels = body.get("namespace") or []
                cat.ns_dir(levels).mkdir(parents=True, exist_ok=True)
                return self._send(
                    200, {"namespace": levels, "properties": body.get("properties") or {}}
                )
            raise CatalogError(405, "NotAllowed", method)

        levels = parts[1].split(UNIT_SEP)

        # /namespaces/{ns}
        if len(parts) == 2:
            exists = cat.ns_dir(levels).is_dir()
            if method in ("GET", "HEAD"):
                if not exists:
                    raise CatalogError(
                        404, "NoSuchNamespaceException", f"no such namespace {levels}"
                    )
                return self._send(
                    200 if method == "GET" else 204,
                    {"namespace": levels, "properties": {}} if method == "GET" else None,
                )
            if method == "DELETE":
                if not exists:
                    raise CatalogError(
                        404, "NoSuchNamespaceException", f"no such namespace {levels}"
                    )
                return self._send(204, None)
            raise CatalogError(405, "NotAllowed", method)

        if parts[2] == "tables":
            # /namespaces/{ns}/tables
            if len(parts) == 3:
                if method == "GET":
                    ns = cat.ns_dir(levels)
                    found = []
                    if ns.is_dir():
                        for path in sorted(ns.iterdir()):
                            if (path / "metadata").is_dir():
                                found.append({"namespace": levels, "name": path.name})
                    return self._send(200, {"identifiers": found})
                if method == "POST":
                    return self._create_table(levels, self._body())
                raise CatalogError(405, "NotAllowed", method)

            table = parts[3]
            # /namespaces/{ns}/tables/{table}
            if len(parts) == 4:
                if method in ("GET", "HEAD"):
                    try:
                        _, path, metadata = cat.current_metadata(levels, table)
                    except CatalogError:
                        raise
                    if method == "HEAD":
                        return self._send(204, None)
                    return self._send(
                        200,
                        {
                            "metadata-location": path.as_uri(),
                            "metadata": metadata,
                            "config": {},
                        },
                    )
                if method == "POST":
                    return self._commit_table(levels, table, self._body())
                if method == "DELETE":
                    import shutil

                    shutil.rmtree(cat.table_dir(levels, table), ignore_errors=True)
                    cat.staged.pop(f"{levels}/{table}", None)
                    return self._send(204, None)
                raise CatalogError(405, "NotAllowed", method)

        raise CatalogError(404, "NotFound", f"no route for /{'/'.join(parts)}")

    # --------------------------------------------------------------- operations
    def _create_table(self, levels: list[str], body: dict) -> None:
        cat = self.catalog
        name = body.get("name")
        if not name:
            raise CatalogError(400, "BadRequestException", "create table needs a name")
        meta_dir = cat.table_dir(levels, name) / "metadata"
        if Catalog._versions(meta_dir):
            raise CatalogError(409, "AlreadyExistsException", f"table exists: {name}")

        location = (body.get("location") or cat.table_uri(levels, name)).rstrip("/")
        metadata = cat.new_metadata(location, body)
        key = f"{levels}/{name}"

        # DuckDB writes its manifests/manifest lists straight into
        # <location>/metadata and its Parquet into <location>/data, and does
        # NOT create either directory first: without this the very first
        # commit dies with 'Cannot open file ...-m0.avro: No such file or
        # directory'. Creating them is the catalog's job, since the catalog is
        # what chose the location.
        for sub in ("metadata", "data"):
            (cat.table_dir(levels, name) / sub).mkdir(parents=True, exist_ok=True)

        if body.get("stage-create"):
            # Nothing is persisted: the follow-up commit with assert-create does it.
            cat.staged[key] = metadata
            cat.log("   staged create", key, "fv", metadata["format-version"])
            return self._send(
                200,
                {
                    "metadata-location": f"{location}/metadata/v1.metadata.json",
                    "metadata": metadata,
                    "config": {},
                },
            )

        cat.staged.pop(key, None)
        meta_location = cat.write_metadata(levels, name, 1, metadata)
        cat.log("   created", key, "fv", metadata["format-version"], meta_location)
        return self._send(
            200, {"metadata-location": meta_location, "metadata": metadata, "config": {}}
        )

    def _commit_table(self, levels: list[str], table: str, body: dict) -> None:
        cat = self.catalog
        key = f"{levels}/{table}"
        requirements = body.get("requirements") or []
        updates = body.get("updates") or []

        try:
            version, _, current = cat.current_metadata(levels, table)
        except CatalogError:
            version, current = 0, None

        cat.check_requirements(current, requirements)

        base = current
        if base is None:
            # A staged create's metadata is the base the client built its
            # updates against; without it an assert-create commit would have
            # to rebuild the schema from the updates alone.
            base = cat.staged.get(key) or {
                "format-version": 2,
                "table-uuid": str(uuid.uuid4()),
                "location": cat.table_uri(levels, table),
                "last-sequence-number": 0,
                "last-updated-ms": int(time.time() * 1000),
                "last-column-id": 0,
                "schemas": [],
                "current-schema-id": -1,
                "partition-specs": [],
                "default-spec-id": 0,
                "last-partition-id": 999,
                "properties": {},
                "current-snapshot-id": -1,
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [],
                "sort-orders": [],
                "default-sort-order-id": 0,
                "refs": {},
            }

        new = cat.apply_updates(base, updates)

        if current is not None:
            # metadata-log records where the PREVIOUS metadata document lives:
            # this is what makes time travel by timestamp, and DuckDB's
            # iceberg_use_metadata_log snapshot isolation, work.
            prev = cat.table_dir(levels, table) / "metadata" / f"v{version}.metadata.json"
            log = list(new.get("metadata-log") or [])
            log.append(
                {
                    "timestamp-ms": int(current.get("last-updated-ms", time.time() * 1000)),
                    "metadata-file": prev.as_uri(),
                }
            )
            new["metadata-log"] = log

        meta_location = cat.write_metadata(levels, table, version + 1, new)
        cat.staged.pop(key, None)
        cat.log(
            "   committed",
            key,
            f"v{version + 1}",
            "actions:",
            ",".join(u.get("action", "?") for u in updates),
            "snapshots:",
            len(new.get("snapshots", [])),
        )
        return self._send(200, {"metadata-location": meta_location, "metadata": new})


# http.server reads ``protocol_version`` and each ``do_<METHOD>`` by name, so
# they are set by name too: vulture sees no use of a method only the base class calls.
setattr(Handler, "protocol_version", "HTTP/1.1")  # noqa: B010
for _method in ("GET", "HEAD", "POST", "DELETE", "PUT"):
    setattr(Handler, f"do_{_method}", lambda self, method=_method: self._route(method))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--port", type=int, default=8181)
    args = parser.parse_args()

    catalog = Catalog(Path(args.warehouse))
    Handler.catalog = catalog
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(f"iceberg rest catalog: warehouse={catalog.warehouse} http://127.0.0.1:{args.port}")
    print(f"request log: {catalog.log_path}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
