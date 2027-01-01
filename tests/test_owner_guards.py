"""Owner guards: a second copy of an owned decision, a banned call or dead code fails the build.
Exemptions are in ``scripts/owner_exemptions.toml``; ``EXPECTED_COUNTS`` pins their number.
"""

from __future__ import annotations

import ast
import functools
import json
import re
import subprocess
import sys
import tomllib
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from fnmatch import fnmatchcase
from http import HTTPStatus
from pathlib import Path

import pytest

from geoparquet_io.core.parquet_writer import DEFAULT_ROW_GROUP_ROWS
from tests._guard_scan import Source, parse, walk, walk_scope
from tests._precommit_hook import core_tree, hook_entry

REPO = Path(__file__).resolve().parents[1]
PACKAGE = REPO / "geoparquet_io"
OWNER = PACKAGE / "core" / "duckdb_utils.py"
EXEMPTIONS_FILE = REPO / "scripts" / "owner_exemptions.toml"
CHECK_OWNER_DEFS = REPO / "scripts" / "check_owner_defs.py"

#: The pinned number of exemption entries per check (G1 per arm). Lower it with
#: the commit that deletes a copy; raising it needs a reason in review.
EXPECTED_COUNTS = {
    "G1.binary_mb": 0,
    "G1.raw_parquet_copy": 4,
    "G1.tid251": 6,
    "G1.geo_parse": 0,
    "G1.set_memory_limit": 0,
    "G1.sql_escape": 0,
    "G1.sql_escape_hand_quote": 0,
    "G1.cgroup": 0,
    "G1.duckdb_version": 0,
    "G1.retry_loop": 0,
    "G1.retry_constants": 0,
    "G1.retry_param_defaults": 0,
    "G1.retry_status_sets": 2,
    "G1.retry_after": 0,
    "G1.retry_wrappers": 0,
    "G1.json_dumps": 21,
    "G1.parquet_metadata": 0,
    "G1.row_group_policy": 1,
    "G1.scheme_test": 0,
    "G1.overwrite_check": 0,
    "G1.output_version": 0,
    "G1.geometry_stats": 0,
    "G1.edges": 0,
    "G1.column_fold": 0,
    "G1.footer_patch": 0,
    "G1.geometry_identity": 7,
    "G1.geo_compose": 0,
    "G1.staging": 0,
    "G1.crs": 0,
    "G2.exemptions": 5,
    "G3.pairs": 0,
    "G3.baseline": 0,
    "G3.pylint": 13,
    "G13.options": 12,
    "G13.bbox_parsers": 0,
    "G4.whitelist": 155,  # +1: ICEBERG_ZSTD_LEVEL, public constant with no in-module reader
    "G4.tests_whitelist": 80,
}


def load_exemptions(path: Path = EXEMPTIONS_FILE) -> dict:
    return tomllib.loads(path.read_text(encoding="utf-8"))


# Every entry must excuse exactly ``count`` hits (default 1), so a second copy in an already
# exempted function or file still fails.


@dataclass(frozen=True)
class Hit:
    path: str  # POSIX path from the scanned repo root
    lineno: int
    name: str  # the enclosing def's dotted name, "<module>", or the banned API
    line: str  # the source line, for line_pattern entries


def _entry_matches(entry: dict, hit: Hit) -> bool:
    if entry["path"] != hit.path:
        return False
    if "name" in entry and entry["name"] != hit.name:
        return False
    if "line_pattern" in entry and not re.search(entry["line_pattern"], hit.line):
        return False
    return True


def reconcile(hits: list[Hit], entries: list[dict]) -> tuple[list[Hit], list[str]]:
    """Unexcused hits and entries whose exact integer count is off."""
    unexcused = [h for h in hits if not any(_entry_matches(e, h) for e in entries)]
    miscounted = []
    for entry in entries:
        matched = sum(_entry_matches(entry, h) for h in hits)
        want = entry.get("count", 1)
        if type(want) is not int or matched != want:
            miscounted.append(
                f"{entry['path']} {entry.get('name', '')} {entry.get('line_pattern', '')}: "
                f"entry says count={want}, matches {matched}"
            )
    return unexcused, miscounted


def _format(hits: list[Hit]) -> str:
    return "\n  ".join(f"{h.path}:{h.lineno} [{h.name}] {h.line.strip()}" for h in hits)


def _owns(path: str, owners: tuple[str, ...]) -> bool:
    return any(fnmatchcase(path, pattern) for pattern in owners)


def _docstring_nodes(tree: ast.Module) -> set[int]:
    """ids of string constants that are bare statements: docstrings and prose."""
    return {
        id(node.value)
        for node in walk(tree)
        if isinstance(node, ast.Expr)
        and isinstance(node.value, ast.Constant)
        and isinstance(node.value.value, str)
    }


def _scopes(tree: ast.Module, parents: dict[int, ast.AST]) -> dict[int, str]:
    """id(node) -> dotted name of the innermost enclosing def or class (a def maps to its own name).
    ``ast.Load()`` and other singletons are shared by every tree, so their parent may come later.
    """
    defs = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
    names: dict[int, str] = {}
    for node in walk(tree):
        if node is tree:
            continue
        up = parents[id(node)]
        prefix = "" if up is tree else names.get(id(up))
        if prefix is None:
            continue
        if not isinstance(up, defs) and prefix == "<module>":
            prefix = ""
        if isinstance(node, defs):
            names[id(node)] = f"{prefix}.{node.name}" if prefix else node.name
        else:
            names[id(node)] = prefix or "<module>"
    return names


_HTTP_STATUS = {member.name: member.value for member in HTTPStatus}


def _imports(tree: ast.Module) -> dict[str, str]:
    """Local name -> dotted origin per import: ``from json import loads as l`` -> ``json.loads``."""
    bound: dict[str, str] = {}
    for node in walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.asname:
                    bound[alias.asname] = alias.name
                else:
                    top = alias.name.split(".", 1)[0]
                    bound[top] = top
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            for alias in node.names:
                bound[alias.asname or alias.name] = f"{node.module}.{alias.name}"
    return bound


def _bindings(tree: ast.AST) -> dict[str, list[ast.AST]]:
    """Name -> every value assigned to it by ``NAME = value`` anywhere."""
    bound: dict[str, list[ast.AST]] = {}
    for node in walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    bound.setdefault(target.id, []).append(node.value)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value:
            bound.setdefault(node.target.id, []).append(node.value)
    return bound


@dataclass
class _Module:
    path: str
    tree: ast.Module
    lines: list[str]
    docstrings: set[int]
    scope: dict[int, str]
    #: id(node) -> parent, from the shared scan's one walk (tests/_guard_scan.py).
    parents: dict[int, ast.AST]

    def __post_init__(self) -> None:
        self.imports = _imports(self.tree)
        self.bindings = _bindings(self.tree)

    def local_bindings(self, node: ast.AST) -> dict[str, list[ast.AST]]:
        """The assignments of the function enclosing *node* (the module's at
        top level): a name's earlier value, without another function's ``raw``."""
        up = self.parents.get(id(node))
        while up is not None and not isinstance(up, (ast.FunctionDef, ast.AsyncFunctionDef)):
            up = self.parents.get(id(up))
        if up is None:
            return self.bindings
        cache = self.__dict__.setdefault("_local", {})
        if id(up) not in cache:
            cache[id(up)] = _bindings(up)
        return cache[id(up)]

    def of(self, types: tuple[type, ...]) -> list[ast.AST]:
        """The module's nodes of *types*, in walk order, kept per type tuple:
        an arm whose shapes are all of a few node types skips every other node."""
        cache = self.__dict__.setdefault("_of", {})
        if types not in cache:
            cache[types] = [n for n in walk(self.tree) if isinstance(n, types)]
        return cache[types]

    def hit(self, node: ast.AST, name: str | None = None) -> Hit:
        lineno = getattr(node, "lineno", 1)
        return Hit(self.path, lineno, name or self.scope[id(node)], self.lines[lineno - 1])

    def strings(self) -> Iterator[ast.Constant]:
        """String constants in code (f-string parts included), never prose."""
        for node in walk(self.tree):
            if (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and id(node) not in self.docstrings
            ):
                yield node

    def dotted(self, node: ast.AST) -> str | None:
        """``node``'s dotted origin through the module's imports:
        ``j.loads`` -> ``json.loads``, ``V`` -> ``duckdb.__version__``."""
        if isinstance(node, ast.Name):
            return self.imports.get(node.id, node.id)
        if isinstance(node, ast.Attribute):
            base = self.dotted(node.value)
            return f"{base}.{node.attr}" if base else None
        return None

    def calls(self, node: ast.AST, *targets: str) -> bool:
        return isinstance(node, ast.Call) and self.dotted(node.func) in targets

    def const(self, node: ast.AST | None, depth: int = 0) -> object:
        """A literal's value, via module names, simple arithmetic, ``chr(39)`` and ``HTTPStatus``.
        ``None`` when it cannot be known.
        """
        if node is None or depth > 4:
            return None
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
            inner = self.const(node.operand, depth + 1)
            if isinstance(inner, (int, float)) and not isinstance(inner, bool):
                return inner if isinstance(node.op, ast.UAdd) else -inner
            return None
        if isinstance(node, ast.Name):
            values = self.bindings.get(node.id, [])
            return self.const(values[0], depth + 1) if len(values) == 1 else None
        if isinstance(node, ast.Attribute):
            dotted = self.dotted(node) or ""
            if dotted.rsplit(".", 1)[0].endswith("HTTPStatus"):
                return _HTTP_STATUS.get(node.attr)
            return None
        if isinstance(node, ast.BinOp):
            left = self.const(node.left, depth + 1)
            right = self.const(node.right, depth + 1)
            try:
                if isinstance(node.op, ast.Add):
                    return left + right  # type: ignore[operator]
                if isinstance(node.op, ast.Mult):
                    return left * right  # type: ignore[operator]
            except TypeError:
                return None
            return None
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "chr":
            code = self.const(node.args[0], depth + 1) if node.args else None
            return chr(code) if isinstance(code, int) else None
        return None


def _identifier_tokens(node: ast.AST, skip: frozenset[int] = frozenset()) -> Iterator[str]:
    for sub in ast.walk(node):
        if id(sub) in skip:
            continue
        if isinstance(sub, ast.Name):
            yield from sub.id.lower().split("_")
        elif isinstance(sub, ast.Attribute):
            yield from sub.attr.lower().split("_")


def _mentions_geo(node: ast.AST) -> bool:
    """The ``geo`` key as constant (``b"geo"``, ``key = 'geo'``) or name token (``geo_bytes``).
    A callee's own name is not read: a call's result need not be the footer key.
    """
    for sub in ast.walk(node):
        if isinstance(sub, ast.Constant) and sub.value in ("geo", b"geo"):
            return True
        if isinstance(sub, ast.Constant) and isinstance(sub.value, str) and "'geo'" in sub.value:
            return True
    callees = frozenset(id(sub.func) for sub in ast.walk(node) if isinstance(sub, ast.Call))
    return "geo" in set(_identifier_tokens(node, callees))


def _geo_bound(m: _Module, node: ast.AST, depth: int = 2) -> bool:
    """*node* mentions the geo key, or a variable set from one up to *depth* assignments back."""
    if _mentions_geo(node):
        return True
    if depth == 0:
        return False
    local = m.local_bindings(node)
    return any(
        isinstance(sub, ast.Name)
        and any(_geo_bound(m, v, depth - 1) for v in local.get(sub.id, []))
        for sub in ast.walk(node)
    )


def _find_geo_parse(m: _Module) -> Iterator[Hit]:
    """``json.loads`` of the ``geo`` key outside ``core/geo_metadata.py``, however imported.
    Call the owner's ``read_raw_geo`` or ``sanitized_carried_geo`` instead.
    """
    for node in walk(m.tree):
        if m.calls(node, "json.loads") and any(_geo_bound(m, a) for a in node.args):
            yield m.hit(node)


_MEMORY_SETTING = re.compile(r"(?i)\b(?:SET|PRAGMA)\s+(?:GLOBAL\s+)?(?:memory_limit|max_memory)\b")
_MEMORY_KEYS = {"memory_limit", "max_memory"}


def _find_set_memory_limit(m: _Module) -> Iterator[Hit]:
    """DuckDB's memory ceiling set outside memory_limits / duckdb_utils.
    Seen: ``SET``/``PRAGMA`` ``memory_limit`` or ``max_memory``, or a ``memory_limit`` config key.
    """
    for node in m.strings():
        if _MEMORY_SETTING.search(node.value):
            yield m.hit(node)
    for node in walk(m.tree):
        if (
            isinstance(node, ast.keyword)
            and node.arg == "config"
            and isinstance(node.value, ast.Dict)
            and any(m.const(k) in _MEMORY_KEYS for k in node.value.keys)
        ):
            yield m.hit(node.value)


def _find_sql_escape(m: _Module) -> Iterator[Hit]:
    """A quote doubled by hand outside duckdb_utils: ``.replace("'", "''")``, however spelled.
    Use ``quote_identifier``, ``sql_literal`` or ``sql_path``; escaping is not idempotent.
    """
    escapes = {("'", "''"), ('"', '""')}
    for node in walk(m.tree):
        if not (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "replace"
            and len(node.args) >= 2
        ):
            continue
        old, new = (m.const(a) for a in node.args[-2:])
        if (old, new) in escapes:
            yield m.hit(node)


def _find_sql_escape_hand_quote(m: _Module) -> Iterator[Hit]:
    """``_escape_sql_string`` used outside duckdb_utils, or a slice like ``sql_path(p)[1:-1]``.
    Use ``sql_literal`` or ``sql_path``, which add the quotes and handle NUL bytes.
    """
    name = "_escape_sql_string"
    for node in walk(m.tree):
        if isinstance(node, ast.ImportFrom) and any(a.name == name for a in node.names):
            yield m.hit(node)
        elif isinstance(node, ast.Attribute) and node.attr == name:
            yield m.hit(node)
        elif isinstance(node, ast.Subscript) and _calls_a_literal_builder(node.value):
            yield m.hit(node)


#: The owners whose result is a whole SQL literal, never to be cut into.
_LITERAL_BUILDERS = frozenset({"sql_literal", "sql_path"})


def _calls_a_literal_builder(node: ast.AST) -> bool:
    """``sql_path(...)`` / ``duckdb_utils.sql_literal(...)``: the call itself."""
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
    return name in _LITERAL_BUILDERS


def _find_cgroup(m: _Module) -> Iterator[Hit]:
    """A ``/sys/fs/cgroup`` path outside ``core/memory_limits.py``, its one reader."""
    for node in m.strings():
        if "/sys/fs/cgroup" in node.value:
            yield m.hit(node)


_PARQUET_METADATA_CALL = re.compile(r"(?i)\bparquet_metadata\s*\(")


def _find_parquet_metadata(m: _Module) -> Iterator[Hit]:
    """A ``parquet_metadata(...)`` table-function call outside ``core/duckdb_metadata.py``.
    Use the owner's ``_parquet_metadata_rows`` runner or its typed views.
    """
    for node in m.strings():
        if _PARQUET_METADATA_CALL.search(node.value):
            yield m.hit(node)


def _find_duckdb_version(m: _Module) -> Iterator[Hit]:
    """DuckDB's version outside ``core/duckdb_utils.py``; ask ``duckdb_capabilities()`` instead.
    Seen: ``duckdb.__version__`` under any alias, or ``importlib.metadata.version("duckdb")``.
    """
    for node in walk(m.tree):
        if isinstance(node, ast.ImportFrom) and node.module == "duckdb":
            if any(alias.name == "__version__" for alias in node.names):
                yield m.hit(node)
        elif isinstance(node, ast.Attribute) and node.attr == "__version__":
            if m.dotted(node) == "duckdb.__version__":
                yield m.hit(node)
        elif m.calls(node, "importlib.metadata.version", "importlib_metadata.version"):
            if node.args and m.const(node.args[0]) == "duckdb":
                yield m.hit(node)


# The HTTP retry policy (attempts, delay, timeout, statuses, Retry-After) is core/http_retry.py's.
# The arms below look for its shapes, because a name-based guard passes a renamed copy.

#: Owner entry points a caller may call but not wrap, partially apply, or hand
#: its own policy literals. Read from the owner too, so a new one counts.
_OWNER_HTTP_FUNCTIONS = {
    "make_request_with_retry",
    "run_with_retry",
    "get_shared_http_client",
    "reset_http_client",
    "parse_retry_after",
}
_HTTP_OWNER_PATH = "geoparquet_io/core/http_retry.py"
_HTTP_NAMES = {"httpx", "requests", "urllib", "urlopen", "aiohttp", "urllib3"}
_HTTP_VERBS = {"get", "post", "put", "patch", "delete", "head", "request", "send", "stream"}
_HTTP_RECEIVERS = {"client", "session", "http", "httpx", "requests", "con", "conn", "connection"}
#: Calls that open a network client: the owner's, or a DuckDB connection whose
#: remote read (httpfs) a loop retries.
_CLIENT_FACTORIES = {"get_shared_http_client", "_get_shared_http_client", "get_duckdb_connection"}
#: Name tokens that make a parameter, keyword or constant retry policy, such as
#: ``max_retries`` or ``backoff_factor``.
_RETRY_TOKENS = {"retries", "retry", "tries", "attempts", "backoff"}


def _is_retry_policy_name(name: str) -> bool:
    tokens = set(name.lower().strip("_").split("_"))
    return bool(tokens & _RETRY_TOKENS) and "after" not in tokens


def _owner_module(repo: Path) -> ast.Module | None:
    for root in (repo, REPO):
        owner = root / _HTTP_OWNER_PATH
        if owner.is_file():
            return parse(owner).tree
    return None


@functools.lru_cache(maxsize=8)
def _owner_surface(repo: Path) -> tuple[frozenset[str], frozenset[float]]:
    """The owner's public functions, and the values of its ``*TIMEOUT`` constants."""
    tree = _owner_module(repo)
    functions, timeouts = set(_OWNER_HTTP_FUNCTIONS), set()
    for node in tree.body if tree else []:
        if isinstance(node, ast.FunctionDef) and not node.name.startswith("_"):
            functions.add(node.name)
        elif (
            isinstance(node, ast.Assign)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, (int, float))
            and any(isinstance(t, ast.Name) and t.id.endswith("TIMEOUT") for t in node.targets)
        ):
            timeouts.add(float(node.value.value))
    return frozenset(functions), frozenset(timeouts)


def _owner_imports(m: _Module) -> dict[str, str]:
    """Local name -> owner name, for every ``from ...http_retry import X [as Y]``."""
    return {
        local: origin.rsplit(".", 1)[1]
        for local, origin in m.imports.items()
        if origin.rsplit(".", 1)[0].endswith("http_retry")
    }


def _defers_to_owner(m: _Module, default: ast.AST) -> bool:
    """``None``, a bool switch, or a constant imported from the owner
    (``DEFAULT_TIMEOUT``, ``http_retry.DEFAULT_MAX_RETRIES``): the owner still decides."""
    if isinstance(default, ast.Constant) and (
        default.value is None or isinstance(default.value, bool)
    ):
        return True
    if isinstance(default, ast.Name):
        return default.id in _owner_imports(m)
    if isinstance(default, ast.Attribute):
        return "retry" in set(_identifier_tokens(default.value))
    return False


def _names_a_request_budget(arg: ast.arg, default: ast.AST) -> bool:
    """``timeout=CARTO_REQUEST_TIMEOUT``: a caller's own named request budget is caller policy.
    ``retry_constants`` still flags that constant if it merely restates the owner's default.
    """
    if arg.arg != "timeout":
        return False
    name = default.id if isinstance(default, ast.Name) else getattr(default, "attr", "")
    return name.endswith("_TIMEOUT") and name != "DEFAULT_TIMEOUT"


def _is_sleep(node: ast.AST) -> bool:
    """``time.sleep(...)`` (or any ``<x>.sleep``), a bare ``sleep(...)``
    (``from time import sleep``) or ``<event>.wait(...)``: every way a retry waits."""
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    if isinstance(func, ast.Attribute):
        return func.attr in ("wait", "sleep")
    return isinstance(func, ast.Name) and func.id == "sleep"


def _call_name(call: ast.Call) -> str | None:
    func = call.func
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _does_http(scope: ast.AST, nodes: Iterable[ast.AST] | None = None) -> bool:
    """The code names an HTTP library, calls a verb on a client, opens one, or passes a URL.
    *nodes* is ``ast.walk(scope)``, when the caller already has it.
    """
    for sub in ast.walk(scope) if nodes is None else nodes:
        if isinstance(sub, ast.Name) and sub.id in _HTTP_NAMES:
            return True
        if isinstance(sub, ast.Attribute) and sub.attr in _HTTP_NAMES:
            return True
        if not isinstance(sub, ast.Call):
            continue
        if _call_name(sub) in _CLIENT_FACTORIES:
            return True
        func = sub.func
        if (
            isinstance(func, ast.Attribute)
            and func.attr in _HTTP_VERBS
            and _HTTP_RECEIVERS & set(_identifier_tokens(func.value))
        ):
            return True
        if any("url" in tok for arg in sub.args for tok in _identifier_tokens(arg)):
            return True
    return False


def _helpers(m: _Module, subtree: Callable[[ast.AST], list[ast.AST]]) -> tuple[set[str], set[str]]:
    """Module functions that wait, and module functions that make a request; calls count.
    *subtree* is ``list(ast.walk(node))``, remembered by the caller.
    """
    waits, requests = set(), set()
    for node in m.of((ast.FunctionDef, ast.AsyncFunctionDef)):
        nodes = subtree(node)
        if any(_is_sleep(c) for c in nodes):
            waits.add(node.name)
        if _does_http(node, nodes) or _calls_a_verb(node, nodes):
            requests.add(node.name)
    return waits, requests


def _calls_a_verb(node: ast.AST, nodes: Iterable[ast.AST] | None = None) -> bool:
    """An HTTP verb (``.get``, ``.post`` ...) on any receiver with a string first argument.
    Only valid beside a wait, because ``dict.get`` matches too.
    """
    return any(
        isinstance(c, ast.Call)
        and isinstance(c.func, ast.Attribute)
        and c.func.attr in _HTTP_VERBS
        and c.args
        and isinstance(c.args[0], (ast.Constant, ast.JoinedStr, ast.Name))
        for c in (ast.walk(node) if nodes is None else nodes)
    )


def _find_retry_loop(m: _Module) -> Iterator[Hit]:
    """A retry outside http_retry: a request plus a wait, in a loop or a function that calls itself.
    Use ``core/http_retry.py``'s ``make_request_with_retry`` or ``run_with_retry``.
    """
    walked: dict[int, list[ast.AST]] = {}

    def subtree(node: ast.AST) -> list[ast.AST]:
        """``ast.walk(node)``, once per node: each loop and function is asked
        about several times (helper, recursion, wait, request)."""
        if id(node) not in walked:
            walked[id(node)] = list(ast.walk(node))
        return walked[id(node)]

    waits, requests = _helpers(m, subtree)

    def waits_in(node: ast.AST) -> bool:
        return any(
            _is_sleep(c) or (isinstance(c, ast.Call) and _call_name(c) in waits)
            for c in subtree(node)
        )

    def requests_in(node: ast.AST) -> bool:
        nodes = subtree(node)
        return _does_http(node, nodes) or any(
            isinstance(c, ast.Call) and _call_name(c) in requests for c in nodes
        )

    flagged: set[int] = set()
    loops_and_functions = (ast.For, ast.While, ast.AsyncFor, ast.FunctionDef, ast.AsyncFunctionDef)
    for node in m.of(loops_and_functions):  # breadth-first: an outer loop before its inner ones
        if isinstance(node, (ast.For, ast.While, ast.AsyncFor)):
            up = m.parents.get(id(node))
            while up is not None and id(up) not in flagged:
                up = m.parents.get(id(up))
            if up is None and waits_in(node) and requests_in(node):
                flagged.add(id(node))
                yield m.hit(node)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            recursive = any(
                isinstance(c, ast.Call) and _call_name(c) == node.name for c in subtree(node)
            )
            if recursive and waits_in(node) and requests_in(node):
                yield m.hit(node)


def _find_retry_constants(m: _Module, repo: Path) -> Iterator[Hit]:
    """A retry constant outside ``http_retry.py``: ``MAX_RETRIES``, ``BACKOFF``, ``*_TIMEOUT``.
    A ``*_TIMEOUT`` counts only if it equals an owner default; its own value is a caller's budget.
    """
    _, owner_timeouts = _owner_surface(repo)
    for node in walk(m.tree):
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign):
            targets, value = [node.target], node.value
        else:
            continue
        scope = m.scope[id(node)]
        for target in targets:
            if not isinstance(target, ast.Name) or not target.id.lstrip("_").isupper():
                continue
            name = target.id
            label = name if scope == "<module>" else f"{scope}.{name}"
            number = m.const(value)
            if _is_retry_policy_name(name) or name == "DEFAULT_TIMEOUT":
                yield m.hit(node, label)
            elif name.endswith("_TIMEOUT") and number in owner_timeouts:
                yield m.hit(node, label)


def _is_retry_param(name: str) -> bool:
    return _is_retry_policy_name(name) or name == "timeout"


def _find_retry_param_defaults(m: _Module) -> Iterator[Hit]:
    """A default for a retry or ``timeout`` parameter outside http_retry; use ``None`` instead.
    Also allowed: a bool switch, the owner's constant, or a caller's named ``*_TIMEOUT``.
    """
    for node in walk(m.tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        args = node.args
        positional = [*args.posonlyargs, *args.args]
        pairs = list(
            zip(positional[len(positional) - len(args.defaults) :], args.defaults, strict=True)
        )
        pairs += [(a, d) for a, d in zip(args.kwonlyargs, args.kw_defaults, strict=True) if d]
        scope = m.scope[id(node)]
        for arg, default in pairs:
            if _is_retry_param(arg.arg) and not (
                _defers_to_owner(m, default) or _names_a_request_budget(arg, default)
            ):
                yield m.hit(arg, f"{scope}({arg.arg})")


def _is_retry_status(value: object) -> bool:
    return (
        isinstance(value, int)
        and not isinstance(value, bool)
        and (value in (408, 429) or 500 <= value <= 599)
    )


def _status_like(node: ast.AST) -> bool:
    return bool({"status", "code"} & set(_identifier_tokens(node)))


def _status_set(m: _Module, node: ast.AST) -> bool:
    """A set/tuple/list whose known members are all HTTP statuses, a retryable one among them.
    An unresolved member does not clear it; a lone 5xx above 504 in a tuple does not count.
    """
    known = [v for v in (m.const(e) for e in node.elts) if v is not None]
    if not known or not all(
        isinstance(v, int) and not isinstance(v, bool) and 100 <= v <= 599 for v in known
    ):
        return False
    retryable = {v for v in known if _is_retry_status(v)}
    if not retryable:
        return False
    named = any(
        isinstance(e, ast.Attribute)
        and (m.dotted(e) or "").rsplit(".", 1)[0].endswith("HTTPStatus")
        for e in node.elts
    )
    return named or len(set(known)) >= 2 or bool(retryable & {408, 429, 500, 501, 502, 503, 504})


def _find_retry_status_sets(m: _Module) -> Iterator[Hit]:
    """HTTP retry statuses outside http_retry: ``{408, 429}``, ``range(500, 600)``, ``s >= 500``.
    Comparisons with other 4xx codes (``== 401``) are error wording and pass.
    """
    for node in walk(m.tree):
        if isinstance(node, (ast.Set, ast.Tuple, ast.List)) and node.elts:
            if _status_set(m, node):
                yield m.hit(node)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "range" and len(node.args) >= 2:
                start, stop = (m.const(a) for a in node.args[:2])
                if (
                    isinstance(start, int)
                    and isinstance(stop, int)
                    and 400 <= start < stop <= 600
                    and any(_is_retry_status(v) for v in range(start, stop))
                ):
                    yield m.hit(node)
        elif isinstance(node, ast.Compare):
            operands = [node.left, *node.comparators]
            numbers = {v for v in (m.const(o) for o in operands) if isinstance(v, int)}
            floor_100 = any(
                isinstance(o, ast.BinOp)
                and isinstance(o.op, ast.FloorDiv)
                and m.const(o.right) == 100
                for o in operands
            )
            if numbers & {408, 429}:
                yield m.hit(node)
            elif 500 in numbers and numbers & {599, 600}:
                yield m.hit(node)
            elif floor_100 and 5 in numbers:
                yield m.hit(node)
            elif any(500 <= n <= 599 for n in numbers) and any(map(_status_like, operands)):
                yield m.hit(node)


def _find_retry_after(m: _Module) -> Iterator[Hit]:
    """The ``Retry-After`` header read, in any case, outside ``core/http_retry.py``.
    The owner parses both RFC 9110 forms and caps the wait: use ``parse_retry_after``.
    """
    inside: set[int] = set()
    for node in walk(m.tree):
        if isinstance(node, ast.BinOp) and id(node) not in inside:
            value = m.const(node)
            if isinstance(value, str) and "retry-after" in value.lower():
                inside.update(id(sub) for sub in ast.walk(node))
                yield m.hit(node)
    for node in m.strings():
        if id(node) not in inside and "retry-after" in node.value.lower():
            yield m.hit(node)


def _find_retry_wrappers(m: _Module, repo: Path) -> Iterator[Hit]:
    """A wrapper, lambda or ``functools.partial`` over an owner entry point outside http_retry.
    Also a numeric retry keyword to any callee, or a literal ``timeout=`` to an owner function.
    """
    surface, _ = _owner_surface(repo)
    owner_functions = set(surface) | {
        local for local, name in _owner_imports(m).items() if name in surface
    }

    def calls_owner(node: ast.AST) -> bool:
        return any(
            isinstance(c, ast.Call) and _call_name(c) in owner_functions for c in ast.walk(node)
        )

    for node in walk(m.tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            body = [
                s
                for s in node.body
                if not (isinstance(s, ast.Expr) and id(s.value) in m.docstrings)
            ]
            if (
                0 < len(body) <= 3
                and not any(
                    isinstance(s, (ast.For, ast.While, ast.If, ast.Try, ast.With)) for s in body
                )
                and any(calls_owner(s) for s in body)
            ):
                yield m.hit(node, m.scope[id(node)] + ".<wrapper>")
        elif isinstance(node, ast.Lambda) and calls_owner(node.body):
            yield m.hit(node)
        elif isinstance(node, ast.Call) and _call_name(node) == "partial":
            target = node.args[0] if node.args else None
            if (isinstance(target, ast.Name) and target.id in owner_functions) or (
                isinstance(target, ast.Attribute) and target.attr in owner_functions
            ):
                yield m.hit(node)
        elif isinstance(node, ast.Call):
            # Retry counts and delays as literals at any call; a literal timeout
            # only at an owner call (subprocess and DuckDB take their own).
            owner_call = _call_name(node) in owner_functions

            def policy(kw: ast.keyword, owner_call: bool = owner_call) -> bool:
                value = m.const(kw.value)
                numeric = isinstance(value, (int, float)) and not isinstance(value, bool)
                if kw.arg and _is_retry_policy_name(kw.arg):
                    return numeric
                # A named *_TIMEOUT budget is the caller's; a literal is a copy.
                literal = isinstance(kw.value, (ast.Constant, ast.UnaryOp))
                return owner_call and kw.arg == "timeout" and numeric and literal

            if any(policy(kw) for kw in node.keywords):
                yield m.hit(node)


def _find_json_dumps(m: _Module) -> Iterator[Hit]:
    """``json.dumps``/``json.dump`` in ``cli/`` and ``core/``: use ``json_output.dumps_json``.
    Modules that serialize footer metadata are exempted per file with exact counts.
    """
    for node in walk(m.tree):
        if m.calls(node, "json.dumps", "json.dump"):
            yield m.hit(node)


#: The row-group count's owner: the default and every resolver live there.
_ROW_GROUP_OWNER = ("geoparquet_io/core/parquet_writer.py",)
_ROW_GROUP_NAME = re.compile(r"(?i)row_?group|batch_size")
_COPY_ROW_GROUP_LITERAL = re.compile(r"(?i)ROW_GROUP_SIZE[\s=]+\d+")
#: Row counts that have been some writer's default: gpio's, 50,000 and
#: 100,000 (two old gpio copies) and DuckDB's own 122,880.
_ROW_GROUP_DEFAULTS = (DEFAULT_ROW_GROUP_ROWS, 50_000, 100_000, 122_880)


def _row_group_default_literal(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Constant)
        and type(node.value) is int
        and node.value in _ROW_GROUP_DEFAULTS
    )


def _row_group_fallback(node: ast.AST) -> bool:
    """An int literal or a CONSTANT name: what ``rows or <this>`` falls back to."""
    if isinstance(node, ast.Constant):
        return type(node.value) is int
    name = node.id if isinstance(node, ast.Name) else getattr(node, "attr", "")
    return bool(name) and name.isupper()


def _names_row_groups(node: ast.AST) -> bool:
    if isinstance(node, ast.Name):
        return bool(_ROW_GROUP_NAME.search(node.id))
    if isinstance(node, ast.Attribute):
        return bool(_ROW_GROUP_NAME.search(node.attr))
    if isinstance(node, ast.Call):
        return _names_row_groups(node.func)
    return False


def _find_row_group_policy(m: _Module) -> Iterator[Hit]:
    """A row-group count decided outside ``parquet_writer``: call ``resolve_row_group_rows``.
    Seen: the default, ``ROW_GROUP_SIZE n``, ``row_group_size=<literal>``, ``x or <n>``.
    """
    strings = {id(node) for node in m.strings()}
    for node in walk(m.tree):
        if _row_group_policy_node(node, strings):
            yield m.hit(node)


def _row_group_policy_node(node: ast.AST, strings: set[int]) -> bool:
    if isinstance(node, ast.Constant):
        if type(node.value) is int:
            return node.value == DEFAULT_ROW_GROUP_ROWS
        return id(node) in strings and bool(_COPY_ROW_GROUP_LITERAL.search(node.value))
    if isinstance(node, ast.keyword):
        return node.arg == "row_group_size" and isinstance(node.value, ast.Constant)
    if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
        first, *rest = node.values
        return _names_row_groups(first) and any(_row_group_fallback(r) for r in rest)
    if isinstance(node, (ast.Assign, ast.AnnAssign)):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        return any(_names_row_groups(t) for t in targets) and _row_group_default_literal(node.value)
    return False


#: The output version's owners: the decision in ``parquet_writer``, the version
#: table (``GEOPARQUET_VERSIONS``) and the carried-block decoder in ``geo_metadata``.
_VERSION_OWNERS = ("geoparquet_io/core/parquet_writer.py", "geoparquet_io/core/geo_metadata.py")
#: Every spelling of a GeoParquet version a write can declare or be asked for.
_VERSION_SPELLINGS = frozenset(
    {"1.0", "1.1", "2.0", "1.1-geoarrow", "parquet-geo-only", "1.0.0", "1.1.0", "2.0.0"}
)
#: The write-path decoders of a carried ``geo`` block: a write reads its
#: input's version off one of these, and only the owner may.
_CARRIED_GEO_DECODERS = ("sanitized_carried_geo", "sanitized_carried_geo_of_file")


#: What an output version is called on a write path: the request, the answer.
_OUTPUT_VERSION_NAMES = frozenset({"geoparquet_version", "effective_version", "output_version"})
#: Keys that make a dict literal a ``geo`` block: composing one is T3e's arm
#: (``geo_metadata`` composes every block), not a version decision.
_GEO_BLOCK_KEYS = frozenset({"primary_column", "columns"})


def _names_an_output_version(node: ast.AST) -> bool:
    """``geoparquet_version``, ``self.effective_version``, or a ``resolve_*version*(...)`` call."""
    if isinstance(node, ast.Name):
        return node.id in _OUTPUT_VERSION_NAMES
    if isinstance(node, ast.Attribute):
        return node.attr in _OUTPUT_VERSION_NAMES
    if isinstance(node, ast.Call):
        func = node.func
        name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
        return fnmatchcase(name.lstrip("_"), "resolve_*version*")
    return False


def _in_geo_block_literal(m: _Module, node: ast.AST) -> bool:
    up = m.parents.get(id(node))
    while up is not None:
        if isinstance(up, ast.Dict) and any(
            isinstance(k, ast.Constant) and k.value in _GEO_BLOCK_KEYS for k in up.keys
        ):
            return True
        up = m.parents.get(id(up))
    return False


def _version_fallback(node: ast.AST) -> bool:
    """A version spelled out, or ``DEFAULT_GEOPARQUET_VERSION``: a second default."""
    if isinstance(node, ast.Constant):
        return node.value in _VERSION_SPELLINGS
    name = node.id if isinstance(node, ast.Name) else getattr(node, "attr", "")
    return name == "DEFAULT_GEOPARQUET_VERSION"


def _is_version_key(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and node.value == "version"


def _decodes_carried_geo(m: _Module, node: ast.AST) -> bool:
    """*node* is a write-path decoder call, or a name the enclosing function bound to one."""
    if isinstance(node, ast.Call):
        return (m.dotted(node.func) or "").rsplit(".", 1)[-1] in _CARRIED_GEO_DECODERS
    if isinstance(node, ast.Name):
        values = m.local_bindings(node).get(node.id, [])
        return any(_decodes_carried_geo(m, v) for v in values if not isinstance(v, ast.Name))
    return False


#: The spelled-out metadata versions a block declares.
_METADATA_VERSIONS = frozenset({"1.0.0", "1.1.0", "2.0.0"})
#: The writer's own version keys (``--geoparquet-version`` values). ``parquet-geo-only`` is left
#: out: on a geometry-free write it means "no ``geo`` key", not a version.
_SHORT_VERSIONS = _VERSION_SPELLINGS - _METADATA_VERSIONS - {"parquet-geo-only"}
#: Prefixes a declared version is sniffed with.
_VERSION_PREFIXES = frozenset({"1.", "2.", "1.0", "1.1", "2.0"})
#: Names a decoded ``geo`` block goes by.
_GEO_BLOCK_NAME = re.compile(r"(?i)geo|meta|block")


def _names_a_version(node: ast.AST) -> bool:
    """A name or attribute with ``version`` in it, a ``resolve_*version*()`` call,
    or ``x.get("<...version...>")``."""
    if _names_an_output_version(node):
        return True
    if isinstance(node, ast.Name):
        return "version" in node.id.lower()
    if isinstance(node, ast.Attribute):
        return "version" in node.attr.lower()
    if _is_get_call(node):
        key = node.args[0]
        return isinstance(key, ast.Constant) and "version" in str(key.value).lower()
    return False


def _names_a_geo_block(node: ast.AST) -> bool:
    return isinstance(node, ast.Name) and bool(_GEO_BLOCK_NAME.search(node.id))


def _is_get_call(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "get"
        and bool(node.args)
    )


def _is_short_version(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and node.value in _SHORT_VERSIONS


#: Every node type an output-version shape can flag; the walk visits only these.
_OUTPUT_VERSION_TYPES = (
    ast.BoolOp,
    ast.Subscript,
    ast.Call,
    ast.Assign,
    ast.AnnAssign,
    ast.arguments,
    ast.Compare,
    ast.Dict,
    ast.IfExp,
    ast.If,
)


def _find_output_version(m: _Module) -> Iterator[Hit]:
    """A version decided outside ``parquet_writer``: call ``resolve_output_geoparquet_version``.
    Reporting the *input's* version is allowed; read it with ``declared_version``.
    """
    for node in m.of(_OUTPUT_VERSION_TYPES):
        if _output_version_node(m, node) and not _in_geo_block_literal(m, node):
            yield m.hit(node)


def _output_version_node(m: _Module, node: ast.AST) -> bool:
    return any(shape(m, node) for shape in _OUTPUT_VERSION_SHAPES)


def _version_or_fallback(m: _Module, node: ast.AST) -> bool:
    """``geoparquet_version or "1.1"``, ``version or DEFAULT_GEOPARQUET_VERSION``,
    ``info.get("geo_version") or "1.0.0"``: a second default."""
    if not (isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or)):
        return False
    first, *rest = node.values
    return _names_a_version(first) and any(_version_fallback(r) for r in rest)


def _version_key_read(m: _Module, node: ast.AST) -> bool:
    """``block["version"]`` off a decoder or a geo-named block (a parameter
    included), and ``.get("version")`` off a write-path decoder."""
    if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load):
        return _is_version_key(node.slice) and (
            _decodes_carried_geo(m, node.value) or _names_a_geo_block(node.value)
        )
    if not (_is_get_call(node) and _is_version_key(node.args[0])):
        return False
    return _decodes_carried_geo(m, node.func.value)


def _version_get_default(m: _Module, node: ast.AST) -> bool:
    """``.get("version", "1.1.0")``, ``.get("metadata_version", "1.1.0")``,
    ``GEOPARQUET_VERSIONS.get(v, ...)``: a version an unknown key falls back to."""
    if not _is_get_call(node):
        return False
    receiver = node.func.value
    if (m.dotted(receiver) or "").rsplit(".", 1)[-1] == "GEOPARQUET_VERSIONS":
        return True
    key = node.args[0]
    keyed = isinstance(key, ast.Constant) and key.value in ("version", "metadata_version")
    return keyed and len(node.args) > 1 and _version_fallback(node.args[1])


def _version_literal_bound(m: _Module, node: ast.AST) -> bool:
    """A version spelled out as a decision: assigned to a version name, or the
    default of a ``*version*`` parameter."""
    if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        return any(_names_a_version(t) for t in targets) and _is_short_version(node.value)
    if isinstance(node, ast.arguments):
        positional = node.posonlyargs + node.args
        pairs = list(
            zip(positional[len(positional) - len(node.defaults) :], node.defaults, strict=True)
        )
        pairs += [
            (a, d) for a, d in zip(node.kwonlyargs, node.kw_defaults, strict=True) if d is not None
        ]
        return any("version" in a.arg.lower() and _is_short_version(d) for a, d in pairs)
    return False


def _version_literal_compared(m: _Module, node: ast.AST) -> bool:
    """``geo_version == "1.0.0"`` or ``geo_version.startswith("1.")``: the version map re-made.
    Only an operand named for GeoParquet counts; a bare ``version`` is another protocol's.
    """
    if isinstance(node, ast.Compare):
        sides = (node.left, *node.comparators)
        literal = any(isinstance(x, ast.Constant) and x.value in _METADATA_VERSIONS for x in sides)
        return literal and any(_names_a_geo_version(x) for x in sides)
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "startswith"
        and node.args
    ):
        arg = node.args[0]
        prefix = isinstance(arg, ast.Constant) and arg.value in _VERSION_PREFIXES
        return prefix and _names_a_geo_version(node.func.value)
    return False


def _names_a_geo_version(node: ast.AST) -> bool:
    if isinstance(node, ast.BoolOp):  # (geo_version or "").startswith(...)
        return _names_a_geo_version(node.values[0])
    if _is_get_call(node) or isinstance(node, ast.Subscript):  # info["geo_version"] == ...
        key = node.args[0] if isinstance(node, ast.Call) else node.slice
        name = str(key.value) if isinstance(key, ast.Constant) else ""
    else:
        name = node.id if isinstance(node, ast.Name) else getattr(node, "attr", "")
    return "version" in name.lower() and "geo" in name.lower()


#: ``detect_geoparquet_file_type``'s answers for a GeoParquet input.
_FILE_TYPES = frozenset({"geoparquet_v1", "geoparquet_v2", "parquet_geo_only"})


def _is_version_value(node: ast.AST | None) -> bool:
    return isinstance(node, ast.Constant) and node.value in _VERSION_SPELLINGS


def _tests_a_file_type(node: ast.AST) -> bool:
    """A comparison against a file-type literal (``==``, or ``in`` a literal tuple)."""
    if not isinstance(node, ast.Compare):
        return isinstance(node, ast.BoolOp) and any(_tests_a_file_type(v) for v in node.values)
    for side in (node.left, *node.comparators):
        items = side.elts if isinstance(side, (ast.Tuple, ast.List, ast.Set)) else [side]
        if any(isinstance(i, ast.Constant) and i.value in _FILE_TYPES for i in items):
            return True
    return False


def _file_type_version_map(m: _Module, node: ast.AST) -> bool:
    """``{"geoparquet_v2": "2.0", ...}`` or ``if ft == "geoparquet_v2": return "2.0"``:
    the file-type -> version map, which is the owner's ``_version_for_file_type``."""
    if isinstance(node, ast.Dict):
        keyed = any(isinstance(k, ast.Constant) and k.value in _FILE_TYPES for k in node.keys)
        return keyed and any(_is_version_value(v) for v in node.values)
    if isinstance(node, ast.IfExp):
        return _tests_a_file_type(node.test) and (
            _is_version_value(node.body) or _is_version_value(node.orelse)
        )
    if not (isinstance(node, ast.If) and _tests_a_file_type(node.test)):
        return False
    for stmt in node.body:
        if isinstance(stmt, (ast.Return, ast.Assign, ast.AnnAssign)) and _is_version_value(
            stmt.value
        ):
            return True
    return False


def _version_keyword_literal(m: _Module, node: ast.AST) -> bool:
    """``write(..., geoparquet_version="1.1")``: a version decided at the call site."""
    if not isinstance(node, ast.Call):
        return False
    return any(
        kw.arg is not None and "geoparquet_version" in kw.arg and _is_short_version(kw.value)
        for kw in node.keywords
    )


_OUTPUT_VERSION_SHAPES = (
    _file_type_version_map,
    _version_keyword_literal,
    _version_or_fallback,
    _version_key_read,
    _version_get_default,
    _version_literal_bound,
    _version_literal_compared,
)


#: ``in`` and ``not in``.
_MEMBERSHIP_OPS = (ast.In, ast.NotIn)  # codespell:ignore

#: A scheme prefix spelled out as a literal: ``"s3://"``, ``"https://"``.
_SCHEME_PREFIX = re.compile(r"^[a-z][a-z0-9+.-]*://$")


def _remote_scheme_names(repo: Path) -> frozenset[str]:
    """The keys of the owner's ``REMOTE_SCHEMES`` table, read from its source."""
    owner = repo / "geoparquet_io" / "core" / "remote.py"
    if not owner.is_file():
        from geoparquet_io.core.remote import REMOTE_SCHEMES

        return frozenset(REMOTE_SCHEMES)
    for node in walk(parse(owner).tree):
        if (
            isinstance(node, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "REMOTE_SCHEMES" for t in node.targets)
            and isinstance(node.value, ast.Dict)
        ):
            return frozenset(k.value for k in node.value.keys if isinstance(k, ast.Constant))
    return frozenset()


def _compares_to_a_scheme_name(node: ast.Compare, names: frozenset[str]) -> bool:
    """``x == "s3"`` / ``"gs" != x``: an equality test against one scheme name."""
    if not any(isinstance(op, (ast.Eq, ast.NotEq)) for op in node.ops):
        return False
    return any(
        isinstance(side, ast.Constant) and isinstance(side.value, str) and side.value in names
        for side in (node.left, *node.comparators)
    )


def _find_scheme_test(m: _Module, repo: Path) -> Iterator[Hit]:
    """A scheme test outside core/remote: ``"://" in p``, ``startswith("s3://")``, a scheme table.
    Call ``is_remote_url``, ``url_scheme`` or ``remote_family``; building or splitting a URL passes.
    """
    names = _remote_scheme_names(repo)
    for node in walk(m.tree):
        if isinstance(node, ast.Compare):
            literal = isinstance(node.left, ast.Constant) and node.left.value == "://"
            if literal and any(isinstance(op, _MEMBERSHIP_OPS) for op in node.ops):
                yield m.hit(node)
            elif _compares_to_a_scheme_name(node, names):
                yield m.hit(node)
        elif isinstance(node, ast.Dict) and node.keys:
            keys = [k.value if isinstance(k, ast.Constant) else None for k in node.keys]
            if all(isinstance(k, str) and k in names for k in keys):
                yield m.hit(node)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            in_fstring = isinstance(m.parents.get(id(node)), ast.JoinedStr)
            if _SCHEME_PREFIX.match(node.value) and id(node) not in m.docstrings and not in_fstring:
                yield m.hit(node)
        elif isinstance(node, (ast.Tuple, ast.List, ast.Set)) and len(node.elts) >= 2:
            values = [e.value if isinstance(e, ast.Constant) else None for e in node.elts]
            if all(isinstance(v, str) and v in names for v in values):
                yield m.hit(node)


#: The names a command's overwrite switch goes by.
_OVERWRITE_SWITCHES = {"overwrite", "force"}
#: Calls that ask whether a path exists.
_EXISTENCE_CALLS = {"exists", "isfile", "is_file", "lexists"}


def _find_overwrite_check(m: _Module) -> Iterator[Hit]:
    """An ``if`` outside ``core/file_utils.py`` that tests both existence and the overwrite switch.
    Call ``file_utils.handle_output_overwrite``, the one overwrite policy.
    """

    def switch(node: ast.AST) -> bool:
        return any(
            (isinstance(n, ast.Name) and n.id in _OVERWRITE_SWITCHES)
            or (isinstance(n, ast.Attribute) and n.attr in _OVERWRITE_SWITCHES)
            for n in ast.walk(node)
        )

    def existence(node: ast.AST) -> bool:
        return any(
            isinstance(n, ast.Call)
            and isinstance(n.func, (ast.Attribute, ast.Name))
            and (n.func.attr if isinstance(n.func, ast.Attribute) else n.func.id)
            in _EXISTENCE_CALLS
            for n in ast.walk(node)
        )

    for node in walk(m.tree):
        if isinstance(node, (ast.If, ast.IfExp)) and existence(node.test) and switch(node.test):
            yield m.hit(node)


#: The stats aggregates ``core/geo_metadata.py`` owns. Each string literal is read as a
#: template, an f-string's ``{...}`` parts as ``{}``.
_STATS_AGGREGATE = re.compile(
    r"(?is)\bST_Extent_Agg\b"
    r"|\b(?:min|max)\s*\(\s*ST_[XYZ](?:min|max)?\s*\("
    r"|\b(?:min|max)\s*\(\s*(?:\{\}|\"?\w+\"?)\.\"?[xyz](?:min|max)\"?\s*\)"
    r"|\bST_GeometryType\b.*\b(?:DISTINCT|GROUP\s+BY)\b"
    r"|\b(?:DISTINCT|GROUP\s+BY)\b.*\bST_GeometryType\b"
    r"|\b(?:list|array_agg)\s*\(\s*ST_GeometryType\b"
)

#: The bbox fields a Python-side fold reads off each row group / batch / file.
_BBOX_FIELDS = frozenset({"xmin", "ymin", "xmax", "ymax", "zmin", "zmax"})


def _reads_a_bbox_field(node: ast.AST) -> bool:
    """``b["xmin"]`` or ``b.xmin``: one bbox field of one element."""
    if isinstance(node, ast.Subscript):
        key = node.slice
        return isinstance(key, ast.Constant) and key.value in _BBOX_FIELDS
    return isinstance(node, ast.Attribute) and node.attr in _BBOX_FIELDS


def _is_python_stats_fold(node: ast.AST) -> bool:
    """``min(b["xmin"] for b in boxes)`` / ``max(s.ymax for s in stats)``, or
    ``pc.min_max(...)``: a fold of extents written in Python."""
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    if isinstance(func, ast.Attribute) and func.attr == "min_max":
        return True
    if not (isinstance(func, ast.Name) and func.id in ("min", "max") and len(node.args) == 1):
        return False
    arg = node.args[0]
    return isinstance(arg, (ast.GeneratorExp, ast.ListComp)) and _reads_a_bbox_field(arg.elt)


def _string_template(node: ast.AST) -> str | None:
    """A string literal's text, an f-string's interpolations spelled ``{}``."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(
            v.value if isinstance(v, ast.Constant) and isinstance(v.value, str) else "{}"
            for v in node.values
        )
    return None


def _find_geometry_stats(m: _Module) -> Iterator[Hit]:
    """A geometry-stats or bounds aggregate outside ``core/geo_metadata.py``, in SQL or Python.
    Use ``geometry_stats_of``, ``bounds_of`` ``geometry_types_of``; per-row ``ST_XMin(g)`` passes.
    """
    for node in walk(m.tree):
        if id(node) in m.docstrings or isinstance(m.parents.get(id(node)), ast.JoinedStr):
            continue
        template = _string_template(node)
        if template is not None and _STATS_AGGREGATE.search(template):
            yield m.hit(node)
        elif _is_python_stats_fold(node):
            yield m.hit(node)


#: The values of a GeoParquet ``edges`` field. Spelled out, not imported, so the arm still
#: works on a tree whose owner is broken.
_EDGE_NAMES = frozenset({"planar", "spherical", "vincenty", "thomas", "andoyer", "karney"})
_EDGES_KEY = "edges"
_KEY_METHODS = {"get", "pop", "setdefault"}


def _is_edges_key(node: ast.AST | None) -> bool:
    return isinstance(node, ast.Constant) and node.value == _EDGES_KEY


def _edges_key_access(node: ast.AST) -> bool:
    """``x["edges"]``, ``x.get("edges")`` / ``.pop`` / ``.setdefault``, or a
    comparison against the key (``"edges" in x``, ``k != "edges"``)."""
    if isinstance(node, ast.Subscript):
        return _is_edges_key(node.slice)
    if isinstance(node, ast.Call):
        return (
            isinstance(node.func, ast.Attribute)
            and node.func.attr in _KEY_METHODS
            and bool(node.args)
            and _is_edges_key(node.args[0])
        )
    if isinstance(node, ast.Compare):
        return any(_is_edges_key(n) for n in (node.left, *node.comparators))
    return False


#: The owner's constant names: a dict literal may name a field with one of
#: these (or ``None``) without deciding anything.
_EDGE_CONSTANTS = frozenset({"PLANAR", "SPHERICAL", "VINCENTY", "THOMAS", "ANDOYER", "KARNEY"})
#: Literal text of a Parquet GEOGRAPHY type's edges, built or parsed by hand.
_LOGICAL_TYPE_EDGES_TEXT = ("GEOGRAPHY(", "algorithm=")


def _computes_a_value(node: ast.AST | None) -> bool:
    """A dict value that is an expression, not a field-type table entry or a name."""
    if node is None or isinstance(node, (ast.Constant, ast.Tuple, ast.Lambda)):
        return False
    return not (isinstance(node, ast.Name) and node.id in _EDGE_CONSTANTS)


def _edges_key_written(node: ast.AST) -> bool:
    """``{"edges": e}`` (so ``d.update({"edges": e})`` too) and ``dict(edges=e)``:
    the key written past ``set_edges``'s spell-or-omit rule."""
    if isinstance(node, ast.Dict):
        return any(
            _is_edges_key(k) and _computes_a_value(v)
            for k, v in zip(node.keys, node.values, strict=True)
        )
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "dict":
        return any(kw.arg == _EDGES_KEY for kw in node.keywords)
    return False


def _names_edges(node: ast.AST) -> bool:
    name = node.id if isinstance(node, ast.Name) else getattr(node, "attr", "")
    return "edge" in name.lower() or "algorithm" in name.lower()


def _edge_type_access(node: ast.AST) -> bool:
    """``ga.EdgeType.SPHERICAL``, ``ga.EdgeType[e.upper()]``, ``t.edge_type``: the
    GeoArrow carrier, which the owner's reader and writer hold."""
    if isinstance(node, ast.Attribute):
        return node.attr == "edge_type" or _is_edge_type_enum(node.value)
    if isinstance(node, ast.Subscript):
        return _is_edge_type_enum(node.value)
    return False


def _is_edge_type_enum(node: ast.AST) -> bool:
    return (isinstance(node, ast.Attribute) and node.attr == "EdgeType") or (
        isinstance(node, ast.Name) and node.id == "EdgeType"
    )


def _is_case_fold_of_edges(node: ast.AST) -> bool:
    """``edges.lower()`` / ``.upper()`` / ``.casefold()`` of an edges value,
    compared or not: the owner's ``normalized_edges`` re-done."""
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in {"lower", "upper", "casefold"}
        and _names_edges(node.func.value)
    )


def _logical_type_edges_text(node: ast.AST) -> bool:
    """``f"GEOGRAPHY(OGC:CRS84, {alg})"``, ``f"algorithm={a}"``, an
    ``algorithm=(\\w+)`` pattern: a GEOGRAPHY type's edges built or parsed by hand."""
    if isinstance(node, ast.JoinedStr):
        text = "".join(v.value for v in node.values if isinstance(v, ast.Constant))
        return any(part in text for part in _LOGICAL_TYPE_EDGES_TEXT)
    return (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and "algorithm=(" in node.value
    )


def _is_edge_constant(node: ast.AST) -> bool:
    """``PLANAR`` or ``edges.PLANAR``: an owner constant, by either spelling."""
    name = node.id if isinstance(node, ast.Name) else getattr(node, "attr", None)
    return isinstance(node, (ast.Name, ast.Attribute)) and name in _EDGE_CONSTANTS


def _decides_with_edge_constant(node: ast.AST) -> bool:
    """``e == SPHERICAL``, ``e in (PLANAR, ...)``, ``e or PLANAR``: a decision re-made by constant.
    The owner's predicates are ``is_nonplanar``, ``is_geodesic`` and ``declared_edges``.
    """
    if isinstance(node, ast.Compare):
        operands = (node.left, *node.comparators)
        return any(
            _is_edge_constant(n)
            or (
                isinstance(n, (ast.Tuple, ast.List, ast.Set))
                and any(_is_edge_constant(e) for e in n.elts)
            )
            for n in operands
        )
    if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
        return any(_is_edge_constant(v) for v in node.values)
    return False


def _edge_type_import(node: ast.AST) -> bool:
    """``from geoarrow.pyarrow import EdgeType`` (``as ET`` or not): the carrier's
    enum under a name the attribute and subscript shapes cannot see."""
    return isinstance(node, ast.ImportFrom) and any(a.name == "EdgeType" for a in node.names)


def _logical_type_concat(node: ast.AST) -> bool:
    """``"GEOGRAPHY(" + alg`` / ``"algorithm=%s" % a``: the f-string shape by
    concatenation or ``%``."""
    if not (isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Add, ast.Mod))):
        return False
    return any(
        isinstance(n, ast.Constant)
        and isinstance(n.value, str)
        and any(part in n.value for part in _LOGICAL_TYPE_EDGES_TEXT)
        for n in (node.left, node.right)
    )


#: Where a planar ``ST_Centroid(`` is a cell key: those sites take the owner's
#: ``representative_point_sql``, which spells it for planar edges.
_CELL_KEY_DIRS = (
    "geoparquet_io/core/index_ops.py",
    "geoparquet_io/core/add/",
    "geoparquet_io/core/partition/",
    "geoparquet_io/core/process/aggregate/",
)


def _planar_cell_key(m: _Module, node: ast.AST) -> bool:
    """A string or f-string spelling ``ST_Centroid(`` in a cell-key module
    (an f-string once, not again by its parts; never prose)."""
    if not m.path.startswith(_CELL_KEY_DIRS):
        return False
    if isinstance(node, ast.JoinedStr):
        text = "".join(v.value for v in node.values if isinstance(v, ast.Constant))
    elif (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in m.docstrings
        and not isinstance(m.parents.get(id(node)), ast.JoinedStr)
    ):
        text = node.value
    else:
        return False
    return "ST_Centroid(" in text


#: Every node type an edges shape can flag; the walk visits only these.
_EDGES_TYPES = (
    ast.Subscript,
    ast.Call,
    ast.Compare,
    ast.Dict,
    ast.Attribute,
    ast.JoinedStr,
    ast.Constant,
    ast.BoolOp,
    ast.ImportFrom,
    ast.BinOp,
)


def _find_edges(m: _Module) -> Iterator[Hit]:
    """An ``edges`` value, key, compare or ``EdgeType`` outside ``core/edges.py``; ask the owner.
    A planar ``ST_Centroid(`` cell key also counts: use ``representative_point_sql``.
    """
    for node in m.strings():
        if node.value.lower() in _EDGE_NAMES:
            yield m.hit(node)
    for node in m.of(_EDGES_TYPES):
        if (
            _edges_key_access(node)
            or _edges_key_written(node)
            or _edge_type_access(node)
            or _logical_type_edges_text(node)
            or _decides_with_edge_constant(node)
            or _edge_type_import(node)
            or _logical_type_concat(node)
            or _is_case_fold_of_edges(node)
            or _planar_cell_key(m, node)
        ):
            yield m.hit(node)


#: The footer patch's mechanism and its two refusals (``core/parquet_footer.py``).
#: The owner's private patch and fallback, and the names they had before.
_FOOTER_PATCH_PRIVATE = frozenset(
    {"_patch_footer_file", "_fall_back", "patch_footer", "patch_footer_kv"}
)
_FOOTER_PATCH_REFUSALS = frozenset({"FooterPatchUnsupported", "FooterPatchRaced"})
_FOOTER_PATCH_OWNER_MODULE = "geoparquet_io.core.parquet_footer"


def _caught_names(handler: ast.ExceptHandler) -> Iterator[str]:
    if handler.type is None:
        return
    kinds = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    for kind in kinds:
        if isinstance(kind, ast.Name):
            yield kind.id
        elif isinstance(kind, ast.Attribute):
            yield kind.attr


def _calls_patch_or_rewrite(m: _Module, body: list[ast.stmt]) -> bool:
    return any(
        isinstance(sub, ast.Call)
        and (m.dotted(sub.func) or "").rsplit(".", 1)[-1] == "patch_or_rewrite"
        for stmt in body
        for sub in ast.walk(stmt)
    )


_BROAD_CATCHES = frozenset({"Exception", "BaseException"})


def _answers_the_refusal(handler: ast.ExceptHandler) -> bool:
    """A handler that catches the refusal's base, or anything broader, and does not re-raise."""
    caught = set(_caught_names(handler))
    if "GeoParquetError" in caught:
        return True
    broad = handler.type is None or bool(caught & _BROAD_CATCHES)
    reraises = any(
        isinstance(sub, ast.Raise) and sub.exc is None
        for stmt in handler.body
        for sub in ast.walk(stmt)
    )
    return broad and not reraises


def _find_footer_patch(m: _Module) -> Iterator[Hit]:
    """Patch-else-rewrite decided outside ``core/parquet_footer.py``: call ``patch_or_rewrite``.
    Seen: its private helpers, its refusals imported or caught, a direct ``rewrite_footer_kv(...)``.
    """
    for node in walk(m.tree):
        if isinstance(node, ast.ImportFrom) and node.module == _FOOTER_PATCH_OWNER_MODULE:
            for alias in node.names:
                if alias.name in _FOOTER_PATCH_PRIVATE | _FOOTER_PATCH_REFUSALS:
                    yield m.hit(node)
        elif isinstance(node, ast.Attribute) and node.attr in _FOOTER_PATCH_PRIVATE:
            yield m.hit(node)
        elif m.calls(node, "getattr") and len(node.args) >= 2:
            name = m.const(node.args[1])
            if name in _FOOTER_PATCH_PRIVATE | _FOOTER_PATCH_REFUSALS:
                yield m.hit(node)
        elif isinstance(node, ast.ExceptHandler):
            if any(name in _FOOTER_PATCH_REFUSALS for name in _caught_names(node)):
                yield m.hit(node)
        elif isinstance(node, ast.Try) and _calls_patch_or_rewrite(m, node.body):
            for handler in node.handlers:
                if _answers_the_refusal(handler):
                    yield m.hit(handler)
        elif (
            isinstance(node, ast.Call)
            and (m.dotted(node.func) or "").rsplit(".", 1)[-1] == "rewrite_footer_kv"
        ):
            yield m.hit(node)


#: A name that holds a geometry *column name*: ``geometry_column``, ``geom_col``,
#: ``geometry_col``... (not ``geometry_name``, an output name, nor ``bucket_point``).
_GEOM_COLUMN_NAME = re.compile(r"geom\w*col", re.IGNORECASE)
#: The WKB codec calls ``core/duckdb_utils.py`` spells once (``as_wkb_sql``,
#: ``geom_from_wkb_sql``) and ``core/geometry_detection.py`` builds reads from.
_WKB_CODEC_CALL = re.compile(r"(?i)\bST_(?:GeomFrom(?:HEX)?WKB|AsWKB)\s*\(")
_WKB_CODEC_OWNERS = ("geoparquet_io/core/duckdb_utils.py",)


def _is_geometry_literal(node: ast.AST | None) -> bool:
    return isinstance(node, ast.Constant) and node.value == "geometry"


def _names_a_geometry_column(node: ast.AST) -> bool:
    return isinstance(node, ast.Name) and bool(_GEOM_COLUMN_NAME.search(node.id))


def _own_returns(fn: ast.AST) -> Iterator[ast.Return]:
    """The ``return`` statements of *fn* itself, not of a def nested in it."""
    stack = list(ast.iter_child_nodes(fn))
    while stack:
        node = stack.pop()
        if isinstance(node, ast.Return):
            yield node
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            stack.extend(ast.iter_child_nodes(node))


def _fallback_returns(node: ast.AST) -> Iterator[ast.AST]:
    """``return "geometry"`` in a function with another return: a fallback."""
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return
    returns = list(_own_returns(node))
    if len(returns) > 1:
        yield from (r.value for r in returns if _is_geometry_literal(r.value))


def _literal_column_default(node: ast.AST) -> ast.AST | None:
    """The ``"geometry"`` literal *node* uses as a column-name default, if any."""
    if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
        return node.values[-1] if _is_geometry_literal(node.values[-1]) else None
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        if node.func.attr == "get" and len(node.args) >= 2 and _is_geometry_literal(node.args[1]):
            return node.args[1]
    if isinstance(node, ast.Assign) and _is_geometry_literal(node.value):
        if any(_names_a_geometry_column(t) for t in node.targets):
            return node.value
    if isinstance(node, ast.AnnAssign) and _is_geometry_literal(node.value):
        if _names_a_geometry_column(node.target):
            return node.value
    if isinstance(node, ast.Compare) and _names_a_geometry_column(node.left):
        if any(_is_geometry_literal(c) for c in node.comparators):
            return next(c for c in node.comparators if _is_geometry_literal(c))
    return None


#: Geometry column names in lower case. Two or more in one list/tuple/set literal is a second
#: ``geometry_detection.STANDARD_GEOMETRY_NAMES``; pass extras as ``extra_names=``.
_GEOMETRY_NAMES = frozenset(
    {"geometry", "geom", "the_geom", "wkb_geometry", "shape", "geo", "geography"}
)


def _geometry_names_list(node: ast.AST) -> bool:
    if not isinstance(node, (ast.List, ast.Tuple, ast.Set)):
        return False
    named = {e.value for e in node.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)}
    return len(named & _GEOMETRY_NAMES) >= 2


def _primary_literal(node: ast.AST) -> ast.AST | None:
    """``primary = "geometry"`` / ``primary_column: str = "geom"``: a primary
    column decided by a literal rather than by the resolver."""
    if isinstance(node, ast.Assign):
        targets, value = node.targets, node.value
    elif isinstance(node, ast.AnnAssign):
        targets, value = [node.target], node.value
    else:
        return None
    if not (isinstance(value, ast.Constant) and isinstance(value.value, str) and value.value):
        return None
    for target in targets:
        if isinstance(target, ast.Name) and "primary" in target.id.lower():
            return value
    return None


def _geometry_named_target(m: _Module, node: ast.AST) -> bool:
    """Whether *node* is assigned to, or passed as a keyword named for, a geometry column."""
    up = m.parents.get(id(node))
    if isinstance(up, ast.keyword):
        return bool(up.arg and _GEOM_COLUMN_NAME.search(up.arg))
    if isinstance(up, (ast.Assign, ast.AnnAssign)) and up.value is node:
        targets = up.targets if isinstance(up, ast.Assign) else [up.target]
        return any(
            _names_a_geometry_column(t) or (isinstance(t, ast.Name) and "primary" in t.id.lower())
            for t in targets
        )
    return False


def _is_str_constant(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and isinstance(node.value, str)


def _ifexp_literal(m: _Module, node: ast.AST) -> ast.AST | None:
    """``"geometry" if x else y``: a geometry name as one branch is a column chosen by literal.
    Two string branches count only in a geometry-named target; otherwise they word a message.
    """
    if not isinstance(node, ast.IfExp):
        return None
    branches = (node.body, node.orelse)
    literal = next(
        (b for b in branches if _is_str_constant(b) and b.value in _GEOMETRY_NAMES), None
    )
    if literal is None:
        return None
    if all(_is_str_constant(b) for b in branches) and not _geometry_named_target(m, node):
        return None
    return literal


#: An expression that holds geometry columns (``geo_columns``, ``geometry_cols``): taking its
#: first entry as *the* column is a hit.
_GEOM_COLUMNS_TEXT = re.compile(r"(?i)geo\w*_col")


def _first_column_pick(m: _Module, node: ast.AST) -> bool:
    """``next(iter(x))`` / ``x[0]`` taken as the geometry column, instead of the resolver's rule.
    The collection holds geometry columns, or the pick lands in a geometry-named target.
    """
    inner = None
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "next":
        arg = node.args[0] if node.args else None
        if isinstance(arg, ast.Call) and isinstance(arg.func, ast.Name) and arg.func.id == "iter":
            inner = arg.args[0] if arg.args else None
    elif isinstance(node, ast.Subscript):
        if isinstance(node.slice, ast.Constant) and node.slice.value == 0:
            inner = node.value
    if inner is None:
        return False
    return bool(_GEOM_COLUMNS_TEXT.search(ast.unparse(inner))) or _geometry_named_target(m, node)


def _primary_get(m: _Module, node: ast.AST) -> ast.AST | None:
    """``x.get("primary_column")`` outside the owner and decoder skips the "schema has it" rule.
    Legitimate reads are ``[[G1.geometry_identity]]`` entries.
    """
    if not (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "get"
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and node.args[0].value == "primary_column"
    ):
        return None
    return node


#: DuckDB type-name prefixes that decide a geometry read kind; the owner's
#: ``GeometryRead.for_type`` decides it, ``duckdb_utils`` names the GEOMETRY type.
_READ_KIND_TYPES = frozenset({"BLOB", "BINARY", "STRUCT", "GEOMETRY", "GEOGRAPHY", "VARCHAR"})


def _type_test(m: _Module, node: ast.AST) -> bool:
    """``startswith(("BLOB", "VARCHAR"))`` / ``"BLOB" in t``: a ``GeometryRead`` kind re-made.
    A prefix tuple that also names ``"MAP"`` or ``"UNION"`` is a general type classifier.
    """
    if not isinstance(node, (ast.Call, ast.Compare)):
        return False
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "startswith"
        and node.args
    ):
        arg = node.args[0]
        values = arg.elts if isinstance(arg, ast.Tuple) else [arg]
        named = [v.value for v in values if _is_str_constant(v)]
        return bool(named) and all(v in _READ_KIND_TYPES for v in named)
    if isinstance(node, ast.Compare) and any(isinstance(op, _MEMBERSHIP_OPS) for op in node.ops):
        return (
            _is_str_constant(node.left)
            and node.left.value in ("BLOB", "BINARY", "STRUCT")
            and not isinstance(node.comparators[0], (ast.List, ast.Tuple, ast.Set))
        )
    return False


def _positional_literal(node: ast.AST) -> ast.AST | None:
    """``bounds_of(src, "geometry")``: a column named by a positional literal.
    Not one: an exception's first argument, a mapping lookup's key, or a Click declaration.
    """
    if not isinstance(node, ast.Call):
        return None
    callee = (
        node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
    )
    if callee in _NOT_COLUMN_CALLS:
        return None
    if callee == "quote_identifier":
        # Quoting it as an identifier makes any geometry name a column name
        # (``quote_identifier("the_geom")``).
        return next(
            (a for a in node.args if _is_str_constant(a) and a.value in _GEOMETRY_NAMES), None
        )
    skip_first = callee.endswith(("Error", "Exception")) or callee in _MAPPING_LOOKUPS
    args = node.args[1:] if skip_first else node.args
    return next((a for a in args if _is_geometry_literal(a)), None)


_NOT_COLUMN_CALLS = frozenset({"option", "argument"})
_MAPPING_LOOKUPS = frozenset({"get", "pop", "setdefault"})


def _any_param_default(node: ast.AST) -> Iterator[ast.AST]:
    """``def f(base="geometry")``: the literal as any parameter's default."""
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return
    args = node.args
    yield from (d for d in (*args.defaults, *args.kw_defaults) if _is_geometry_literal(d))


_CASE_FOLDS = frozenset({"lower", "upper", "casefold"})
_GEO_SUBSTRINGS = frozenset({"geo", "geom", "geometry", "geog", "geography"})


def _substring_heuristic(node: ast.AST) -> bool:
    """``"geo" in name.lower()``: a column taken as geometry because its name
    contains a fragment (BigQuery's ``building_geom_wkb`` rule)."""
    if not (isinstance(node, ast.Compare) and len(node.ops) == 1):
        return False
    if not isinstance(node.ops[0], ast.In):
        return False
    left, right = node.left, node.comparators[0]
    return (
        isinstance(left, ast.Constant)
        and left.value in _GEO_SUBSTRINGS
        and isinstance(right, ast.Call)
        and isinstance(right.func, ast.Attribute)
        and right.func.attr in _CASE_FOLDS
    )


def _literal_column_kwarg(node: ast.AST) -> ast.AST | None:
    """``f(t, geometry_column="geometry")``: a built column named by a literal
    rather than ``geometry_detection.BUILT_GEOMETRY_COLUMN``."""
    if isinstance(node, ast.Call):
        for kw in node.keywords:
            if kw.arg and _GEOM_COLUMN_NAME.search(kw.arg) and _is_geometry_literal(kw.value):
                return kw.value
    return None


def _calls_named(fn: ast.AST, name: str) -> list[ast.Call]:
    return [
        c
        for c in ast.walk(fn)
        if isinstance(c, ast.Call)
        and (
            (isinstance(c.func, ast.Name) and c.func.id == name)
            or (isinstance(c.func, ast.Attribute) and c.func.attr == name)
        )
    ]


def _hand_rolled_read(m: _Module, fn: ast.AST) -> Iterator[ast.AST]:
    """A function that calls ``geom_from_wkb_sql`` after its own type test or into a view it builds.
    The owner's ``resolve_geometry_read`` / ``create_geometry_view`` answer that read.
    """
    if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return
    decodes = _calls_named(fn, "geom_from_wkb_sql")
    if not decodes:
        return
    for node in ast.walk(fn):
        if (
            isinstance(node, ast.Compare)
            and isinstance(node.left, ast.Constant)
            and node.left.value in ("BLOB", "BINARY")
            and any(isinstance(op, _MEMBERSHIP_OPS) for op in node.ops)
        ):
            yield node
            return
    for node in ast.walk(fn):
        if id(node) in m.docstrings:
            continue
        template = _string_template(node)
        if template is not None and re.search(r"(?i)\bCREATE\b.*\bVIEW\b", template):
            yield decodes[0]
            return


def _find_geometry_identity(m: _Module) -> Iterator[Hit]:
    """A literal geometry column name, first-column pick or WKB codec call outside the owners.
    Use ``primary_geometry_column`` / ``resolve_geometry_read``, or ``as_wkb_sql``.
    """
    seen: set[int] = set()
    for found in _geometry_identity_nodes(m):
        # One finding per line: two shapes of one expression are one copy.
        if found.lineno not in seen:
            seen.add(found.lineno)
            yield m.hit(found)


#: Every node type a geometry-identity shape can flag (each shape below answers
#: nothing for any other type), so the walk visits only these.
_GEOMETRY_IDENTITY_TYPES = (
    ast.FunctionDef,
    ast.AsyncFunctionDef,
    ast.BoolOp,
    ast.Call,
    ast.Assign,
    ast.AnnAssign,
    ast.Compare,
    ast.IfExp,
    ast.List,
    ast.Tuple,
    ast.Set,
    ast.Subscript,
    ast.Constant,
    ast.JoinedStr,
)


def _geometry_identity_nodes(m: _Module) -> Iterator[ast.AST]:
    """Every node one of the geometry-identity shapes flags (may repeat)."""
    wkb_owner = _owns(m.path, _WKB_CODEC_OWNERS)
    for node in m.of(_GEOMETRY_IDENTITY_TYPES):
        yield from (*_any_param_default(node), *_fallback_returns(node))
        for shaped in (
            _literal_column_default(node),
            _primary_literal(node),
            _ifexp_literal(m, node),
            _primary_get(m, node),
            _literal_column_kwarg(node),
            _positional_literal(node),
        ):
            if shaped is not None:
                yield shaped
        if _geometry_names_list(node) or _first_column_pick(m, node) or _substring_heuristic(node):
            yield node
        if wkb_owner:
            continue
        yield from _hand_rolled_read(m, node)
        if _type_test(m, node):
            yield node
        if id(node) in m.docstrings or isinstance(m.parents.get(id(node)), ast.JoinedStr):
            continue
        template = _string_template(node)
        if template is not None and _WKB_CODEC_CALL.search(template):
            yield node


_FOLD_METHODS = frozenset({"lower", "upper", "casefold"})
#: An identifier that says it holds a column name; a type, a colour or a collection
#: is not one.
_COLUMNISH = re.compile(r"(col|field)", re.IGNORECASE)
_NOT_COLUMNISH = re.compile(r"(type|colo|collect|collis|colon|encod)", re.IGNORECASE)
#: A loop over these hands its target a column name.
_COLUMN_SOURCE = re.compile(r"(col|field|schema|names)", re.IGNORECASE)
#: A bare name that is a column name when the function around it deals in columns.
_BARE_NAMES = frozenset({"name", "requested", "candidate", "base"})
#: ``schema.names`` / ``table.column_names``: the case-sensitive Arrow lists.
_ARROW_NAME_LISTS = frozenset({"names", "column_names"})
#: A parameter that carries a column name the user typed. Geometry names are
#: resolved by ``geometry_detection`` before they are tested, so they are not here.
_USER_COLUMN_NAME = re.compile(
    r"(column|column_name|requested\w*|include_\w+|exclude_\w+|bbox_column(_name)?)"
)
#: A list of column names the user supplied (``--include-cols``, ``--columns``).
_USER_LIST = re.compile(r"(requested\w*|include_\w+|exclude_\w+|column_list|bbox_column_names)")
#: A variable that holds a list of column names.
_COLUMN_COLLECTION = re.compile(
    r"(columns?|cols|names|schema|fields?|exclude|include)(_list)?$",
    re.IGNORECASE,
)
#: SQL that folds a column: ``lower(name)``, ``UPPER(column_name)``.
_SQL_FOLD = re.compile(r"\b(lower|upper)\(\s*\"?\w*(col|field|name)", re.IGNORECASE)


def _ident(node: ast.AST) -> str:
    """The last identifier of ``x``, ``a.x`` or ``a[i]`` (``a``): '' for anything else."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Subscript):
        return _ident(node.value)
    return ""


def _root(node: ast.AST) -> ast.AST:
    """The value a chain of calls, attributes and subscripts is made from:
    ``str(col).strip()`` and ``field.strip().split(" ")[0]`` both come from a name."""
    while True:
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Attribute):
                node = node.func.value
            elif node.args:
                node = node.args[0]
            else:
                return node
        elif isinstance(node, (ast.Attribute, ast.Subscript)):
            node = node.value
        else:
            return node


def _says_column(name: str) -> bool:
    return bool(_COLUMNISH.search(name)) and not _NOT_COLUMNISH.search(name)


def _column_targets(m: _Module) -> set[tuple[int, str]]:
    """``(loop id, target)`` for each ``for``/comprehension target that iterates columns."""
    found: set[tuple[int, str]] = set()
    for node in walk(m.tree):
        if isinstance(node, (ast.For, ast.comprehension)):
            source = ast.unparse(node.iter)
            if _COLUMN_SOURCE.search(source) and not _NOT_COLUMNISH.search(source):
                # ``for name, col_type in schema_rows`` hands the name first.
                target = node.target
                if isinstance(target, ast.Tuple) and target.elts:
                    target = target.elts[0]
                if isinstance(target, ast.Name):
                    found.add((id(node), target.id))
    return found


def _enclosing_loops(m: _Module, node: ast.AST) -> Iterator[ast.AST]:
    """The ``for`` statements and comprehension clauses *node* sits inside."""
    up = m.parents.get(id(node))
    while up is not None:
        if isinstance(up, ast.For):
            yield up
        yield from getattr(up, "generators", [])
        up = m.parents.get(id(up))


def _enclosing_function(m: _Module, node: ast.AST) -> ast.AST | None:
    up = m.parents.get(id(node))
    while up is not None and not isinstance(up, (ast.FunctionDef, ast.AsyncFunctionDef)):
        up = m.parents.get(id(up))
    return up


def _function_deals_in_columns(m: _Module, node: ast.AST) -> bool:
    """Whether the function around *node* names a column (a parameter or a local)."""
    func = _enclosing_function(m, node)
    if func is None:
        return False
    names = {n.id for n in ast.walk(func) if isinstance(n, ast.Name)}
    names |= {a.arg for a in ast.walk(func) if isinstance(a, ast.arg)}
    return any(_says_column(n) for n in names)


def _builds_suffix(value: ast.AST) -> bool:
    """``f"{base}_{n}"`` (any f-string joining two values), ``base + "_" + str(n)``
    and the right side of ``name += "_"``."""
    if isinstance(value, ast.JoinedStr):
        return sum(isinstance(v, ast.FormattedValue) for v in value.values) >= 2
    if isinstance(value, ast.BinOp) and isinstance(value.op, ast.Add):
        return any(
            isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value.startswith("_")
            for n in ast.walk(value)
        )
    return isinstance(value, ast.Constant) and isinstance(value.value, str) and value.value == "_"


def _suffix_loop(m: _Module, node: ast.AST) -> bool:
    """A loop that re-suffixes a name until a test says it is free.
    A ``while`` on the rebuilt name, or a ``for`` that returns or breaks on ``name not in taken``.
    """
    if not isinstance(node, (ast.While, ast.For)):
        return False
    inner = list(ast.walk(node))
    suffixed = {
        t.id
        for a in inner
        if isinstance(a, (ast.Assign, ast.AugAssign)) and _builds_suffix(a.value)
        for t in (a.targets if isinstance(a, ast.Assign) else [a.target])
        if isinstance(t, ast.Name)
    }
    if not suffixed:
        return False
    if isinstance(node, ast.While):
        return _mentions(node.test, suffixed)
    return any(
        isinstance(i, ast.If)
        and isinstance(i.test, ast.Compare)
        and any(isinstance(op, ast.NotIn) for op in i.test.ops)  # codespell:ignore
        and _mentions(i.test.left, suffixed)
        and any(isinstance(b, (ast.Return, ast.Break)) for b in i.body)
        for i in inner
    )


def _mentions(node: ast.AST, names: set[str]) -> bool:
    return any(isinstance(n, ast.Name) and n.id in names for n in ast.walk(node))


def _is_fold_call(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and _ident(node.func) == "fold"


def _fold_keyed(node: ast.AST) -> bool:
    """A lookup map keyed by ``fold(...)``: ``{fold(c): c ...}``, ``d[fold(c)] = c``,
    ``d.setdefault(fold(c), c)`` -- the owner's lookup, re-made."""
    if isinstance(node, ast.DictComp):
        return _is_fold_call(node.key)
    if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Store):
        return _is_fold_call(node.slice)
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "setdefault"
        and bool(node.args)
        and _is_fold_call(node.args[0])
    )


def _loop_source_matches(m: _Module, node: ast.AST, pattern: re.Pattern) -> bool:
    """Whether *node* is the target of a loop whose iterable's identifier matches *pattern*."""
    if not isinstance(node, ast.Name):
        return False
    for loop in _enclosing_loops(m, node):
        target = loop.target
        if isinstance(target, ast.Tuple) and target.elts:
            target = target.elts[0]
        if isinstance(target, ast.Name) and target.id == node.id:
            if pattern.search(_ident(_root(loop.iter)) or ast.unparse(loop.iter)):
                return True
    return False


def _is_parameter(m: _Module, node: ast.Name) -> bool:
    """Whether *node* names a parameter of its function (not a loop variable)."""
    func = _enclosing_function(m, node)
    if func is None or node.id not in {
        a.arg for a in ast.walk(func.args) if isinstance(a, ast.arg)
    }:
        return False
    return not any(
        isinstance(loop.target, ast.Name) and loop.target.id == node.id
        for loop in _enclosing_loops(m, node)
    )


def _iterates_column_source(m: _Module, node: ast.AST) -> bool:
    """Whether *node* is a loop target over columns: a telling name or a column collection."""
    if not isinstance(node, ast.Name):
        return False
    for loop in _enclosing_loops(m, node):
        target = loop.target
        if isinstance(target, ast.Tuple) and target.elts:
            target = target.elts[0]
        if not (isinstance(target, ast.Name) and target.id == node.id):
            continue
        source = loop.iter
        if isinstance(source, ast.Call) and isinstance(source.func, ast.Attribute):
            if source.func.attr in {"items", "keys", "values"}:
                source = source.func.value
        if _COLUMN_SOURCE.search(ast.unparse(loop.iter)) or _is_column_collection(source):
            return True
    return False


def _is_user_name(m: _Module, node: ast.AST, targets) -> bool:
    """A name the user typed: a parameter called like one, or the target of a
    loop over a list the user supplied. Resolved geometry names are not here."""
    if not isinstance(node, ast.Name):
        return False
    return (
        bool(_USER_COLUMN_NAME.fullmatch(node.id)) and _is_parameter(m, node)
    ) or _loop_source_matches(m, node, _USER_LIST)


def _is_user_list(node: ast.AST) -> bool:
    return isinstance(node, (ast.Name, ast.Attribute)) and bool(_USER_LIST.fullmatch(_ident(node)))


def _is_column_collection(node: ast.AST) -> bool:
    """``schema.names``, ``table.column_names``, ``existing_columns``,
    ``exclude_list``: a list of column names."""
    if isinstance(node, ast.Attribute) and node.attr in _ARROW_NAME_LISTS:
        return True
    return isinstance(node, (ast.Name, ast.Attribute)) and bool(
        _COLUMN_COLLECTION.search(_ident(node))
    )


def _name_read_receiver(node: ast.AST) -> ast.Name | None:
    """``col`` of ``col.get("name")`` / ``col["name"]``: whose name is read."""
    if isinstance(node, ast.Subscript):
        key, receiver = node.slice, node.value
    elif (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "get"
        and node.args
    ):
        key, receiver = node.args[0], node.func.value
    else:
        return None
    named = isinstance(key, ast.Constant) and key.value == "name"
    return receiver if named and isinstance(receiver, ast.Name) else None


#: A loop source that is a schema listing (``get_schema_info`` rows), the concept
#: ``parquet_schema`` owns; ``usable_columns`` and the like are resolved names.
_SCHEMA_LISTING = re.compile(r"schema", re.IGNORECASE)


def _is_schema_listing_source(m: _Module, source: ast.AST) -> bool:
    """A loop over a raw schema listing, such as ``get_schema_info(p)`` or a local from one.
    ``root_schema_*(...)`` is the owner's root-only walk, so it is not one.
    """
    calls = [n for n in ast.walk(source) if isinstance(n, ast.Call)]
    if any(_ident(c.func).startswith("root_schema_") for c in calls):
        return False
    if _SCHEMA_LISTING.search(ast.unparse(source)):
        return True
    func = _enclosing_function(m, source)
    if func is None:
        return False
    names = {n.id for n in ast.walk(source) if isinstance(n, ast.Name)}
    return any(
        isinstance(a, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id in names for t in a.targets)
        and _SCHEMA_LISTING.search(ast.unparse(a.value))
        and not any(
            _ident(c.func).startswith("root_schema_")
            for c in ast.walk(a.value)
            if isinstance(c, ast.Call)
        )
        for a in ast.walk(func)
    )


def _walks_schema_listing(m: _Module, receiver: ast.Name) -> bool:
    """Whether *receiver* is a target (a plain name or one of a tuple, as in
    ``for i, c in enumerate(schema_info)``) of a loop over a raw schema listing."""
    for loop in _enclosing_loops(m, receiver):
        target = loop.target
        elts = target.elts if isinstance(target, ast.Tuple) else [target]
        if any(isinstance(e, ast.Name) and e.id == receiver.id for e in elts):
            return _is_schema_listing_source(m, loop.iter)
    return False


def _schema_name_read(m: _Module, node: ast.AST) -> bool:
    """A name read off a row of a schema listing: ``col.get("name")`` where ``col``
    walks ``schema_info``, or a local that was assigned one."""
    receiver = _name_read_receiver(node)
    if receiver is not None:
        return _walks_schema_listing(m, receiver)
    if not isinstance(node, ast.Name):
        return False
    func = _enclosing_function(m, node)
    return func is not None and any(
        isinstance(a, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == node.id for t in a.targets)
        and _name_read_receiver(a.value) is not None
        and _walks_schema_listing(m, _name_read_receiver(a.value))
        for a in ast.walk(func)
    )


def _schema_listing_walk(m: _Module, node: ast.AST) -> bool:
    """A walk of the full schema listing that tests or keys a column by name.
    A nested field shadows it: use ``parquet_schema.root_schema_index`` / ``root_schema_columns``.
    """
    if isinstance(node, ast.DictComp):
        return _schema_name_read(m, node.key)
    if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Store):
        return _schema_name_read(m, node.slice)
    if not isinstance(node, ast.Compare):
        return False
    operands = [node.left, *node.comparators]
    walked = (ast.Eq, ast.NotEq, ast.In, ast.NotIn)  # codespell:ignore
    return any(
        isinstance(op, walked)
        and (
            (_schema_name_read(m, left) and isinstance(right, (ast.Name, ast.Attribute)))
            or (_schema_name_read(m, right) and isinstance(left, (ast.Name, ast.Attribute)))
        )
        for op, left, right in zip(node.ops, operands[:-1], operands[1:], strict=True)
    )


def _is_set_of_columns(node: ast.AST) -> bool:
    return (
        isinstance(node, ast.Call)
        and _ident(node.func) in {"set", "frozenset"}
        and len(node.args) == 1
        and _is_column_collection(node.args[0])
    )


def _is_set_of_user_columns(node: ast.AST) -> bool:
    return _is_set_of_columns(node) and _is_user_list(node.args[0])


def _exact_column_compare(m: _Module, node: ast.AST, targets) -> bool:
    """A case-sensitive test of a user's name against columns: ``col not in table.column_names``.
    A literal on the left is the code's own name, not the user's.
    """
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Sub):
        return (
            _is_set_of_columns(node.left)
            and _is_set_of_columns(node.right)
            and (_is_set_of_user_columns(node.left) or _is_set_of_user_columns(node.right))
        )
    if not isinstance(node, ast.Compare):
        return False
    operands = [node.left, *node.comparators]
    for op, left, right in zip(node.ops, operands[:-1], operands[1:], strict=True):
        if isinstance(op, (ast.In, ast.NotIn)):  # codespell:ignore
            if _is_user_name(m, left, targets) and _is_column_collection(right):
                return True
            # ``[c for c in schema_cols if c not in exclude_list]``: the user's list
            if _is_user_list(right) and _iterates_column_source(m, left):
                return True
    return False


def _str_method_fold(node: ast.AST) -> bool:
    """``str.lower(col)`` and ``map(str.lower, columns)``."""

    def is_str_fold(n: ast.AST) -> bool:
        return (
            isinstance(n, ast.Attribute)
            and n.attr in _FOLD_METHODS
            and isinstance(n.value, ast.Name)
            and n.value.id == "str"
        )

    if not isinstance(node, ast.Call):
        return False
    if is_str_fold(node.func):
        return bool(node.args) and _says_column(_ident(_root(node.args[0])))
    return (
        isinstance(node.func, ast.Name)
        and node.func.id == "map"
        and len(node.args) >= 2
        and is_str_fold(node.args[0])
        and bool(_COLUMN_SOURCE.search(ast.unparse(node.args[1])))
    )


def _ascii_fold_table(node: ast.AST) -> bool:
    """``str.maketrans(string.ascii_uppercase, string.ascii_lowercase)``: a fold table."""
    return (
        isinstance(node, ast.Call)
        and _ident(node.func) == "maketrans"
        and any(
            isinstance(n, ast.Attribute) and n.attr in {"ascii_uppercase", "ascii_lowercase"}
            for n in ast.walk(node)
        )
    )


def _names_a_type(chain: ast.AST) -> bool:
    """A chain that reads a ``"type"`` / ``"repetition_type"`` entry: a type string, not a name."""
    return any(
        isinstance(n, ast.Constant) and isinstance(n.value, str) and "type" in n.value
        for n in ast.walk(chain)
    )


def _fold_method_on_column(m: _Module, node: ast.AST, targets) -> bool:
    if not (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in _FOLD_METHODS
    ):
        return False
    root = _root(node.func.value)
    if _names_a_type(node.func.value):
        return False
    if _says_column(_ident(node.func.value)) or _says_column(_ident(root)):
        return True
    if not isinstance(root, ast.Name):
        return False
    if any((id(loop), root.id) in targets for loop in _enclosing_loops(m, node)):
        return True
    if _NOT_COLUMNISH.search(root.id):
        return False
    return root.id in _BARE_NAMES and _function_deals_in_columns(m, node)


@functools.lru_cache(maxsize=1)
def _schema_walk_owners() -> tuple[str, ...]:
    """``[G1.column_fold_walk_owners]`` of the one exemptions file: the modules that
    own the shape of the schema walk only; a fold or a suffix loop there is flagged."""
    table = load_exemptions().get("G1", {}).get("column_fold_walk_owners", {})
    return tuple(table.get("modules", ()))


#: Every node type a column-fold shape can flag; the walk visits only these.
_COLUMN_FOLD_TYPES = (
    ast.While,
    ast.For,
    ast.DictComp,
    ast.Subscript,
    ast.Call,
    ast.BinOp,
    ast.Compare,
    ast.Constant,
)


def _find_column_fold(m: _Module) -> Iterator[Hit]:
    """A column-name fold, suffixer, lookup map or exact match outside ``core/column_selection.py``.
    Use ``fold``, ``find_column``, ``matching_columns``, ``unique_name`` or ``root_schema_index``.
    """
    targets = _column_targets(m)
    walk_owner = _owns(m.path, _schema_walk_owners())
    for node in m.of(_COLUMN_FOLD_TYPES):
        if (
            _suffix_loop(m, node)
            or _fold_method_on_column(m, node, targets)
            or _str_method_fold(node)
            or _ascii_fold_table(node)
            or _fold_keyed(node)
            or _exact_column_compare(m, node, targets)
            or (not walk_owner and _schema_listing_walk(m, node))
        ):
            yield m.hit(node)
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in m.docstrings
            and _SQL_FOLD.search(node.value)
        ):
            yield m.hit(node)


def _dict_str_keys(node: ast.Dict) -> set[str]:
    return {k.value for k in node.keys if isinstance(k, ast.Constant) and isinstance(k.value, str)}


#: The keys that make a dict a ``geo`` block, not a report.
_BLOCK_KEYS = frozenset({"version", "columns", "primary_column"})
#: Methods that edit the dict they are called on.
_EDITING_METHODS = frozenset({"pop", "popitem", "update", "setdefault", "clear", "__setitem__"})


def _is_str(node: ast.AST, values) -> bool:
    return isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in values


def _traces_to_columns(node: ast.AST, aliases: set[str]) -> bool:
    """Whether ``node`` is a block's ``columns``, something inside it, or a local for either."""
    if isinstance(node, ast.Name):
        return node.id in aliases
    if isinstance(node, ast.BoolOp):
        return any(_traces_to_columns(v, aliases) for v in node.values)
    if isinstance(node, ast.Subscript):
        return _is_str(node.slice, {"columns"}) or _traces_to_columns(node.value, aliases)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        if node.func.attr in {"get", "setdefault"}:
            if node.args and _is_str(node.args[0], {"columns"}):
                return True
            return _traces_to_columns(node.func.value, aliases)
    return False


def _is_copy_call(node: ast.AST) -> bool:
    """``copy.deepcopy(x)``, ``copy.copy(x)``, ``deepcopy(x)``, ``dict(x)`` or ``x.copy()``."""
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    if isinstance(func, ast.Name):
        return func.id in {"deepcopy", "dict"} and len(node.args) == 1 and not node.keywords
    if isinstance(func, ast.Attribute):
        if func.attr == "deepcopy":
            return True
        return func.attr == "copy" and (
            not node.args or (isinstance(func.value, ast.Name) and func.value.id == "copy")
        )
    return False


def _scope_assignments(scope: ast.AST) -> list[ast.AST]:
    """The ``=``, annotated and ``:=`` assignments of ``scope``'s own code, in
    :func:`walk_scope` order; kept on the scope (each checker pass asks again)."""
    cached = getattr(scope, "_guard_assignments", None)
    if cached is None:
        cached = [
            node
            for node in walk_scope(scope)
            if isinstance(node, ast.Assign)
            or (isinstance(node, (ast.AnnAssign, ast.NamedExpr)) and node.value is not None)
        ]
        scope._guard_assignments = cached
    return cached


def _bound_names(scope: ast.AST, pred) -> set[str]:
    """Local names some assignment in ``scope`` binds to a value ``pred`` accepts."""
    names: set[str] = set()
    assignments = _scope_assignments(scope)
    for _ in range(3):  # a fixpoint over alias chains, order-blind on purpose
        before = len(names)
        for node in assignments:
            if isinstance(node, ast.Assign):
                if pred(node.value, names):
                    names |= {t.id for t in node.targets if isinstance(t, ast.Name)}
            elif pred(node.value, names) and isinstance(node.target, ast.Name):
                names.add(node.target.id)
        if len(names) == before:
            break  # a pass that binds nothing new: the next would not either
    return names


def _store_targets(node: ast.AST) -> list[ast.AST]:
    if isinstance(node, (ast.Assign, ast.Delete)):
        return list(node.targets)
    if isinstance(node, (ast.AugAssign, ast.AnnAssign)):
        return [node.target]
    return []


def _edits_by_store(node: ast.AST, aliases: set[str], copies: set[str]) -> bool:
    for target in _store_targets(node):
        if not isinstance(target, ast.Subscript):
            continue
        if _traces_to_columns(target.value, aliases):
            return True  # a store into columns or into a column entry
        if (
            isinstance(target.value, ast.Name)
            and target.value.id in copies
            and _is_str(target.slice, _BLOCK_KEYS)
        ):
            return True  # a copied block given a version/columns/primary
    return False


def _edits_by_call(node: ast.AST, aliases: set[str]) -> bool:
    if _call_name(node) in _ENTRY_KEY_SETTERS and node.args:
        return _traces_to_columns(node.args[0], aliases)  # a key owner's setter on an entry
    if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
        return False
    receiver, method = node.func.value, node.func.attr
    if method not in _EDITING_METHODS:
        return False
    if method != "setdefault" and _traces_to_columns(receiver, aliases):
        return True  # .pop/.update/... on columns or a column entry
    return method == "update" and bool(
        {k.arg for k in node.keywords} & _BLOCK_KEYS
        or any(isinstance(a, ast.Dict) and _dict_str_keys(a) & _BLOCK_KEYS for a in node.args)
    )  # a block .update(columns=...)


#: Calls whose result is a decoded (or sanitized) carried ``geo`` block.
_DECODING_CALLS = frozenset(
    {"sanitized_carried_geo", "sanitized_carried_geo_of_file", "parse_geo_metadata"}
)
#: Calls whose ``.block`` is a decoded ``geo`` block (the raw diagnostic decoders).
_RAW_DECODING_CALLS = frozenset({"read_raw_geo", "raw_geo_of_file"})
#: The keys a block's column entry holds.
_ENTRY_KEYS = frozenset(
    {"encoding", "geometry_types", "bbox", "crs", "edges", "orientation", "covering", "epoch"}
)
#: Key owners' setters, and the entry key each sets.
_ENTRY_KEY_SETTERS = {"set_edges": "edges", "apply_output_crs": "crs"}
#: Parameter names that are a block's column entry by convention.
_COLUMN_ENTRY_PARAMS = frozenset({"col_meta", "column_meta", "col_entry"})


def _names_geo_key(node: ast.AST) -> bool:
    """``x[b"geo"]``, ``x["geo"]``, ``x.get(b"geo")`` (or a name bound to one is not followed)."""
    key = None
    if isinstance(node, ast.Subscript):
        key = node.slice
    elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.args:
        key = node.args[0] if node.func.attr == "get" else None
    return isinstance(key, ast.Constant) and key.value in ("geo", b"geo")


def _call_name(node: ast.AST) -> str | None:
    if not isinstance(node, ast.Call):
        return None
    func = node.func
    return func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)


def _is_decoded_block(node: ast.AST) -> bool:
    """A block decoded from a ``geo`` key (``json.loads(md[b"geo"])``), sanitized from
    one, or a raw decoder's ``.block``."""
    if isinstance(node, ast.Attribute) and node.attr == "block":
        return _call_name(node.value) in _RAW_DECODING_CALLS
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
    if name in _DECODING_CALLS:
        return True
    return name == "loads" and bool(node.args) and _names_geo_key(node.args[0])


_BLOCK_NAME = re.compile(r"geo|block|carried")


def _is_comprehension_copy(node: ast.AST) -> bool:
    """``{k: v for k, v in geo.items()}``: a copy of a block, key by key.
    The receiver must be a decoded block or a name that says it is one (``geo``, ``block``).
    """
    if not isinstance(node, ast.DictComp) or len(node.generators) != 1:
        return False
    it = node.generators[0].iter
    if not (isinstance(it, ast.Call) and getattr(it.func, "attr", None) == "items"):
        return False
    receiver = it.func.value
    if isinstance(receiver, ast.Name):
        return bool(_BLOCK_NAME.search(receiver.id))
    return _is_decoded_block(receiver)


def _is_block_copy(node: ast.AST, _names) -> bool:
    return _is_copy_call(node) or _is_decoded_block(node) or _is_comprehension_copy(node)


def _loop_entry_names(scope: ast.AST, aliases: set[str]) -> set[str]:
    """Loop targets that are a block's column entries: ``for c in cols.values()``
    and the value of ``for name, c in cols.items()``."""
    names: set[str] = set()
    for node in walk_scope(scope):
        if not isinstance(node, (ast.For, ast.AsyncFor)) or not isinstance(node.iter, ast.Call):
            continue
        func = node.iter.func
        if not isinstance(func, ast.Attribute) or not _traces_to_columns(func.value, aliases):
            continue
        target = node.target
        if func.attr == "items" and isinstance(target, ast.Tuple) and len(target.elts) == 2:
            target = target.elts[1]
        if func.attr in {"values", "items"} and isinstance(target, ast.Name):
            names.add(target.id)
    return names


def _entry_params(scope: ast.AST) -> set[str]:
    if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return set()
    args = scope.args
    every = [*args.posonlyargs, *args.args, *args.kwonlyargs]
    return {a.arg for a in every if a.arg in _COLUMN_ENTRY_PARAMS}


def _params(scope: ast.AST) -> set[str]:
    if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return set()
    args = scope.args
    return {a.arg for a in [*args.posonlyargs, *args.args, *args.kwonlyargs]}


def _keyed_stores(scope: ast.AST) -> dict[str, list[tuple[str, ast.AST]]]:
    """Each local name's string-keyed subscript stores in ``scope``: ``x["k"] = v``."""
    found: dict[str, list[tuple[str, ast.AST]]] = {}
    for node in walk_scope(scope):
        for target in _store_targets(node):
            if (
                isinstance(target, ast.Subscript)
                and isinstance(target.value, ast.Name)
                and isinstance(target.slice, ast.Constant)
                and isinstance(target.slice.value, str)
            ):
                found.setdefault(target.value.id, []).append((target.slice.value, node))
    return found


def _restated_blocks(scope: ast.AST) -> Iterator[ast.AST]:
    """Stores that make a dict a block whatever its name.
    ``version`` beside ``columns``/``primary_column``, or a block or entry key on a parameter.
    """
    params = _params(scope)
    for name, stores in _keyed_stores(scope).items():
        keys = {k for k, _ in stores}
        restated = "version" in keys and bool(keys & {"columns", "primary_column"})
        for key, node in stores:
            if restated and key in _BLOCK_KEYS:
                yield node
            elif name in params and key in _BLOCK_KEYS | _ENTRY_KEYS:
                yield node


def _block_edits(tree: ast.AST) -> Iterator[ast.AST]:
    """The nodes that edit a ``geo`` block outside the composer, scope by scope."""
    scopes = [n for n in walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
    for scope in [tree, *scopes]:
        seed = _entry_params(scope)
        aliases = seed | _bound_names(
            scope, lambda v, names, seed=seed: _traces_to_columns(v, names | seed)
        )
        aliases |= _loop_entry_names(scope, aliases)
        copies = _bound_names(scope, _is_block_copy)
        # A primary/columns store identifies a neutral-name mapping as a block.
        block_names = {
            name
            for name, stores in _keyed_stores(scope).items()
            if any(key in {"primary_column", "columns"} for key, _ in stores)
        }
        copies |= (
            _bound_names(scope, lambda value, names: isinstance(value, ast.DictComp)) & block_names
        )
        yield from _restated_blocks(scope)
        for node in walk_scope(scope):
            if _edits_by_store(node, aliases, copies) or _edits_by_call(node, aliases):
                yield node
            elif isinstance(node, ast.Dict) and node.keys and node.keys[0] is None:
                if _dict_str_keys(node) & _BLOCK_KEYS:
                    yield node  # a carried block re-stated over a splat


def _entry_key_owners() -> dict[str, frozenset[str]]:
    """``[G1.geo_compose_entry_key_owners]``: the modules that own one key of a column entry.
    Read once per version of the exemptions file.
    """
    stat = EXEMPTIONS_FILE.stat()
    return _entry_key_owners_of(stat.st_mtime_ns, stat.st_size)


@functools.lru_cache(maxsize=4)
def _entry_key_owners_of(_mtime_ns: int, _size: int) -> dict[str, frozenset[str]]:
    table = load_exemptions().get("G1", {}).get("geo_compose_entry_key_owners", {})
    return {path: frozenset(keys) for path, keys in table.items()}


def _module_str_constant(m: _Module, name: str) -> str | None:
    for node in m.tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant):
            if any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
                return node.value.value if isinstance(node.value.value, str) else None
    return None


def _edited_key(m: _Module, node: ast.AST) -> str | None:
    """The column-entry key an edit node stores, deletes or pops, when it names one."""
    key = None
    targets = _store_targets(node)
    if len(targets) == 1 and isinstance(targets[0], ast.Subscript):
        key = targets[0].slice
    elif _call_name(node) in _ENTRY_KEY_SETTERS:
        return _ENTRY_KEY_SETTERS[_call_name(node)]
    elif isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "pop" and node.args:
        key = node.args[0]
    if isinstance(key, ast.Name):
        return _module_str_constant(m, key.id)
    return key.value if isinstance(key, ast.Constant) and isinstance(key.value, str) else None


def _find_geo_compose(m: _Module) -> Iterator[Hit]:
    """A ``geo`` block composed or edited outside ``geo_metadata.compose_geo_block``: call that.
    Owners of one entry key are ``[G1.geo_compose_entry_key_owners]`` in owner_exemptions.toml.
    """
    seen: set[int] = set()
    owned = _entry_key_owners().get(m.path, frozenset())
    for node in _block_edits(m.tree):
        if id(node) not in seen:
            seen.add(id(node))
            if _edited_key(m, node) not in owned:
                yield m.hit(node)
    for node in walk(m.tree):
        if id(node) in seen:
            continue
        if isinstance(node, ast.Dict):
            if {"version", "columns"} <= _dict_str_keys(node):
                yield m.hit(node)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if node.func.id == "dict" and {"version", "columns"} <= {k.arg for k in node.keywords}:
                yield m.hit(node)


_PUBLISH_MOVES = frozenset({"os.replace", "os.rename", "shutil.move"})
_PATH_JOINS = frozenset({"os.path.join", "pathlib.Path", "Path"})


def _builds_a_path(m: _Module, call: ast.AST) -> bool:
    """Whether *call*'s result is joined into a file name (``/``, ``+``,
    ``os.path.join``, an f-string), not used as a directory as it stands."""
    up = m.parents.get(id(call))
    # Follow an allocated directory through its bound name before a path join.
    targets = []
    if isinstance(up, ast.Assign):
        targets = [t.id for t in up.targets if isinstance(t, ast.Name)]
    elif isinstance(up, ast.withitem) and isinstance(up.optional_vars, ast.Name):
        targets = [up.optional_vars.id]
    if targets:
        scope = up
        while m.parents.get(id(scope)) is not None and not isinstance(
            scope, (ast.FunctionDef, ast.AsyncFunctionDef)
        ):
            scope = m.parents[id(scope)]
        return any(
            isinstance(n, ast.Name)
            and isinstance(n.ctx, ast.Load)
            and n.id in targets
            and (_builds_a_path(m, n) or _directory_parameter_builds_path(m, n))
            for n in ast.walk(scope)
        )
    if isinstance(up, ast.Attribute) and up.attr == "name":
        return _builds_a_path(m, up)
    while isinstance(up, ast.Call) and m.dotted(up.func) in _PATH_JOINS:
        if m.dotted(up.func) == "os.path.join":
            return True
        up = m.parents.get(id(up))
    if isinstance(up, ast.BinOp) and isinstance(up.op, (ast.Div, ast.Add)):
        return True
    # An f-string that starts with the directory is a path; one that mentions
    # it mid-sentence is a message.
    joined = m.parents.get(id(up)) if isinstance(up, ast.FormattedValue) else None
    return isinstance(joined, ast.JoinedStr) and joined.values[0] is up


def _directory_parameter_builds_path(m: _Module, name: ast.Name) -> bool:
    """Follow a directory passed to a local helper that joins its ``.name``."""
    call = m.parents.get(id(name))
    if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Name):
        return False
    for function in walk(m.tree):
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if function.name != call.func.id:
            continue
        parameters = [arg.arg for arg in function.args.posonlyargs + function.args.args]
        bound = {
            parameters[index]
            for index, arg in enumerate(call.args)
            if arg is name and index < len(parameters)
        }
        bound.update(k.arg for k in call.keywords if k.value is name and k.arg)
        if any(
            isinstance(node, ast.Attribute)
            and node.attr == "name"
            and isinstance(node.value, ast.Name)
            and node.value.id in bound
            and _builds_a_path(m, node)
            for node in ast.walk(function)
        ):
            return True
    return False


def _keeps_its_file(call: ast.Call) -> bool:
    return any(
        k.arg == "delete" and isinstance(k.value, ast.Constant) and k.value.value is False
        for k in call.keywords
    )


def _find_staging(m: _Module) -> Iterator[Hit]:
    """``os.replace``, ``shutil.move``, ``mkstemp`` or joined ``gettempdir()`` outside file_utils.
    Use its ``atomic_write``, ``scratch_file``, ``scratch_dir`` or ``scratch_path``.
    """
    for node in walk(m.tree):
        if not isinstance(node, ast.Call):
            continue
        name = m.dotted(node.func)
        if name in _PUBLISH_MOVES or name == "tempfile.mkstemp":
            yield m.hit(node)
        elif name == "tempfile.NamedTemporaryFile" and _keeps_its_file(node):
            yield m.hit(node)
        elif name in {
            "tempfile.gettempdir",
            "tempfile.mkdtemp",
            "tempfile.TemporaryDirectory",
        } and _builds_a_path(m, node):
            yield m.hit(node)


#: The pyproj names a CRS is built from.
_PYPROJ_CRS_CLASSES = {"pyproj.CRS", "pyproj.crs.CRS"}
#: Type words of a PROJJSON ``type`` member; reading one is deciding "geographic".
_CRS_TYPE_WORDS = {"geographiccrs", "projectedcrs"}


def _dotted(node: ast.AST) -> str | None:
    """``a.b.c`` for a Name/Attribute chain, else None."""
    parts: list[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return None
    parts.append(node.id)
    return ".".join(reversed(parts))


def _is_pyproj_crs(m: _Module, node: ast.AST) -> bool:
    """``CRS`` / ``C`` (``from pyproj import CRS as C``) / ``pyproj.CRS`` /
    ``pyproj.crs.CRS`` as an expression."""
    dotted = _dotted(node)
    if dotted is None:
        return False
    head, _, rest = dotted.partition(".")
    origin = m.imports.get(head)
    if origin is None:
        return False
    return (origin + ("." + rest if rest else "")) in _PYPROJ_CRS_CLASSES


def _find_crs(m: _Module) -> Iterator[Hit]:
    """A pyproj CRS built, compared, or asked ``.is_geographic`` outside ``core/crs_utils.py``.
    Use its ``is_geographic``, ``crs_equal``, ``projjson_for_label``, ``crs_of`` or ``load_crs``.
    """

    def crs_literal(node):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value.upper().startswith(("EPSG:", "OGC:CRS84"))
        if isinstance(node, ast.Dict):
            return any(
                isinstance(k, ast.Constant) and k.value in ("id", "$schema") for k in node.keys
            )
        if isinstance(node, (ast.Set, ast.Tuple, ast.List)):
            return any(crs_literal(v) for v in node.elts)
        return False

    def get_call(node, key=None):
        return (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "get"
            and node.args
            and (
                key is None
                or (isinstance(node.args[0], ast.Constant) and node.args[0].value == key)
            )
        )

    def columns(node):
        if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
            node = node.values[0]
        return (
            isinstance(node, ast.Subscript)
            and isinstance(node.slice, ast.Constant)
            and node.slice.value == "columns"
        ) or get_call(node, "columns")

    def direct_entry(node):
        if isinstance(node, ast.Subscript):
            return columns(node.value)
        return get_call(node) and columns(node.func.value)

    # Track explicit entry bindings within their own lexical scope. Iterating
    # columns/items for block validation or display is deliberately not this shape.
    def scope(node):
        while id(node) in m.parents:
            node = m.parents[id(node)]
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Module)):
                return node
        return m.tree

    bindings = {
        (scope(node), target.id)
        for node in walk(m.tree)
        if isinstance(node, ast.Assign) and direct_entry(node.value)
        for target in node.targets
        if isinstance(target, ast.Name)
    }

    def block_entry(node):
        return direct_entry(node) or (
            isinstance(node, ast.Name) and (scope(node), node.id) in bindings
        )

    for node in walk(m.tree):
        if isinstance(node, ast.Compare) and any(
            crs_literal(v) for v in [node.left, *node.comparators]
        ):
            yield m.hit(node)
        if (
            isinstance(node, ast.Subscript)
            and isinstance(node.ctx, ast.Load)
            and isinstance(node.slice, ast.Constant)
            and node.slice.value == "crs"
            and block_entry(node.value)
        ):
            yield m.hit(node)
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "get"
            and block_entry(node.func.value)
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and node.args[0].value == "crs"
        ):
            yield m.hit(node)
        if isinstance(node, ast.Call):
            func = node.func
            if _is_pyproj_crs(m, func):
                yield m.hit(node)
            elif (
                isinstance(func, ast.Attribute)
                and func.attr.startswith("from_")
                and _is_pyproj_crs(m, func.value)
            ):
                yield m.hit(node)
            elif (
                isinstance(func, ast.Attribute)
                and func.attr == "equals"
                and any(k.arg == "ignore_axis_order" for k in node.keywords)
            ):
                yield m.hit(node)
        elif isinstance(node, ast.Attribute) and node.attr in ("is_geographic", "is_projected"):
            yield m.hit(node)
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value.lower() in _CRS_TYPE_WORDS
            and id(node) not in m.docstrings
        ):
            yield m.hit(node)


@dataclass(frozen=True)
class Arm:
    finder: Callable[..., Iterator[Hit]]
    owners: tuple[str, ...]
    roots: tuple[str, ...] = ("geoparquet_io",)
    #: The finder also takes the scanned repo (to read the owner's surface).
    needs_repo: bool = False


_HTTP_OWNER = ("geoparquet_io/core/http_retry.py",)


#: G1's AST arms: what each looks for, which module owns it, where it looks.
#: The finder's docstring names the defect or regrowth it would have caught.
def _find_binary_mb(m):
    """Byte units belong to sizing, including binary byte thresholds."""
    for node in walk(m.tree):
        if isinstance(node, ast.BinOp) and (
            ast.unparse(node)
            in {
                "1024 * 1024",
                "1024 ** 2",
                "2 ** 20",
                "1 << 20",
            }
            or (
                isinstance(node.op, ast.Mult)
                and len(re.findall(r"\b1024\b", ast.unparse(node))) >= 2
            )
        ):
            yield m.hit(node)


def _find_raw_parquet_copy(m):
    """Parquet COPY writes must pass through the write facade."""
    for node in walk(m.tree):
        if isinstance(node, (ast.Constant, ast.JoinedStr)):
            if id(node) in m.docstrings:
                continue
            if isinstance(node, ast.Constant) and isinstance(
                m.parents.get(id(node)), ast.JoinedStr
            ):
                continue
            text = (
                node.value
                if isinstance(node, ast.Constant)
                else " ".join(n.value for n in node.values if isinstance(n, ast.Constant))
            )
            if isinstance(text, str) and re.search(
                r"\bCOPY\s+.+?\bTO\s+.+?\bFORMAT\s*(?:=\s*)?['\"]?PARQUET\b",
                text,
                re.I | re.S,
            ):
                yield m.hit(node)


ARMS = {
    "binary_mb": Arm(_find_binary_mb, ("geoparquet_io/core/sizing.py",)),
    "raw_parquet_copy": Arm(
        _find_raw_parquet_copy,
        (
            "geoparquet_io/core/parquet_writer.py",
            "geoparquet_io/core/write_funnels.py",
            "geoparquet_io/core/write_strategies/*",
        ),
    ),
    "geo_parse": Arm(_find_geo_parse, ("geoparquet_io/core/geo_metadata.py",)),
    "set_memory_limit": Arm(
        _find_set_memory_limit,
        ("geoparquet_io/core/memory_limits.py", "geoparquet_io/core/duckdb_utils.py"),
    ),
    "sql_escape": Arm(_find_sql_escape, ("geoparquet_io/core/duckdb_utils.py",)),
    "sql_escape_hand_quote": Arm(
        _find_sql_escape_hand_quote, ("geoparquet_io/core/duckdb_utils.py",)
    ),
    "cgroup": Arm(_find_cgroup, ("geoparquet_io/core/memory_limits.py",)),
    "duckdb_version": Arm(_find_duckdb_version, ("geoparquet_io/core/duckdb_utils.py",)),
    "parquet_metadata": Arm(_find_parquet_metadata, ("geoparquet_io/core/duckdb_metadata.py",)),
    "retry_loop": Arm(_find_retry_loop, _HTTP_OWNER),
    "retry_constants": Arm(_find_retry_constants, _HTTP_OWNER, needs_repo=True),
    "retry_param_defaults": Arm(_find_retry_param_defaults, _HTTP_OWNER),
    "retry_status_sets": Arm(_find_retry_status_sets, _HTTP_OWNER),
    "retry_after": Arm(_find_retry_after, _HTTP_OWNER),
    "retry_wrappers": Arm(_find_retry_wrappers, _HTTP_OWNER, needs_repo=True),
    "json_dumps": Arm(
        _find_json_dumps,
        ("geoparquet_io/core/json_output.py",),
        ("geoparquet_io/cli", "geoparquet_io/core"),
    ),
    "row_group_policy": Arm(_find_row_group_policy, _ROW_GROUP_OWNER),
    "scheme_test": Arm(_find_scheme_test, ("geoparquet_io/core/remote.py",), needs_repo=True),
    "overwrite_check": Arm(_find_overwrite_check, ("geoparquet_io/core/file_utils.py",)),
    "output_version": Arm(_find_output_version, _VERSION_OWNERS),
    "geometry_stats": Arm(_find_geometry_stats, ("geoparquet_io/core/geo_metadata.py",)),
    "edges": Arm(_find_edges, ("geoparquet_io/core/edges.py",)),
    "footer_patch": Arm(_find_footer_patch, ("geoparquet_io/core/parquet_footer.py",)),
    "column_fold": Arm(_find_column_fold, ("geoparquet_io/core/column_selection.py",)),
    "geometry_identity": Arm(
        _find_geometry_identity, ("geoparquet_io/core/geometry_detection.py",)
    ),
    "geo_compose": Arm(_find_geo_compose, ("geoparquet_io/core/geo_metadata.py",)),
    "staging": Arm(_find_staging, ("geoparquet_io/core/file_utils.py",)),
    "crs": Arm(_find_crs, ("geoparquet_io/core/crs_utils.py",)),
}


def _module(repo: Path, source: Path) -> _Module:
    """One module, built once per process from the shared scan's parse and walk:
    every arm, and every root tuple that includes it, reads the same object."""
    return _module_of(source.relative_to(repo).as_posix(), parse(source))


@functools.lru_cache(maxsize=4096)
def _module_of(relative: str, parsed: Source) -> _Module:
    return _Module(
        relative,
        parsed.tree,
        parsed.lines,
        _docstring_nodes(parsed.tree),
        _scopes(parsed.tree, parsed.parents),
        parsed.parents,
    )


def _modules(repo: Path, roots: tuple[str, ...]) -> tuple[_Module, ...]:
    """Every module under *roots* (each arm walks them all; each is parsed once)."""
    return tuple(
        _module(repo, source) for root in roots for source in sorted((repo / root).rglob("*.py"))
    )


def arm_hits(repo: Path, arm_name: str) -> list[Hit]:
    """Every hit of one arm under *repo*, owners excluded."""
    arm = ARMS[arm_name]
    return [
        hit
        for module in _modules(repo, arm.roots)
        if not _owns(module.path, arm.owners)
        for hit in (arm.finder(module, repo) if arm.needs_repo else arm.finder(module))
    ]


@pytest.mark.parametrize("arm_name", sorted(ARMS))
def test_g1_no_unexempted_call_outside_its_owner(arm_name):
    entries = load_exemptions().get("G1", {}).get(arm_name, [])
    unexcused, miscounted = reconcile(arm_hits(REPO, arm_name), entries)

    assert not unexcused, (
        f"G1 {arm_name}: these do what {ARMS[arm_name].owners[0]} owns. Call the "
        f"owner instead.\n  {_format(unexcused)}\n{ARMS[arm_name].finder.__doc__}"
    )
    assert not miscounted, (
        f"G1 {arm_name}: exemptions in scripts/owner_exemptions.toml no longer match "
        "the tree. Delete an entry whose copy is gone, and lower EXPECTED_COUNTS:\n  "
        + "\n  ".join(miscounted)
    )


#: Who owns each banned API. Mirrors [tool.ruff.lint.per-file-ignores], which the ruff run
#: below ignores so it can tell an owner from an exempted copy.
TID251_OWNERS = {
    "pyarrow.parquet.write_table": (
        "geoparquet_io/core/write_funnels.py",
        "geoparquet_io/core/parquet_writer.py",
        "geoparquet_io/core/parquet_footer.py",
        "geoparquet_io/core/write_strategies/*.py",
    ),
    "pyarrow.parquet.ParquetWriter": (
        "geoparquet_io/core/write_funnels.py",
        "geoparquet_io/core/parquet_writer.py",
        "geoparquet_io/core/parquet_footer.py",
        "geoparquet_io/core/write_strategies/*.py",
    ),
    "psutil": (
        "geoparquet_io/core/memory_limits.py",
        "geoparquet_io/core/benchmark.py",
        "geoparquet_io/core/benchmark_suite.py",
        "geoparquet_io/benchmarks/*.py",
    ),
    "os.sysconf": (
        "geoparquet_io/core/memory_limits.py",
        "geoparquet_io/core/benchmark.py",
        "geoparquet_io/core/benchmark_suite.py",
        "geoparquet_io/benchmarks/*.py",
    ),
    "requests": _HTTP_OWNER,
    "httpx": _HTTP_OWNER,
    "urllib.request": _HTTP_OWNER,
    "fsspec": ("geoparquet_io/core/remote.py",),
}

#: Paths outside the package, which G1 does not govern.
TID251_OUT_OF_SCOPE = {
    "tests/**",
    "scripts/**",
    "docs/**",
    "plugins/**",
    "examples/**",
    "conftest.py",
}

_BANNED = re.compile(r"^`(?P<api>[^`]+)` is banned")


def _pyproject() -> dict:
    return tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))


def tid251_hits(repo: Path, target: Path, config: Path = REPO / "pyproject.toml") -> list[Hit]:
    """TID251 findings under *target*, with every per-file ignore and noqa off."""
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ruff",
            "check",
            "--config",
            str(config),
            "--config",
            "lint.per-file-ignores = {}",
            "--select",
            "TID251",
            "--ignore-noqa",
            "--no-cache",
            "--output-format",
            "json",
            str(target),
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    assert result.returncode in (0, 1), result.stderr
    hits = []
    for finding in json.loads(result.stdout):
        path = Path(finding["filename"]).resolve()
        repo = repo.resolve()
        api = _BANNED.match(finding["message"])
        assert api, finding["message"]
        row = finding["location"]["row"]
        lines = path.read_text(encoding="utf-8").splitlines()
        hits.append(Hit(path.relative_to(repo).as_posix(), row, api["api"], lines[row - 1]))
    return hits


def _tid251_non_owner_hits(repo: Path) -> list[Hit]:
    return [
        h
        for h in tid251_hits(repo, repo / "geoparquet_io")
        if not _owns(h.path, TID251_OWNERS[h.name])
    ]


def test_g1_banned_imports_are_owned_or_exempted():
    entries = load_exemptions()["G1"]["tid251"]
    unexcused, miscounted = reconcile(_tid251_non_owner_hits(REPO), entries)

    assert not unexcused, (
        "G1 (TID251): a banned API used outside its owner. Call the owner "
        f"(see the banned-api message in pyproject.toml).\n  {_format(unexcused)}"
    )
    assert not miscounted, "G1 tid251 exemptions out of date:\n  " + "\n  ".join(miscounted)


def test_g1_ruff_per_file_ignores_mirror_the_owners_and_exemptions():
    """pyproject.toml is where ruff reads the exemptions; the toml is where they
    are explained. Neither may hold a TID251 ignore the other does not."""
    ignores = _pyproject()["tool"]["ruff"]["lint"]["per-file-ignores"]
    declared = {path for path, codes in ignores.items() if "TID251" in codes}
    owners = {p for paths in TID251_OWNERS.values() for p in paths}
    # An exempted copy inside a file an owner glob already covers (a benchmark
    # module, which owns psutil but not writes) needs no line of its own.
    exempted = {
        e["path"]
        for e in load_exemptions()["G1"]["tid251"]
        if not any(_owns(e["path"], (owner,)) for owner in owners)
    }

    assert declared == owners | exempted | TID251_OUT_OF_SCOPE, (
        f"only in pyproject: {sorted(declared - owners - exempted - TID251_OUT_OF_SCOPE)}; "
        f"missing from pyproject: {sorted((owners | exempted | TID251_OUT_OF_SCOPE) - declared)}"
    )


def test_g1_tid251_is_selected_and_bans_each_api():
    lint = _pyproject()["tool"]["ruff"]["lint"]
    assert "TID" in lint["select"]
    assert set(lint["flake8-tidy-imports"]["banned-api"]) == set(TID251_OWNERS)


def _run_owner_defs(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(CHECK_OWNER_DEFS), *args],
        capture_output=True,
        text=True,
        encoding="utf-8",
    )


def test_g2_the_tree_passes_the_owner_defs_check():
    result = _run_owner_defs("--repo", str(REPO))
    assert result.returncode == 0, result.stdout + result.stderr


def test_g2_every_exemption_has_a_reason_and_owners_exist():
    table = load_exemptions()["G2"]
    pending = set(table.get("pending_owners", {}))
    for owners in table["owners"].values():
        for owner in [owners] if isinstance(owners, str) else owners:
            assert (REPO / owner).is_file() or owner in pending, (
                f"G2 owner {owner} does not exist and is not in [G2.pending_owners]"
            )
    for path in pending:
        assert not (REPO / path).exists(), f"{path} exists now; drop it from [G2.pending_owners]"


def test_g2_hook_runs_the_owner_defs_script():
    hook = hook_entry("owner-only-defs")
    assert "scripts/check_owner_defs.py" in " ".join([hook["entry"], *hook.get("args", [])])
    assert not {"files", "exclude"} & set(hook), "a files/exclude key would narrow the guard"


def test_g2_the_schema_rule_it_replaced_is_still_in_the_table():
    """``def _(align|unify|reconcile)*schema`` stays banned outside arrow_types.py."""
    owners = load_exemptions()["G2"]["owners"]
    for glob in ("_align*schema", "_unify*schema", "_reconcile*schema"):
        assert owners[glob] == ["geoparquet_io/core/arrow_types.py"]


_WHITELIST_LINE = re.compile(
    r"^(?P<name>[\w.]+)\s+# unused [\w ]+ \((?P<path>[^:()]+):\d+\) -- (?P<tag>dynamic): \S.*$"
)
_WHITELISTS = ("whitelist", "tests_whitelist")


def _whitelist_lines(key: str) -> list[str]:
    whitelist = REPO / load_exemptions()["G4"][key]
    return [
        line
        for line in whitelist.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith((" ", '"', "#")) and "# unused" in line
    ]


def _whitelist_entries(key: str = "whitelist") -> list[tuple[str, str]]:
    return [
        (m["name"], m["path"])
        for line in _whitelist_lines(key)
        if (m := _WHITELIST_LINE.match(line))
    ]


def test_g4_vulture_runs_at_60_with_the_whitelist():
    """The package run is package-only: with tests/ on the path, a name only a
    test called counted as used."""
    vulture = _pyproject()["tool"]["vulture"]
    assert vulture["min_confidence"] == 60
    assert vulture["paths"] == ["geoparquet_io", load_exemptions()["G4"]["whitelist"]]


def test_linters_stay_out_of_the_corpus_submodule():
    """A run over a directory must not report or reformat the submodule's own code."""
    tool = _pyproject()["tool"]
    corpus = "tests/data/geoparquet-testing"
    assert corpus in tool["ruff"]["extend-exclude"]
    assert corpus in tool["vulture"]["exclude"]


def test_g4_the_tests_run_has_its_own_hook_and_whitelist():
    hook = hook_entry("vulture-tests")
    entry = hook["entry"]
    assert "tests" in entry.split()
    assert load_exemptions()["G4"]["tests_whitelist"] in entry
    assert "--min-confidence 60" in entry
    assert hook["stages"] == ["pre-commit", "pre-push"]


@pytest.mark.parametrize("key", _WHITELISTS)
def test_g4_every_whitelist_entry_is_tagged_dynamic(key):
    untagged = [line for line in _whitelist_lines(key) if not _WHITELIST_LINE.match(line)]
    assert not untagged, "tag each line '-- dynamic: <how it is used>':\n  " + "\n  ".join(untagged)


def _ast_identifiers(path: Path) -> set[str]:
    """Every identifier the module's AST binds or uses; comments and strings do not count."""
    found: set[str] = set()
    for node in walk(parse(path).tree):
        if isinstance(node, ast.Name):
            found.add(node.id)
        elif isinstance(node, ast.Attribute):
            found.add(node.attr)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            found.add(node.name)
        elif isinstance(node, ast.arg):
            found.add(node.arg)
        elif isinstance(node, ast.alias):
            found.add((node.asname or node.name).split(".")[0])
            found.add(node.name.rsplit(".", 1)[-1])
        elif isinstance(node, ast.keyword) and node.arg:
            found.add(node.arg)
    return found


def stale_whitelist_entries(repo: Path, entries: list[tuple[str, str]]) -> list[str]:
    """Entries whose name does not occur in its file's AST."""
    cache: dict[str, set[str]] = {}
    stale = []
    for name, path in entries:
        source = repo / path
        if path not in cache:
            cache[path] = _ast_identifiers(source) if source.exists() else set()
        if name.rsplit(".", 1)[-1] not in cache[path]:
            stale.append(f"{path}: {name}")
    return stale


@pytest.mark.parametrize("key", _WHITELISTS)
def test_g4_every_whitelist_entry_still_names_something(key):
    """A whitelist line whose name is gone from its file would hide a new finding of that name."""
    stale = stale_whitelist_entries(REPO, _whitelist_entries(key))
    assert not stale, "delete these lines from the vulture whitelist:\n  " + "\n  ".join(stale)


CHECK_DUPLICATES = REPO / "scripts" / "check_duplicates.py"
CHECK_PYLINT_DUPLICATES = REPO / "scripts" / "check_pylint_duplicates.py"


def _script(path: Path):
    """Import a scripts/ module by path (scripts/ is not a package)."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[path.stem] = module
    spec.loader.exec_module(module)
    return module


def _g3_baseline() -> list[str]:
    dups = _script(CHECK_DUPLICATES)
    return dups.read_baseline(REPO / load_exemptions()["G3"]["baseline"])


@functools.lru_cache(maxsize=1)
def _g3_pairs_on_the_tree() -> frozenset[str]:
    dups = _script(CHECK_DUPLICATES)
    return frozenset(p.key for p in dups.scan(dups.collect(REPO)))


def test_g3_the_tree_has_no_pair_outside_the_baseline():
    """A near-duplicate of an existing function (>= 8 statements, >= 0.90
    after renaming identifiers): call the existing function instead."""
    new = sorted(_g3_pairs_on_the_tree() - set(_g3_baseline()))
    assert not new, "new near-duplicate pairs:\n  " + "\n  ".join(new)


def test_g3_the_baseline_has_no_gone_pair():
    """The baseline only falls: a pair whose copy is gone leaves it
    (``check_duplicates.py --update``)."""
    gone = sorted(set(_g3_baseline()) - _g3_pairs_on_the_tree())
    assert not gone, "run scripts/check_duplicates.py --update:\n  " + "\n  ".join(gone)


def test_g3_every_baseline_pair_has_a_reason_and_only_those():
    pairs = load_exemptions()["G3"]["pairs"]
    reasons = {e["pair"]: e["reason"] for e in pairs}
    assert len(reasons) == len(pairs), "a pair is listed twice under [[G3.pairs]]"
    assert set(reasons) == set(_g3_baseline())
    assert all(r.strip() for r in reasons.values())
    assert len(set(_g3_baseline())) == len(_g3_baseline()), "a baseline line is repeated"


def test_g3_every_pylint_entry_has_a_reason():
    entries = load_exemptions()["G3"]["pylint"]
    assert all(e["reason"].strip() and "|" in e["block"] for e in entries)
    assert len({e["block"] for e in entries}) == len(entries)


def test_g3_hooks_run_both_layers():
    dups = hook_entry("check-duplicates")
    assert dups["entry"] == "uv run python scripts/check_duplicates.py"
    assert dups["types"] == ["python"] and dups["pass_filenames"] is False
    assert "stages" not in dups  # commit stage
    pylint = hook_entry("pylint-duplicates")
    assert pylint["entry"] == "uv run python scripts/check_pylint_duplicates.py"
    assert pylint["stages"] == ["pre-commit", "pre-push"]


def test_g3_pylint_runs_r0801_alone_at_8_lines():
    tool = _pyproject()["tool"]["pylint"]
    assert tool["main"] == {"disable": ["all"], "enable": ["R0801"]}
    assert tool["similarities"] == {
        "min-similarity-lines": 8,
        "ignore-comments": True,
        "ignore-docstrings": True,
        "ignore-imports": True,
    }
    assert any(
        dep.startswith("pylint") for dep in _pyproject()["project"]["optional-dependencies"]["dev"]
    )


def test_g3_the_lint_job_runs_the_pre_push_stage():
    """pylint-duplicates is a pre-push hook, so CI runs it only through this step."""
    workflow = (REPO / ".github" / "workflows" / "tests.yml").read_text(encoding="utf-8")
    assert "pre-commit run --all-files --hook-stage pre-push" in " ".join(workflow.split())


def _measured_counts() -> dict[str, int]:
    data = load_exemptions()
    counts = {f"G1.{arm}": len(data.get("G1", {}).get(arm, [])) for arm in ARMS}
    counts["G1.tid251"] = len(data["G1"]["tid251"])
    counts["G2.exemptions"] = len(data["G2"]["exemptions"])
    counts["G3.pairs"] = len(data["G3"]["pairs"])
    counts["G3.baseline"] = len(_g3_baseline())
    counts["G3.pylint"] = sum(e.get("count", 1) for e in data["G3"]["pylint"])
    counts["G13.options"] = len(data["G13"]["options"])
    counts["G13.bbox_parsers"] = len(data["G13"].get("bbox_parsers", []))
    counts["G4.whitelist"] = len(_whitelist_entries())
    counts["G4.tests_whitelist"] = len(_whitelist_entries("tests_whitelist"))
    return counts


def test_exemption_counts_are_pinned():
    """Each number moves only with a diff to this test that shows it."""
    assert _measured_counts() == EXPECTED_COUNTS


def _all_entries(data: dict) -> Iterator[tuple[str, dict]]:
    for check, table in data.items():
        for key, value in table.items():
            if isinstance(value, list) and value and isinstance(value[0], dict):
                for entry in value:
                    yield f"{check}.{key}", entry


def test_every_exemption_entry_names_a_path_and_a_reason():
    problems = []
    for where, entry in _all_entries(load_exemptions()):
        assert type(entry.get("count", 1)) is int, (where, entry)
        if where.startswith(("G3.", "G13.")):  # pairs/options, not paths: own tests
            continue
        if not str(entry.get("reason", "")).strip():
            problems.append(f"{where} {entry.get('path')}: no reason")
        if not (REPO / entry.get("path", "")).is_file():
            problems.append(f"{where} {entry.get('path')}: no such file")
        unknown = set(entry) - {"path", "name", "line_pattern", "count", "reason"}
        if unknown:
            problems.append(f"{where} {entry.get('path')}: unknown keys {sorted(unknown)}")
    assert not problems, "\n".join(problems)


def test_g4_whitelist_has_a_reason():
    assert load_exemptions()["G4"]["reason"].strip()


G1_PLANTS = {
    "binary_mb": "size = 1024 * 1024\n",
    "raw_parquet_copy": "con.execute(\"COPY (SELECT * FROM t) TO 'x' (FORMAT PARQUET)\")\n",
    "staging": ("import os\n\ndef publish(staged, final):\n    os.replace(staged, final)\n"),
    "geo_parse": 'import json\n\ndef read(md):\n    return json.loads(md[b"geo"])\n',
    "set_memory_limit": "def cap(con):\n    con.execute(\"SET memory_limit = '4GB'\")\n",
    "sql_escape": 'def esc(v):\n    return v.replace("\'", "\'\'")\n',
    "sql_escape_hand_quote": (
        "from geoparquet_io.core.duckdb_utils import _escape_sql_string\n\n"
        "def where(v):\n    return f\"name = '{_escape_sql_string(v)}'\"\n"
    ),
    "cgroup": 'CAP = "/sys/fs/cgroup/memory.max"\n',
    "duckdb_version": 'import duckdb\n\nNEW = duckdb.__version__.startswith("2")\n',
    "retry_loop": (
        "import time\nimport httpx\n\n"
        "def fetch(url):\n"
        "    for attempt in range(3):\n"
        "        try:\n"
        "            return httpx.get(url)\n"
        "        except httpx.HTTPError:\n"
        "            time.sleep(attempt)\n"
    ),
    "retry_constants": "DEFAULT_MAX_RETRIES = 5\n",
    "retry_param_defaults": "def fetch(url, max_retries=5):\n    return url\n",
    "retry_status_sets": "RETRYABLE = {429, 503}\n",
    "retry_after": 'def wait(resp):\n    return resp.headers.get("Retry-After")\n',
    "retry_wrappers": "def fetch(url):\n    return make_request_with_retry('GET', url)\n",
    "json_dumps": "import json\n\ndef show(d):\n    print(json.dumps(d))\n",
    "row_group_policy": "rows = row_group_rows or 50000\n",
    "parquet_metadata": (
        "def rows(con, path):\n"
        "    return con.execute(f\"SELECT * FROM parquet_metadata('{path}')\").fetchall()\n"
    ),
    "scheme_test": 'def remote(p):\n    return p.startswith("s3://")\n',
    "output_version": ('def version(md):\n    return sanitized_carried_geo(md).get("version")\n'),
    "edges": 'def spherical(col):\n    return col.get("edges") is not None\n',
    "column_fold": "def same(col, other):\n    return col.lower() == other.lower()\n",
    "footer_patch": (
        "from geoparquet_io.core import parquet_footer\n\n"
        "def add(path, rewrite):\n    try:\n        rewrite(path)\n"
        "    except parquet_footer.FooterPatchUnsupported:\n        rewrite(path)\n"
    ),
    "geo_compose": (
        'def block(g):\n    return {"version": "1.1.0", "primary_column": g, "columns": {g: {}}}\n'
    ),
    "overwrite_check": (
        "import os\n\ndef check(out, force):\n"
        "    if os.path.exists(out) and not force:\n        raise ValueError(out)\n"
    ),
    "geometry_identity": ('def column(geo):\n    return geo.get("primary_column") or "geometry"\n'),
    "geometry_stats": (
        "def bounds(con, q, g):\n"
        '    return con.execute(f"SELECT MIN(ST_XMin({g})), MAX(ST_XMax({g})) FROM ({q})")\n'
    ),
    "crs": (
        "def read(label):\n    from pyproj import CRS\n\n    return CRS.from_user_input(label)\n"
    ),
}

#: Near-misses each arm must not flag, so a planted hit is the pattern itself.
G1_CLEAN = {
    "binary_mb": "size = mb_to_bytes(64)\n",
    "raw_parquet_copy": "con.execute(\"COPY t TO 'x' (FORMAT CSV)\")\n",
    "staging": (
        "import tempfile\n\n"
        "def spill_dir():\n    return tempfile.gettempdir()\n\n"
        "def probe(d):\n"
        "    with tempfile.NamedTemporaryFile(dir=d):\n        pass\n\n"
        'def say():\n    return f"spills to {tempfile.gettempdir()}"\n'
    ),
    "geo_parse": "import json\n\ndef read(text):\n    return json.loads(text)\n",
    "set_memory_limit": '"""Never SET memory_limit here."""\n',
    "sql_escape": 'def esc(v):\n    return v.replace("a", "b")\n',
    "sql_escape_hand_quote": (
        "from geoparquet_io.core.duckdb_utils import sql_literal\n\n"
        'def where(v):\n    return f"name = {sql_literal(v)}"  # not _escape_sql_string\n'
    ),
    "cgroup": '"""Reads nothing under /sys/fs/cgroup."""\n',
    "duckdb_version": "import duckdb\n\nV = duckdb.connect\n",
    "retry_loop": (
        "import time\n\ndef wait(path):\n    for i in range(3):\n"
        "        if path.exists():\n            return\n        time.sleep(i)\n"
    ),
    "retry_constants": "DEFAULT_BATCH_SIZE = 5\n",
    "retry_param_defaults": "def fetch(url, max_retries):\n    return url\n",
    "retry_status_sets": "SIZES = (1000, 500, 100)\nTILE = (512, 512)\n",
    "retry_after": '"""Honours Retry-After through http_retry."""\n',
    "retry_wrappers": (
        "def f(a):\n    if not a:\n        return None\n    rows = run_with_retry(a)\n"
        "    log(rows)\n    return [r for r in rows if r]\n"
    ),
    "json_dumps": "from geoparquet_io.core.json_output import dumps_json\n",
    "row_group_policy": "rows = resolve_row_group_rows(row_group_rows, row_group_size_mb)\n",
    "parquet_metadata": (
        '"""Reads parquet_metadata() through the owner."""\n'
        "from geoparquet_io.core.duckdb_metadata import get_row_group_sizes\n"
    ),
    "scheme_test": (
        'def url(bucket, path):\n    scheme, _, rest = path.partition("://")\n'
        '    return f"s3://{bucket}/{rest}"\n'
    ),
    "output_version": ('def version(path):\n    return read_raw_geo(path).value.get("version")\n'),
    "column_fold": (
        "from geoparquet_io.core.column_selection import same_column\n\n"
        "def same(col, other):\n    return same_column(col, other)\n"
        "def kind(col_type):\n    return col_type.upper()\n"
        "def ext(path):\n    return path.suffix.lower()\n"
        "def label(name):\n    return name.lower()  # not said to be a column\n"
    ),
    "geo_compose": (
        "def report(geo):\n"
        '    return {"version": geo.get("version"), "primary_column": geo.get("primary_column")}\n'
    ),
    "edges": (
        "from geoparquet_io.core.edges import is_nonplanar, edges_of\n\n"
        'def spherical(col):\n    return is_nonplanar(edges_of(col))  # not "spherical"\n'
        'REPORT = {"edges": None, "note": "spherical edges"}\n'
    ),
    "footer_patch": (
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n\n"
        "def add(path, rewrite):\n"
        '    return patch_or_rewrite(path, {"k": "v"}, rewrite=rewrite)  # not patch_footer(\n'
    ),
    "overwrite_check": (
        "import os\n\ndef cleanup(tmp):\n    if os.path.exists(tmp):\n        os.remove(tmp)\n"
    ),
    "geometry_identity": (
        "from geoparquet_io.core.geometry_detection import primary_geometry_column\n\n"
        "def column(path):\n    return primary_geometry_column(path)\n"
    ),
    "geometry_stats": (
        "def bbox_column(g):\n"
        '    return f"STRUCT_PACK(xmin := ST_XMin({g}), ymax := ST_YMax({g})) AS bbox"\n'
    ),
    "crs": (
        "from pyproj import Transformer\n\n"
        "class CRS:\n    pass\n\n"
        "def move(a, b):\n    return Transformer.from_crs(a, b, always_xy=True), CRS()\n"
    ),
}


#: Shapes a name-based retry guard misses, each with the arm that must catch it.
RETRY_SHAPES = [
    ("retry_status_sets", "tuple", "RETRY = (429, 503)\n"),
    ("retry_status_sets", "list", "RETRY = [429, 503]\n"),
    ("retry_status_sets", "inline in", "def f(s):\n    return s in (429, 503)\n"),
    ("retry_status_sets", "range compare", "def f(s):\n    return 500 <= s < 600\n"),
    ("retry_status_sets", "== 429", "def f(s):\n    return s == 429\n"),
    ("retry_status_sets", "code >= 500", "def f(code):\n    return code >= 500\n"),
    ("retry_status_sets", "one-element set", "R = {429}\n"),
    ("retry_status_sets", "frozenset", "R = frozenset({429, 503})\n"),
    ("retry_after", "lowercase", "def g(r):\n    return r.headers.get('retry-after')\n"),
    ("retry_constants", "MAX_RETRIES", "MAX_RETRIES = 5\n"),
    ("retry_constants", "BACKOFF", "BACKOFF = 2.0\n"),
    ("retry_constants", "MAX_ATTEMPTS", "MAX_ATTEMPTS = 4\n"),
    ("retry_constants", "*_TIMEOUT at the owner default", "REQUEST_TIMEOUT = 60\n"),
    ("retry_constants", "annotated", "DEFAULT_RETRY_DELAY: float = 2.0\n"),
    ("retry_param_defaults", "name default", "_R = 5\n\ndef f(max_retries=_R):\n    pass\n"),
    ("retry_param_defaults", "retries=", "def f(retries=5):\n    pass\n"),
    ("retry_param_defaults", "attempts=", "def f(attempts=3):\n    pass\n"),
    ("retry_param_defaults", "backoff=", "def f(backoff=2.0):\n    pass\n"),
    ("retry_param_defaults", "timeout=", "def f(timeout=60.0):\n    pass\n"),
    (
        "retry_param_defaults",
        "a local DEFAULT_TIMEOUT",
        "DEFAULT_TIMEOUT = 30\n\ndef f(timeout=DEFAULT_TIMEOUT):\n    pass\n",
    ),
    ("retry_param_defaults", "a local retry name", "_N = 4\n\ndef f(retries=_N):\n    pass\n"),
    ("retry_param_defaults", "unary", "def f(max_retries=+3):\n    pass\n"),
    ("retry_param_defaults", "keyword-only", "def f(*, retry_delay=1.5):\n    pass\n"),
    (
        "retry_wrappers",
        "call literal",
        "def f(a):\n    return run_with_retry(a, max_retries=5, retry_delay=2.0)\n",
    ),
    (
        "retry_wrappers",
        "cast wrapper",
        "def w(url, timeout):\n"
        "    return cast('dict', make_request_with_retry('GET', url, timeout=timeout))\n",
    ),
    (
        "retry_wrappers",
        "bytes wrapper",
        "def w(a, d):\n    return bytes(run_with_retry(a, retry_delay=d))\n",
    ),
    (
        "retry_wrappers",
        "client wrapper",
        "def w(timeout):\n    return get_shared_http_client(timeout=timeout)\n",
    ),
    (
        "retry_wrappers",
        "aliased wrapper",
        "from geoparquet_io.core.http_retry import get_shared_http_client as _base\n\n"
        "def w(timeout):\n    return _base(timeout=timeout)\n",
    ),
    (
        "retry_wrappers",
        "partial",
        "import functools\nw = functools.partial(run_with_retry, max_retries=5)\n",
    ),
    (
        "retry_loop",
        "session.get",
        "import time\ndef f(session):\n    for i in range(3):\n"
        "        session.get('u')\n        time.sleep(1)\n",
    ),
    (
        "retry_loop",
        "self.client.get",
        "import time\nclass C:\n    def f(self):\n        while True:\n"
        "            self.client.get('u')\n            time.sleep(1)\n",
    ),
    (
        "retry_loop",
        "urlopen",
        "import time, urllib.request\ndef f():\n    for i in range(3):\n"
        "        urllib.request.urlopen('u')\n        time.sleep(1)\n",
    ),
    (
        "retry_loop",
        "from time import sleep",
        "from time import sleep\ndef f(client):\n    for i in range(3):\n"
        "        client.get('u')\n        sleep(1)\n",
    ),
    (
        "retry_loop",
        "recursion",
        "import time\ndef f(client, n=3):\n    try:\n        return client.get('u')\n"
        "    except Exception:\n        time.sleep(1)\n        return f(client, n - 1)\n",
    ),
    ("retry_status_sets", "408 with a 4xx", "R = {408, 400}\n"),
    (
        "retry_wrappers",
        "literal to any helper",
        "def f(a):\n    x = 1\n    return fetch(a, max_retries=5)\n",
    ),
    (
        "retry_loop",
        "asyncio.sleep",
        "import asyncio\nasync def f(client):\n    for i in range(3):\n"
        "        client.get('u')\n        await asyncio.sleep(1)\n",
    ),
    (
        "retry_loop",
        "a DuckDB remote read",
        "import time\ndef f(q):\n    for i in range(3):\n"
        "        con = get_duckdb_connection()\n        con.sql(q)\n        time.sleep(1)\n",
    ),
    (
        "retry_loop",
        "Event.wait",
        "def f(client, ev):\n    for i in range(3):\n        client.get('u')\n        ev.wait(1)\n",
    ),
]

#: Caller policy or unrelated code the retry arms must leave alone.
RETRY_NEAR_MISSES = [
    ("retry_constants", "a caller's own request budget", "CARTO_REQUEST_TIMEOUT = 120\n"),
    ("retry_constants", "a page timeout", "_PAGE_TIMEOUT = 600.0\n"),
    ("retry_constants", "60 under a non-timeout name", "DEFAULT_BATCH_SIZE = 60\n"),
    ("retry_param_defaults", "None defers", "def f(timeout=None, max_retries=None):\n    pass\n"),
    (
        "retry_param_defaults",
        "an owner constant",
        "from geoparquet_io.core.http_retry import DEFAULT_TIMEOUT\n\n"
        "def f(timeout=DEFAULT_TIMEOUT):\n    pass\n",
    ),
    (
        "retry_param_defaults",
        "a named request budget",
        "CARTO_REQUEST_TIMEOUT = 120\n\ndef f(timeout=CARTO_REQUEST_TIMEOUT):\n    pass\n",
    ),
    ("retry_status_sets", "4xx wording", "def f(status):\n    return status == 401\n"),
    ("retry_status_sets", "a row bound", "def f(n):\n    return 10 <= n <= 500\n"),
    ("retry_status_sets", "a batch list", "B = [1000, 500, 100, 50]\n"),
    (
        "retry_wrappers",
        "a call with the caller's value",
        "def f(a, d):\n    for x in a:\n        log(x)\n    rows = run_with_retry(a, retry_delay=d)\n"
        "    log(rows)\n    return rows\n",
    ),
    (
        "retry_loop",
        "a file retry",
        "import time\ndef f(p):\n    for i in range(3):\n        p.unlink()\n        time.sleep(1)\n",
    ),
    (
        "retry_loop",
        "recursion without HTTP",
        "import time\ndef f(n):\n    time.sleep(1)\n    return f(n - 1)\n",
    ),
]


@pytest.mark.parametrize(
    ("arm_name", "label", "source"), RETRY_SHAPES, ids=[f"{a}-{lbl}" for a, lbl, _ in RETRY_SHAPES]
)
def test_g12_the_retry_arms_catch_every_shape_the_t4a_probe_found(
    tmp_path, arm_name, label, source
):
    repo = _plant(tmp_path, arm_name, source)
    assert arm_hits(repo, arm_name), f"{arm_name} missed the {label} shape:\n{source}"


@pytest.mark.parametrize(
    ("arm_name", "label", "source"),
    RETRY_NEAR_MISSES,
    ids=[f"{a}-{lbl}" for a, lbl, _ in RETRY_NEAR_MISSES],
)
def test_g12_the_retry_arms_leave_caller_policy_alone(tmp_path, arm_name, label, source):
    repo = _plant(tmp_path, arm_name, source)
    assert arm_hits(repo, arm_name) == [], f"{arm_name} flagged {label}"


def _plant(tmp_path: Path, arm_name: str, source: str) -> Path:
    root = ARMS[arm_name].roots[0]
    target = tmp_path / root / "some_module.py"
    target.parent.mkdir(parents=True)
    target.write_text(source, encoding="utf-8")
    return tmp_path


@pytest.mark.parametrize("arm_name", sorted(ARMS))
def test_g12_each_g1_arm_flags_its_pattern(arm_name, tmp_path):
    repo = _plant(tmp_path, arm_name, G1_PLANTS[arm_name])
    unexcused, _ = reconcile(arm_hits(repo, arm_name), [])
    assert len(unexcused) == 1, unexcused


#: Every spelling of a hand-written patch-else-rewrite, and the one-hop dodges
#: around it, each with the hits it must raise.
FOOTER_PATCH_SHAPES = {
    "old kv patch, imported and called": (
        "from geoparquet_io.core.parquet_footer import patch_footer_kv\n\n"
        'def add(p):\n    patch_footer_kv(p, {"k": "v"})\n',
        1,
    ),
    "private patch under an alias": (
        "from geoparquet_io.core.parquet_footer import _patch_footer_file as patch\n\n"
        'def add(p):\n    return patch(p, {"k": "v"})\n',
        1,
    ),
    "private patch as a module attribute": (
        "from geoparquet_io.core import parquet_footer as pf\n\n"
        "def add(p):\n    return pf._patch_footer_file(p, None)\n",
        1,
    ),
    "private patch passed, not called": (
        "from geoparquet_io.core import parquet_footer\n\n"
        "PATCH = parquet_footer._patch_footer_file\n",
        1,
    ),
    "private patch by getattr": (
        "from geoparquet_io.core import parquet_footer\n\n"
        'NAME = "_patch_footer_file"\n\n'
        "def add(p):\n    return getattr(parquet_footer, NAME)(p)\n",
        1,
    ),
    "private fallback imported": (
        "from geoparquet_io.core.parquet_footer import _fall_back\n",
        1,
    ),
    "refusal imported": (
        "from geoparquet_io.core.parquet_footer import FooterPatchRaced as Raced\n",
        1,
    ),
    "race caught as an attribute": (
        "from geoparquet_io.core import parquet_footer as pf\n\n"
        "def add(p, f):\n    try:\n        f(p)\n    except pf.FooterPatchRaced:\n        f(p)\n",
        1,
    ),
    "refusal in a tuple": (
        "def add(p, f):\n    try:\n        f(p)\n"
        "    except (OSError, FooterPatchUnsupported):\n        return None\n",
        1,
    ),
    "everything caught around the owner": (
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n\n"
        "def add(p, rewrite):\n    try:\n"
        '        patch_or_rewrite(p, {"k": "v"}, rewrite=rewrite)\n'
        "    except Exception:\n        return None\n",
        1,
    ),
    "a bare except around the owner": (
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n\n"
        "def add(p, rewrite):\n    try:\n"
        '        patch_or_rewrite(p, {"k": "v"}, rewrite=rewrite)\n'
        "    except:  # noqa: E722\n        return None\n",
        1,
    ),
    "the fallback called directly": (
        "from geoparquet_io.core.write_funnels import rewrite_footer_kv\n\n"
        'def add(p):\n    rewrite_footer_kv(p, p, {"k": "v"})\n',
        1,
    ),
    "the fallback called as a module attribute": (
        "from geoparquet_io.core import write_funnels as wf\n\n"
        'def add(p):\n    wf.rewrite_footer_kv(p, p, {"k": "v"}, compression="GZIP")\n',
        1,
    ),
    "refusal's base caught around the owner": (
        "from geoparquet_io.core.exceptions import GeoParquetError\n"
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n\n"
        "def add(p, rewrite):\n    try:\n"
        '        patch_or_rewrite(p, {"k": "v"}, rewrite=rewrite)\n'
        "    except GeoParquetError:\n        return None\n",
        1,
    ),
}
#: ...and the look-alikes it must not.
FOOTER_PATCH_NEAR_MISSES = {
    "the owner's entry point": (
        "from geoparquet_io.core import parquet_footer\n"
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n\n"
        "def add(p, rewrite):\n"
        '    parquet_footer.patch_or_rewrite(p, {"k": "v"}, rewrite=rewrite)\n'
        '    return patch_or_rewrite(p, {"k": "v"}, rewrite=rewrite)\n'
    ),
    "cleanup that re-raises around the owner": (
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n\n"
        "def add(p, rewrite, tmp):\n    try:\n"
        '        patch_or_rewrite(p, {"k": "v"}, output_file=tmp, rewrite=rewrite)\n'
        "    except BaseException:\n        tmp.unlink()\n        raise\n"
    ),
    "the fallback handed to the owner": (
        "import functools\n\n"
        "from geoparquet_io.core.parquet_footer import patch_or_rewrite\n"
        "from geoparquet_io.core.write_funnels import rewrite_footer_kv\n\n"
        "def add(p):\n"
        '    return patch_or_rewrite(p, {"k": "v"}, rewrite=rewrite_footer_kv)\n\n'
        "def add_gzip(p):\n"
        '    fallback = functools.partial(rewrite_footer_kv, compression="GZIP")\n'
        '    return patch_or_rewrite(p, {"k": "v"}, rewrite=fallback)\n'
    ),
    "Exception caught around something else": (
        "def add(p, f):\n    try:\n        f(p)\n    except Exception:\n        return None\n"
    ),
    "GeoParquetError caught around something else": (
        "from geoparquet_io.core.exceptions import GeoParquetError\n\n"
        "def add(p, f):\n    try:\n        f(p)\n    except GeoParquetError:\n        return None\n"
    ),
    "a same-named function of another module": (
        "def _patch_footer(footer):\n    return footer\n\n"
        "def _fall_back_to_default(x):\n    return x\n"
    ),
}


@pytest.mark.parametrize("shape", sorted(FOOTER_PATCH_SHAPES))
def test_g12_footer_patch_arm_flags_every_shape(shape, tmp_path):
    source, expected = FOOTER_PATCH_SHAPES[shape]
    repo = _plant(tmp_path, "footer_patch", source)
    assert len(arm_hits(repo, "footer_patch")) == expected, arm_hits(repo, "footer_patch")


@pytest.mark.parametrize("shape", sorted(FOOTER_PATCH_NEAR_MISSES))
def test_g12_footer_patch_arm_leaves_the_owners_callers_alone(shape, tmp_path):
    repo = _plant(tmp_path, "footer_patch", FOOTER_PATCH_NEAR_MISSES[shape])
    assert arm_hits(repo, "footer_patch") == []


#: The other shapes of a scheme test the arm must see.
SCHEME_TEST_SHAPES = {
    "single-name compare": 'def is_s3(p):\n    return url_scheme(p) == "s3"\n',
    "reversed compare": 'def not_gs(p):\n    return "gs" != url_scheme(p)\n',
    "spelling dict": 'SPELLING = {"s3": "s3", "gcs": "gs"}\n',
}
#: ...and the look-alikes it must not.
SCHEME_TEST_NEAR_MISSES = {
    "format compare": 'def is_csv(fmt):\n    return fmt == "csv"\n',
    "mixed-key dict": 'OPTS = {"s3": 1, "format": "parquet"}\n',
    "family helper": "def is_s3(p):\n    return is_s3_url(p)\n",
}


@pytest.mark.parametrize("shape", sorted(SCHEME_TEST_SHAPES))
def test_g12_scheme_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "scheme_test", SCHEME_TEST_SHAPES[shape])
    assert len(arm_hits(repo, "scheme_test")) == 1


@pytest.mark.parametrize("shape", sorted(SCHEME_TEST_NEAR_MISSES))
def test_g12_scheme_arm_passes_its_look_alikes(shape, tmp_path):
    repo = _plant(tmp_path, "scheme_test", SCHEME_TEST_NEAR_MISSES[shape])
    assert arm_hits(repo, "scheme_test") == []


def test_g12_scheme_arm_fallback_reads_the_owner_table(tmp_path):
    from geoparquet_io.core.remote import REMOTE_SCHEMES

    assert _remote_scheme_names(tmp_path) == frozenset(REMOTE_SCHEMES)


#: Every spelling of a stats aggregate the geometry_stats arm must see...
STATS_SHAPES = {
    "ST_Extent_Agg": 'Q = "SELECT ST_XMin(ST_Extent_Agg(g)) FROM t"\n',
    "lower-case min over a line break": 'Q = """SELECT min(\n    ST_YMin(g)) FROM t"""\n',
    "aggregate over a bbox struct field": (
        'def q(b):\n    return f"SELECT MIN({b}.xmin), MAX({b}.ymax) FROM t"\n'
    ),
    "aggregate over a named struct field": 'Q = "SELECT max(bbox.xmax) FROM t"\n',
    "FILTER on the aggregate": 'Q = "SELECT MIN(ST_XMin(g)) FILTER (WHERE NOT ST_IsEmpty(g)) FROM t"\n',
    "distinct types": 'def q(c):\n    return f"SELECT DISTINCT ST_GeometryType({c}) FROM t"\n',
    "types grouped": 'Q = "SELECT ST_GeometryType(g), COUNT(*) FROM t GROUP BY 1"\n',
    "aggregate over point coordinates": 'Q = "SELECT MIN(ST_X(g)), 1 FROM t"\n',
    "types listed": 'Q = "SELECT list(ST_GeometryType(g)) FROM t"\n',
    "python fold over row-group dicts": (
        'def extent(boxes):\n    return min(b["xmin"] for b in boxes)\n'
    ),
    "python fold over attributes": "def top(stats):\n    return max([s.ymax for s in stats])\n",
    "pyarrow min_max": "def lo(pc, arr):\n    return pc.min_max(arr)\n",
}
#: ...and the per-row and probe shapes it must leave alone.
STATS_NEAR_MISSES = {
    "per-row bbox column": 'Q = "SELECT STRUCT_PACK(xmin := ST_XMin(g)) AS bbox FROM t"\n',
    "per-row predicate": 'def q(g):\n    return f"ST_XMin({g}) >= 0 AND ST_XMax({g}) <= 1"\n',
    "first-row type probe": 'Q = "SELECT ST_GeometryType(g) FROM t WHERE g IS NOT NULL LIMIT 1"\n',
    "window over part extents": 'Q = "SELECT lo, max(hi) OVER (ORDER BY lo) FROM parts"\n',
    "prose": 'def f():\n    """Uses MIN(ST_XMin(g)) through the owner."""\n',
    "python min of plain numbers": "def lo(values):\n    return min(v for v in values)\n",
    "python min of a non-bbox field": 'def first(rows):\n    return min(r["id"] for r in rows)\n',
}


@pytest.mark.parametrize("shape", sorted(STATS_SHAPES))
def test_g12_geometry_stats_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "geometry_stats", STATS_SHAPES[shape])
    assert len(arm_hits(repo, "geometry_stats")) == 1, STATS_SHAPES[shape]


@pytest.mark.parametrize("shape", sorted(STATS_NEAR_MISSES))
def test_g12_geometry_stats_arm_passes_its_look_alikes(shape, tmp_path):
    repo = _plant(tmp_path, "geometry_stats", STATS_NEAR_MISSES[shape])
    assert arm_hits(repo, "geometry_stats") == []


#: Every shape of a literal ``"geometry"`` column default and of a WKB codec
#: call the arm must see...
GEOMETRY_IDENTITY_SHAPES = {
    "or-fallback": 'def f(t):\n    return find(t) or "geometry"\n',
    "get-default": 'def f(geo):\n    return geo.get("primary_column", "geometry")\n',
    "parameter default": 'def f(t, geometry_column="geometry"):\n    return t\n',
    "annotated parameter default": 'def f(t, *, geom_col: str = "geometry"):\n    return t\n',
    "assigned fallback": 'def f(c):\n    if not c:\n        geom_col = "geometry"\n',
    "sentinel compare": 'def f(geometry_column):\n    return geometry_column == "geometry"\n',
    "fallback return": (
        'def f(geo):\n    if geo:\n        return geo["primary_column"]\n    return "geometry"\n'
    ),
    "decode in an f-string": 'def f(q):\n    return f"ST_GeomFromWKB({q})"\n',
    "encode in a plain string": 'Q = "SELECT ST_AsWKB(g) FROM t"\n',
    "lower-case codec": 'Q = "select st_aswkb (g) from t"\n',
    "second names list": 'NAMES = ["geometry", "geom", "the_geom", "geo"]\n',
    "names tuple in a loop": 'def f(cols):\n    for n in ("shape", "geography"):\n        pass\n',
    "primary literal": 'def f(cols):\n    primary = "geometry"\n    return primary\n',
    "annotated primary literal": 'def f():\n    primary_column: str = "geom"\n',
    "conditional literal": 'def f(t, x):\n    return "geometry" if x else t\n',
    "conditional literal else": 'def f(t, x):\n    return t if x else "geometry"\n',
    "first native column": "def f(p):\n    return next(iter(detect_geometry_columns(p)))\n",
    "first of the geo columns": "def f(geo_columns):\n    return geo_columns[0]\n",
    "BLOB test then the primitive": (
        'def f(t, q):\n    return geom_from_wkb_sql(q) if "BLOB" in t else q\n'
    ),
    "view through the primitive": (
        "def f(con, c):\n"
        '    con.execute(f"CREATE VIEW v AS SELECT {geom_from_wkb_sql(c)} AS g FROM t")\n'
    ),
    "inline block primary": (
        'def f(geo, geometry_column=None):\n    geometry_column = geo.get("primary_column")\n'
    ),
    "hex WKB codec": 'Q = "SELECT ST_GeomFromHEXWKB(h) FROM t"\n',
    "substring heuristic": (
        'def f(fields):\n    return [n for n in fields if "geo" in n.lower()]\n'
    ),
    "keyword naming a built column": 'def f(t):\n    return sort(t, geometry_column="geometry")\n',
    "conditional with None": 'def f(has):\n    geometry_column = "geometry" if has else None\n',
    "two-name conditional into a geometry name": (
        'def f(legacy):\n    geom_col = "geom" if legacy else "geometry"\n'
    ),
    "block primary into its own name": (
        'def f(geo):\n    primary = geo.get("primary_column")\n    return primary\n'
    ),
    "decoded block primary": (
        "import json\n\ndef f(meta):\n"
        '    geo_info = json.loads(meta[b"geo"])\n'
        '    geometry_column = geo_info.get("primary_column")\n'
    ),
    "first of the columns into a geometry name": "def f(columns):\n    geom_col = columns[0]\n",
    "next of inferred into a geometry name": (
        "def f(inferred_columns):\n    primary = next(iter(inferred_columns))\n"
    ),
    "positional literal": 'def f(src):\n    return bounds_of(src, "geometry")\n',
    "a geometry name quoted as an identifier": 'def f():\n    return quote_identifier("the_geom")\n',
    "any parameter default": 'def f(cols, base="geometry"):\n    return base\n',
    "STRUCT prefix test": 'def f(t):\n    return t.upper().startswith("STRUCT")\n',
    "BLOB/VARCHAR prefix test": 'def f(t):\n    return not t.startswith(("BLOB", "VARCHAR"))\n',
    "BLOB substring test": 'def f(t):\n    return "BLOB" in t\n',
}
#: ...and the output names and prose it must leave alone.
GEOMETRY_IDENTITY_NEAR_MISSES = {
    "output column alias": 'Q = "SELECT x AS geometry FROM t"\n',
    "keyword naming the built constant": (
        "def f(t):\n    return sort(t, geometry_column=BUILT_GEOMETRY_COLUMN)\n"
    ),
    "enum value": "def f(t, bucket_point: str = BUCKET_POINT_GEOMETRY):\n    return t\n",
    "output name parameter": "def f(t, geometry_name=BUILT_GEOMETRY_COLUMN):\n    return t\n",
    "rename to the output name": 'def f(names, i):\n    names[i] = "geometry"\n',
    "single return of a dataset fact": 'def get_geometry_column():\n    return "geometry"\n',
    "type compare": 'def f(d):\n    return d.get("type") == "geometry"\n',
    "prose": 'def f():\n    """Calls ST_AsWKB(g) through the owner; falls back to "geometry"."""\n',
    "codec named without a call": 'MSG = "(the query uses ST_AsWKB for geometry columns)"\n',
    "one geometry-ish name": 'def f():\n    return load(extensions=["geography"])\n',
    "type names list": 'TYPES = ["Point", "LineString", "Polygon"]\n',
    "logical type families": 'def f(t):\n    return t in ("Geometry", "Geography")\n',
    "list built from the owner's names": 'def f():\n    return ["wkt", *STANDARD_GEOMETRY_NAMES]\n',
    "primary set to nothing": "def f(cols):\n    primary = None\n",
    "conditional on other names": 'def f(x):\n    return "geom" if x else "point"\n',
    "a word for a message": 'def f(n):\n    return "geometry" if n == 1 else "geometries"\n',
    "block read inside the decoder's owner": ('def f(geo):\n    return geo.get("primary")\n'),
    "first of anything else": "def f(rows):\n    return next(iter(rows)), rows[0]\n",
    "BLOB in a type list": 'def f(t):\n    return t in ("BLOB", "VARCHAR")\n',
    "positional built constant": "def f(s):\n    return bounds_of(s, BUILT_GEOMETRY_COLUMN)\n",
    "a parameter named geometry": (
        'def f():\n    raise InvalidParameterError("geometry", "needs a column")\n'
    ),
    "first of anything into its own name": "def f(rows):\n    first = rows[0]\n",
    "a message conditional into a non-geometry kwarg": (
        'def f(n):\n    return say(word="geometry" if n == 1 else "geometries")\n'
    ),
    "primitive without a type test": "def f(c):\n    return geom_from_wkb_sql(c)\n",
    "view without the primitive": 'def f(con):\n    con.execute("CREATE VIEW v AS SELECT * FROM t")\n',
    "list membership": 'def f(names):\n    return "geo" in names\n',
    "substring of a non-geo fragment": 'def f(n):\n    return "bbox" in n.lower()\n',
}


@pytest.mark.parametrize("shape", sorted(GEOMETRY_IDENTITY_SHAPES))
def test_g12_geometry_identity_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "geometry_identity", GEOMETRY_IDENTITY_SHAPES[shape])
    assert len(arm_hits(repo, "geometry_identity")) == 1, GEOMETRY_IDENTITY_SHAPES[shape]


@pytest.mark.parametrize("shape", sorted(GEOMETRY_IDENTITY_NEAR_MISSES))
def test_g12_geometry_identity_arm_passes_its_look_alikes(shape, tmp_path):
    repo = _plant(tmp_path, "geometry_identity", GEOMETRY_IDENTITY_NEAR_MISSES[shape])
    assert arm_hits(repo, "geometry_identity") == []


def test_g12_geometry_identity_arm_lets_duckdb_utils_spell_the_codec_only(tmp_path):
    """``duckdb_utils`` owns the codec spelling, not the column default."""
    target = tmp_path / "geoparquet_io" / "core" / "duckdb_utils.py"
    target.parent.mkdir(parents=True)
    target.write_text(
        'def as_wkb_sql(e):\n    return f"ST_AsWKB({e})"\n\n'
        'def col(c):\n    return c or "geometry"\n',
        encoding="utf-8",
    )
    hits = arm_hits(tmp_path, "geometry_identity")
    assert [h.name for h in hits] == ["col"], hits


#: Every spelling of "decide a CRS question here" the crs arm must flag.
CRS_SHAPES = {
    "get chain with fallback": 'def f(geo, c):\n    return (geo.get("columns") or {}).get(c, {}).get("crs")\n',
    "get chain": 'def f(geo, c):\n    return geo.get("columns", {}).get(c, {}).get("crs")\n',
    "local get": 'def f(geo, c):\n    entry = geo.get("columns", {}).get(c, {})\n    return entry.get("crs")\n',
    "local subscript": 'def f(geo, c):\n    entry = geo["columns"][c]\n    return entry["crs"]\n',
    "literal id comparison": 'def f(c):\n    return c == {"id": {"authority": "EPSG", "code": 4326}}\n',
    "upper default set": 'def f(c):\n    return c.upper() in {"EPSG:4326", "OGC:CRS84", "CRS84"}\n',
    "lower default set": 'def f(c):\n    return c.lower() in {"epsg:4326", "ogc:crs84"}\n',
    "raw get": 'def f(geo, col):\n    return geo["columns"][col].get("crs")\n',
    "raw subscript": 'def f(geo, col):\n    return geo["columns"][col]["crs"]\n',
    "from pyproj import CRS; CRS.from_user_input": (
        "from pyproj import CRS\n\ndef f(x):\n    return CRS.from_user_input(x)\n"
    ),
    "from_json_dict": ("from pyproj import CRS\n\ndef f(x):\n    return CRS.from_json_dict(x)\n"),
    "from_epsg": "from pyproj import CRS\n\nA = CRS.from_epsg(4326)\n",
    "CRS(...) constructor": "from pyproj import CRS\n\nA = CRS('EPSG:4326')\n",
    "aliased class": (
        "from pyproj import CRS as PyprojCRS\n\ndef f(x):\n    return PyprojCRS.from_wkt(x)\n"
    ),
    "module attribute": "import pyproj\n\ndef f(x):\n    return pyproj.CRS.from_string(x)\n",
    "pyproj.crs.CRS": "import pyproj.crs\n\ndef f(x):\n    return pyproj.crs.CRS.from_string(x)\n",
    "from pyproj.crs import CRS": "from pyproj.crs import CRS\n\nA = CRS.from_epsg(3857)\n",
    ".is_geographic read": "def f(c):\n    return c.is_geographic\n",
    ".is_projected read": "def f(c):\n    return c.is_projected\n",
    "equals with ignore_axis_order": (
        "def f(a, b):\n    return a.equals(b, ignore_axis_order=True)\n"
    ),
    "PROJJSON type word": ('def f(crs):\n    return crs.get("type") == "GeographicCRS"\n'),
    "lower-case type word": 'GEO = "projectedcrs"\n',
}

#: Shapes close to the above that are not the pattern.
CRS_NEAR_MISSES = {
    "a Transformer": "from pyproj import Transformer\n\nT = Transformer.from_crs('a', 'b')\n",
    "a Geod": "from pyproj import Geod\n\nG = Geod(ellps='WGS84')\n",
    "another class named CRS": "class CRS:\n    @classmethod\n    def from_x(cls):\n        return cls()\n\nA = CRS.from_x()\n",
    "equals without the axis flag": "def f(a, b):\n    return a.equals(b)\n",
    "the words in a docstring": 'def f():\n    """A GeographicCRS or ProjectedCRS."""\n',
    "an axis_info read": "def f(c):\n    return c.axis_info\n",
    "a name that ends in geographic": "def f(c):\n    return c.column_is_geographic\n",
}


@pytest.mark.parametrize("shape", sorted(CRS_SHAPES))
def test_g12_crs_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "crs", CRS_SHAPES[shape])
    assert arm_hits(repo, "crs"), shape


@pytest.mark.parametrize("shape", sorted(CRS_NEAR_MISSES))
def test_g12_crs_arm_passes_its_look_alikes(shape, tmp_path):
    repo = _plant(tmp_path, "crs", CRS_NEAR_MISSES[shape])
    assert arm_hits(repo, "crs") == [], shape


@pytest.mark.parametrize("arm_name", sorted(ARMS))
def test_g12_each_g1_arm_passes_its_near_miss(arm_name, tmp_path):
    repo = _plant(tmp_path, arm_name, G1_CLEAN[arm_name])
    assert arm_hits(repo, arm_name) == []


@pytest.mark.parametrize("arm_name", sorted(ARMS))
def test_g12_the_owner_is_exempt_and_only_the_owner(arm_name, tmp_path):
    """The owner may spell the pattern out; a same-named module elsewhere may not."""
    arm = ARMS[arm_name]
    owner = next(o for o in arm.owners if "*" not in o)
    if not owner.startswith(arm.roots[0] + "/"):
        pytest.skip(f"{owner} is outside the arm's scan roots {arm.roots}")
    nested = (Path(owner).parent / "sub" / Path(owner).name).as_posix()
    for rel in (owner, nested):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(G1_PLANTS[arm_name], encoding="utf-8")

    assert [h.path for h in arm_hits(tmp_path, arm_name)] == [nested]


def test_g12_geo_parse_ignores_geo_in_a_callee_name(tmp_path):
    """The footer key flags, not ``geo`` in the name of a function whose result is parsed."""
    clean = (
        "import json\n\ndef crs(t):\n    parsed = parse_duckdb_geo_type(t)\n"
        "    value = parsed[1]\n    return json.loads(value)\n"
    )
    assert arm_hits(_plant(tmp_path / "a", "geo_parse", clean), "geo_parse") == []
    for source in (
        "import json\n\ndef read(md):\n    raw = md.get(b'geo')\n    return json.loads(raw)\n",
        "import json\n\ndef read(geo_bytes):\n    return json.loads(geo_bytes)\n",
    ):
        repo = _plant(tmp_path / str(len(source)), "geo_parse", source)
        assert len(arm_hits(repo, "geo_parse")) == 1, source


@pytest.mark.parametrize(
    "request_line",
    ["return make_client().get(x)", "return c.fetch(build_url(x))"],
    ids=["client-factory-receiver", "url-builder-argument"],
)
def test_g12_retry_loop_reads_a_callee_name(tmp_path, request_line):
    """The retry arms read a callee's name (a client factory, a URL builder);
    only geo_parse ignores callees, so its fix must not blind them."""
    source = (
        "import time\n\ndef fetch(c, x):\n    for attempt in range(3):\n        try:\n"
        f"            {request_line}\n"
        "        except Exception:\n            time.sleep(attempt)\n"
    )
    repo = _plant(tmp_path, "retry_loop", source)
    assert arm_hits(repo, "retry_loop"), source


def test_g12_an_exemption_excuses_exactly_its_count(tmp_path):
    """A second copy inside an already exempted function still fails."""
    repo = _plant(tmp_path, "geo_parse", G1_PLANTS["geo_parse"] * 2)
    hits = arm_hits(repo, "geo_parse")
    entry = {"path": "geoparquet_io/some_module.py", "name": "read", "reason": "x"}

    assert len(hits) == 2
    assert reconcile(hits, [entry])[1], "an entry for one copy excused two"
    assert reconcile(hits, [dict(entry, count=2)]) == ([], [])
    assert reconcile(hits, [dict(entry, count=2), dict(entry, name="gone")])[1], (
        "a stale entry passed"
    )


def test_g12_tid251_flags_a_write_table_call(tmp_path):
    repo = core_tree(
        tmp_path,
        {
            "some_module.py": "import pyarrow.parquet as pq\n\ndef w(t):\n    pq.write_table(t, 'x')\n"
        },
    )
    hits = tid251_hits(repo, repo / "geoparquet_io")
    assert [h.name for h in hits] == ["pyarrow.parquet.write_table"]


@pytest.mark.parametrize(
    ("source", "api"),
    [
        ("import pyarrow.parquet as pq\nW = pq.ParquetWriter\n", "pyarrow.parquet.ParquetWriter"),
        ("import psutil\n", "psutil"),
        ("import os\nN = os.sysconf('SC_PAGE_SIZE')\n", "os.sysconf"),
        ("def f():\n    import httpx\n", "httpx"),
        ("import requests\n", "requests"),
        ("import urllib.request\n", "urllib.request"),
        ("from urllib.request import urlopen\n", "urllib.request"),
    ],
)
def test_g12_tid251_flags_each_banned_api(tmp_path, source, api):
    repo = core_tree(tmp_path, {"some_module.py": source})
    assert api in {h.name for h in tid251_hits(repo, repo / "geoparquet_io")}


def test_g12_tid251_ignores_noqa(tmp_path):
    repo = core_tree(tmp_path, {"some_module.py": "import psutil  # noqa: TID251\n"})
    assert [h.name for h in tid251_hits(repo, repo / "geoparquet_io")] == ["psutil"]


def _g2_tree(tmp_path: Path, files: dict[str, str], exemptions: str = "") -> Path:
    repo = core_tree(tmp_path, files)
    (repo / "scripts").mkdir()
    text = EXEMPTIONS_FILE.read_text(encoding="utf-8")
    sections = [
        f"[{key}]\n" + text.split(f"\n[{key}]\n", 1)[1].split("\n[", 1)[0] + "\n"
        for key in ("G2.owners", "G2.known_copies")
    ]
    (repo / "scripts" / "owner_exemptions.toml").write_text(
        "\n".join(sections) + f"\n{exemptions}", encoding="utf-8"
    )
    return repo


def test_g12_g2_flags_second_policy_owners(tmp_path):
    for name in ("is_geographic_crs", "warn_deprecated"):
        repo = _g2_tree(tmp_path / name, {"extract2.py": f"def {name}(value):\n    return True\n"})
        result = _run_owner_defs("--repo", str(repo))
        assert result.returncode == 1, result.stdout
        assert name in result.stdout


def test_g12_g2_flags_the_schema_rule_in_a_nested_module_but_not_the_owner(tmp_path):
    body = "def _align_schema(a, b):  # mirrors arrow_types.py\n    return a\n"
    repo = _g2_tree(tmp_path, {"arrow_types.py": body})
    assert _run_owner_defs("--repo", str(repo)).returncode == 0
    repo2 = _g2_tree(tmp_path / "two", {"partition/arrow_types.py": body})
    assert _run_owner_defs("--repo", str(repo2)).returncode == 1


def test_g12_g2_ignores_a_name_in_a_comment_or_string(tmp_path):
    source = '# def is_geographic_crs(x)\nDOC = "def parse_bbox(s): ..."\n'
    repo = _g2_tree(tmp_path, {"m.py": source})
    assert _run_owner_defs("--repo", str(repo)).returncode == 0


def test_g12_g2_exempts_a_listed_copy_and_fails_a_stale_entry(tmp_path):
    entry = (
        '[[G2.exemptions]]\npath = "geoparquet_io/core/m.py"\n'
        'name = "is_geographic_crs"\nreason = "copy"\n'
    )
    repo = _g2_tree(tmp_path, {"m.py": "def is_geographic_crs(c):\n    return 1\n"}, entry)
    assert _run_owner_defs("--repo", str(repo)).returncode == 0
    stale = _g2_tree(tmp_path / "two", {"m.py": "X = 1\n"}, entry)
    result = _run_owner_defs("--repo", str(stale))
    assert result.returncode == 1 and "stale" in result.stdout


def test_g12_vulture_at_the_configured_level_flags_an_unused_function(tmp_path):
    level = str(_pyproject()["tool"]["vulture"]["min_confidence"])
    dead = tmp_path / "dead.py"
    dead.write_text("def never_called():\n    return 1\n", encoding="utf-8")
    live = tmp_path / "live.py"
    live.write_text("def called():\n    return 1\n\n\nprint(called())\n", encoding="utf-8")

    def vulture(path: Path) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "vulture", "--min-confidence", level, str(path)],
            capture_output=True,
            text=True,
            cwd=tmp_path,
        )

    flagged = vulture(dead)
    assert flagged.returncode != 0 and "never_called" in flagged.stdout
    assert vulture(live).returncode == 0


def test_g12_g2_a_leading_underscore_does_not_leave_the_family(tmp_path):
    """``_is_geographic_crs`` (wfs, quadkey) is an ``is_geographic*`` copy."""
    repo = _g2_tree(tmp_path, {"wfs2.py": "def _is_geographic_crs(crs):\n    return True\n"})
    result = _run_owner_defs("--repo", str(repo))
    assert result.returncode == 1 and "_is_geographic_crs" in result.stdout, result.stdout


@pytest.mark.parametrize(
    "name",
    ["_detect_version_from_table", "_crs_matches", "_validated_bbox"],
)
def test_g12_g2_flags_a_known_renamed_copy(tmp_path, name):
    repo = _g2_tree(tmp_path, {"m.py": f"def {name}(x):\n    return x\n"})
    result = _run_owner_defs("--repo", str(repo))
    assert result.returncode == 1 and name in result.stdout, result.stdout


def test_g12_g2_fails_an_entry_whose_count_is_off(tmp_path):
    """A second copy under an exempted name is not hidden by the first's entry."""
    entry = (
        '[[G2.exemptions]]\npath = "geoparquet_io/core/m.py"\n'
        'name = "_is_geographic_crs"\nreason = "copy"\n'
    )
    two = "def _is_geographic_crs(c):\n    return 1\n\n\ndef _is_geographic_crs(c):\n    return 2\n"
    repo = _g2_tree(tmp_path, {"m.py": two}, entry)
    result = _run_owner_defs("--repo", str(repo))
    assert result.returncode == 1 and "the tree has 2" in result.stdout, result.stdout
    counted = _g2_tree(
        tmp_path / "two", {"m.py": two}, entry.replace("reason", "count = 2\nreason")
    )
    assert _run_owner_defs("--repo", str(counted)).returncode == 0


@pytest.mark.parametrize(
    ("name", "flagged"),
    [
        ("_bbox_covering_metadata", True),
        ("_covering_for", True),
        ("build_bbox_covering", True),
        ("check_bbox_covering", True),
        ("_has_covering", True),
        ("_check_cover_bbox_paths", False),
    ],
)
def test_g12_g2_the_covering_family_is_the_builders(tmp_path, name, flagged):
    """A ``*covering*`` helper outside geo_metadata/bbox_structure copies the composer's rule."""
    repo = _g2_tree(tmp_path, {"m.py": f"def {name}(x):\n    return x\n"})
    assert (_run_owner_defs("--repo", str(repo)).returncode == 1) is flagged


# The T0b audit's probe (scratchpad audit-t0b/probe.py): 31 shapes the first
# version of the G1 arms missed, each now a self-test.
G1_AUDIT_SHAPES = [
    (
        "retry_loop",
        "sleep in a helper the loop calls",
        "import time\ndef _backoff(i):\n    time.sleep(i)\ndef f(client):\n    for i in range(3):\n        client.get('u')\n        _backoff(i)\n",
    ),
    (
        "retry_loop",
        "sleep deep inside for/with/try/except/if",
        "import time\ndef f(client, lock):\n    for i in range(3):\n        with lock:\n            try:\n                return client.get('u')\n            except Exception:\n                if i < 2:\n                    time.sleep(i)\n",
    ),
    (
        "retry_loop",
        "request in a helper, sleep in the loop",
        "import time\ndef _once(c):\n    return c.get('u')\ndef f(c):\n    for i in range(3):\n        r = _once(c)\n        if r: return r\n        time.sleep(1)\n",
    ),
    (
        "retry_loop",
        "sleep in an inner loop",
        "import time, httpx\ndef f(url):\n    while True:\n        r = httpx.get(url)\n        for _ in range(2):\n            time.sleep(1)\n",
    ),
    (
        "retry_status_sets",
        "HTTPStatus members",
        "from http import HTTPStatus\nR = {HTTPStatus.TOO_MANY_REQUESTS, HTTPStatus.SERVICE_UNAVAILABLE}\n",
    ),
    ("retry_status_sets", "range(500, 600)", "def f(s):\n    return s in range(500, 600)\n"),
    (
        "retry_status_sets",
        "status // 100 == 5",
        "def f(resp):\n    return resp.status_code // 100 == 5\n",
    ),
    (
        "retry_status_sets",
        "429 through a name",
        "TOO_MANY = 429\ndef f(s):\n    return s == TOO_MANY\n",
    ),
    ("retry_status_sets", "a set with a non-literal member", "R = {429, OTHER}\n"),
    ("retry_status_sets", "codes above 511", "R = (520, 599)\n"),
    ("retry_constants", "renamed _N_TRIES", "_N_TRIES = 5\n"),
    ("retry_constants", "class attribute", "class Client:\n    MAX_RETRIES = 5\n"),
    (
        "retry_constants",
        "function local",
        "def f():\n    MAX_RETRIES = 5\n    return MAX_RETRIES\n",
    ),
    ("retry_constants", "DEFAULT_TIMEOUT in a class", "class C:\n    DEFAULT_TIMEOUT = 60\n"),
    (
        "retry_after",
        "header built from two strings",
        "H = 'Retry'\ndef g(r):\n    return r.headers.get(H + '-After')\n",
    ),
    ("retry_param_defaults", "num_retries=5", "def f(num_retries=5):\n    pass\n"),
    ("retry_param_defaults", "max_tries=5", "def f(max_tries=5):\n    pass\n"),
    (
        "retry_wrappers",
        "two-statement wrapper",
        "def w(url):\n    r = make_request_with_retry('GET', url)\n    return r\n",
    ),
    (
        "retry_wrappers",
        "lambda wrapper",
        "w = lambda url: make_request_with_retry('GET', url, timeout=5)\n",
    ),
    (
        "retry_wrappers",
        "num_retries= literal",
        "def f(a):\n    g(a, num_retries=5)\n    h(a)\n    i(a)\n    j(a)\n",
    ),
    (
        "geo_parse",
        "key fetched one assignment back",
        "import json\ndef r(md):\n    raw = md[b'geo']\n    return json.loads(raw)\n",
    ),
    (
        "geo_parse",
        "key fetched two assignments back",
        "import json\ndef r(con):\n    row = con.execute(\"SELECT value WHERE key = 'geo'\").fetchone()\n    text = row[0].decode()\n    return json.loads(text)\n",
    ),
    (
        "geo_parse",
        "from json import loads",
        "from json import loads\ndef r(md):\n    return loads(md[b'geo'])\n",
    ),
    (
        "geo_parse",
        "method in a class",
        "import json\nclass A:\n    def r(self, md):\n        if md:\n            return json.loads(md.get(b'geo'))\n",
    ),
    ("sql_escape", "str.replace(v, ...)", 'def e(v):\n    return str.replace(v, "\'", "\'\'")\n'),
    ("sql_escape", "quote in a name", 'Q = "\'"\ndef e(v):\n    return v.replace(Q, Q * 2)\n'),
    ("sql_escape", "chr(39)", "def e(v):\n    return f\"'{v.replace(chr(39), chr(39)*2)}'\"\n"),
    (
        "sql_escape_hand_quote",
        "escaped value quoted lines later",
        "from geoparquet_io.core.duckdb_utils import _escape_sql_string as esc\n"
        "def q(crs):\n    lit = esc(crs)\n    return f\"ST_Transform(g, '{lit}', 'EPSG:4326')\"\n",
    ),
    (
        "sql_escape_hand_quote",
        "through the module",
        "from geoparquet_io.core import duckdb_utils\n"
        'def q(v):\n    return "\'" + duckdb_utils._escape_sql_string(v) + "\'"\n',
    ),
    (
        "duckdb_version",
        "from duckdb import __version__",
        "from duckdb import __version__ as V\nNEW = V.startswith('2')\n",
    ),
    ("duckdb_version", "import duckdb as ddb", "import duckdb as ddb\nNEW = ddb.__version__\n"),
    (
        "duckdb_version",
        "importlib.metadata",
        "from importlib.metadata import version\nNEW = version('duckdb')\n",
    ),
    (
        "set_memory_limit",
        "PRAGMA memory_limit",
        "def c(con):\n    con.execute(\"PRAGMA memory_limit='4GB'\")\n",
    ),
    (
        "set_memory_limit",
        "connect(config=)",
        "import duckdb\ncon = duckdb.connect(config={'memory_limit': '4GB'})\n",
    ),
    (
        "set_memory_limit",
        "SET max_memory",
        "def c(con):\n    con.execute(\"SET max_memory = '4GB'\")\n",
    ),
    (
        "json_dumps",
        "from json import dumps",
        "from json import dumps\ndef s(d):\n    print(dumps(d))\n",
    ),
    (
        "json_dumps",
        "json.dump to stdout",
        "import json, sys\ndef s(d):\n    json.dump(d, sys.stdout)\n",
    ),
    (
        "sql_escape_hand_quote",
        "the quotes cut off sql_path",
        "from geoparquet_io.core.duckdb_utils import sql_path\n"
        "def q(p, t):\n    return t.replace('{file}', sql_path(p)[1:-1])\n",
    ),
    (
        "sql_escape_hand_quote",
        "an index into sql_literal through the module",
        "from geoparquet_io.core import duckdb_utils\n"
        'def q(v):\n    return "\'" + duckdb_utils.sql_literal(v)[1:-1] + "\'"\n',
    ),
    (
        "geo_compose",
        "a carried block re-stated with a splat",
        'def block(geo, g):\n    return {**geo, "version": geo.get("version", "2.0.0"), "primary_column": g}\n',
    ),
    (
        "geo_compose",
        "dict(version=..., columns=...)",
        "def block(g):\n    return dict(version='1.0.0', primary_column=g, columns={})\n",
    ),
    (
        "geo_compose",
        "a composed block patched after the fact",
        'def patch(geo, g, types):\n    geo["columns"][g]["geometry_types"] = types\n',
    ),
    # The T3e audit's ten (pass 1, finding 18): every way a block is edited
    # outside the composer that the subscript form above does not reach.
    (
        "geo_compose",
        "a dict() copy of a carried block given new columns",
        'def f(carried, g):\n    block = dict(carried)\n    block["columns"] = {g: {}}\n    return block\n',
    ),
    (
        "geo_compose",
        "a splat with a new version",
        'def f(geo, v):\n    return {**geo, "version": v}\n',
    ),
    (
        "geo_compose",
        "a block .update(columns=...)",
        "def f(geo, cols):\n    geo.update(columns=cols)\n",
    ),
    (
        "geo_compose",
        "setdefault(covering) then a store",
        'def f(geo, p, b):\n    geo["columns"][p].setdefault("covering", {})["bbox"] = b\n',
    ),
    (
        "geo_compose",
        "a store through an alias of a column entry",
        'def f(geo, p, b):\n    col = geo["columns"][p]\n    col["covering"] = b\n',
    ),
    (
        "geo_compose",
        "a column entry .update(...)",
        'def f(geo, p, crs):\n    geo["columns"][p].update(crs=crs)\n',
    ),
    (
        "geo_compose",
        "a column entry .pop(...)",
        'def f(geo, p):\n    geo["columns"][p].pop("bbox")\n',
    ),
    (
        "geo_compose",
        "a new entry through setdefault(columns)",
        'def f(geo, p):\n    geo.setdefault("columns", {})[p] = {"encoding": "WKB"}\n',
    ),
    (
        "geo_compose",
        "a deepcopy of a block given a version",
        'import copy\ndef f(geo):\n    b = copy.deepcopy(geo)\n    b["version"] = "1.1.0"\n    return b\n',
    ),
    (
        "geo_compose",
        "a column entry key stored by subscript",
        'def f(geo, p):\n    geo["columns"][p]["crs"] = None\n',
    ),
    # The T3e audit's second pass (finding H): five shapes the arm still missed.
    (
        "geo_compose",
        "a decoded block given a primary, then attached",
        "import json\ndef f(md, p):\n    block = json.loads(md[b'geo'])\n"
        "    block['primary_column'] = p\n    return with_geo_key(md, block)\n",
    ),
    (
        "geo_compose",
        "a sanitized carried block given a version",
        "def f(md):\n    block = sanitized_carried_geo(md)\n    block['version'] = '1.1.0'\n"
        "    return block\n",
    ),
    (
        "geo_compose",
        "a loop over the column entries editing each",
        "def f(geo):\n    for c in geo['columns'].values():\n        c.pop('crs')\n",
    ),
    (
        "geo_compose",
        "a loop over the column items editing each",
        "def f(geo):\n    for name, c in geo['columns'].items():\n        c['crs'] = None\n",
    ),
    (
        "geo_compose",
        "a dict-comprehension copy given a version",
        "def f(geo):\n    b = {k: v for k, v in geo.items()}\n    b['version'] = '2.0.0'\n"
        "    return b\n",
    ),
    (
        "geo_compose",
        "a helper editing a col_meta parameter",
        "def f(col_meta, bbox):\n    col_meta['covering'] = bbox\n",
    ),
    # The T3e audit's third pass: the latent shapes left after pass 2.
    (
        "geo_compose",
        "a neutral-name comprehension copy given a version and columns",
        "def f(payload, v):\n    out = {k: x for k, x in payload.items()}\n"
        "    out['version'] = v\n    out['columns'] = {}\n    return out\n",
    ),
    (
        "geo_compose",
        "a neutral-name comprehension copy given a version and a primary",
        "def f(payload, v, p):\n    out = {k: x for k, x in payload.items()}\n"
        "    out['version'] = v\n    out['primary_column'] = p\n    return out\n",
    ),
    (
        "geo_compose",
        "a store on a plain parameter",
        "def f(doc, v):\n    doc['version'] = v\n",
    ),
    (
        "geo_compose",
        "a read_raw_geo block edited",
        "def f(md, p):\n    block = read_raw_geo(md).block\n    block['primary_column'] = p\n"
        "    return block\n",
    ),
    (
        "geo_compose",
        "a raw_geo_of_file block edited",
        "def f(path):\n    block = raw_geo_of_file(path).block\n    block['version'] = '1.1.0'\n"
        "    return block\n",
    ),
    (
        "geo_compose",
        "set_edges on a block entry from another module",
        "def f(geo, c, e):\n    set_edges(geo['columns'][c], e)\n",
    ),
    (
        "geo_compose",
        "apply_output_crs on a block entry from another module",
        "def f(geo, c, x):\n    apply_output_crs(geo['columns'][c], x)\n",
    ),
    (
        "geo_compose",
        "a helper editing an entry parameter under another name",
        "def f(entry, bbox):\n    entry['covering'] = bbox\n",
    ),
]

#: Shapes close to the above that are not the pattern.
G1_AUDIT_NEAR_MISSES = [
    (
        "set_memory_limit",
        "memory_limit as a writer kwarg",
        "def kw(o):\n    return {'memory_limit': o.memory_limit, 'profile': o.profile}\n",
    ),
    (
        "retry_wrappers",
        "a named *_TIMEOUT budget to an owner call",
        "_PAGE_TIMEOUT = 600\ndef f(u):\n    c = get_shared_http_client(timeout=_PAGE_TIMEOUT)\n"
        "    for x in u:\n        log(x)\n    return c\n",
    ),
    (
        "geo_parse",
        "a variable of the same name in another function",
        "import json\ndef a(md):\n    raw = md[b'geo']\n    return raw\ndef b(f):\n    raw = f.read()\n    return json.loads(raw)\n",
    ),
    ("retry_status_sets", "a tile size", "SIZE = (512, 512)\n"),
    ("retry_param_defaults", "a bool switch", "def f(retry=False):\n    pass\n"),
    ("retry_constants", "a lowercase local", "def f():\n    retries = 3\n    return retries\n"),
    (
        "sql_escape_hand_quote",
        "a subscript inside the sql_path argument",
        "from geoparquet_io.core.duckdb_utils import sql_path\n"
        'def q(paths):\n    return f"FROM {sql_path(paths[0])}"\n',
    ),
    (
        "sql_escape_hand_quote",
        "a subscript of another call",
        "def q(p):\n    return str(p)[1:-1]\n",
    ),
    (
        "geo_compose",
        "reads of a column entry, through an alias and .get",
        'def types(geo, g):\n    t = geo["columns"][g]["geometry_types"]\n'
        '    col = geo.get("columns", {}).get(g) or {}\n    return t, col.get("crs"), len(geo["columns"])\n',
    ),
    (
        "geo_compose",
        "a copy of a report dict given a version",
        'def f(report):\n    out = dict(report)\n    out["count"] = 1\n    return {**out, "rows": 2}\n',
    ),
    (
        "geo_compose",
        "a decoded report given a count, and a loop over a report's values",
        "import json\ndef f(raw, rows):\n    r = json.loads(raw)\n    r['count'] = 1\n"
        "    for row in rows.values():\n        row.pop('x')\n    return r\n",
    ),
    (
        "geo_compose",
        "a STAC payload copy given a version and collections",
        "def f(existing, v, c):\n    merged = {k: x for k, x in existing.items() if k != 'x'}\n"
        "    merged['version'] = v\n    merged['collections'] = c\n    return merged\n",
    ),
    (
        "geo_compose",
        "a parameter given a key no block or entry has",
        "def f(report, n):\n    report['count'] = n\n    report['rows'] = [n]\n",
    ),
    (
        "geo_compose",
        "a comprehension over a block's columns read, not stored",
        "def f(geo):\n    names = {k: v for k, v in geo['columns'].items()}\n"
        "    return [c.get('crs') for c in geo['columns'].values()], names\n",
    ),
]


@pytest.mark.parametrize(
    ("arm_name", "label", "source"),
    G1_AUDIT_SHAPES,
    ids=[f"{a}-{lbl}" for a, lbl, _ in G1_AUDIT_SHAPES],
)
def test_g12_the_g1_arms_catch_every_shape_the_t0b_audit_found(tmp_path, arm_name, label, source):
    repo = _plant(tmp_path, arm_name, source)
    assert arm_hits(repo, arm_name), f"{arm_name} missed the {label} shape:\n{source}"


@pytest.mark.parametrize(
    ("arm_name", "label", "source"),
    G1_AUDIT_NEAR_MISSES,
    ids=[f"{a}-{lbl}" for a, lbl, _ in G1_AUDIT_NEAR_MISSES],
)
def test_g12_the_g1_arms_pass_the_t0b_near_misses(tmp_path, arm_name, label, source):
    repo = _plant(tmp_path, arm_name, source)
    assert arm_hits(repo, arm_name) == [], f"{arm_name} flagged {label}"


def test_g12_a_star_count_is_rejected(tmp_path):
    entry = {"path": "geoparquet_io/m.py", "count": "*", "reason": "r"}
    hits = [Hit("geoparquet_io/m.py", n, "f", "x") for n in (1, 2, 3)]
    assert reconcile(hits, [entry])[1]
    assert reconcile([], [entry])[1], "a '*' entry matching nothing is stale"


def test_g12_the_whitelist_stale_check_reads_the_ast_not_the_text(tmp_path):
    module = tmp_path / "geoparquet_io" / "m.py"
    module.parent.mkdir()
    module.write_text(
        "# old_helper was here\nNOTE = 'old_helper'\n\ndef kept():\n    pass\n", encoding="utf-8"
    )
    entries = [("old_helper", "geoparquet_io/m.py"), ("kept", "geoparquet_io/m.py")]
    assert stale_whitelist_entries(tmp_path, entries) == ["geoparquet_io/m.py: old_helper"]


_TEN_STATEMENTS = """
def {name}(rows, limit):
    total = 0
    seen = set()
    for row in rows:
        if row in seen:
            continue
        seen.add(row)
        total += row
        if total > limit:
            break
    result = [total, len(seen)]
    return result
"""


def _g3_tree(tmp_path: Path, files: dict[str, str]) -> Path:
    for rel, text in files.items():
        target = tmp_path / "geoparquet_io" / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    return tmp_path


def _run_check_duplicates(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(CHECK_DUPLICATES), "--repo", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )


_G3_KEY = "geoparquet_io/a.py:first|geoparquet_io/b.py:second"


def test_g12_g3_flags_two_functions_that_differ_only_in_names(tmp_path):
    second = _TEN_STATEMENTS.format(name="second").replace("total", "acc").replace("seen", "done")
    repo = _g3_tree(tmp_path, {"a.py": _TEN_STATEMENTS.format(name="first"), "b.py": second})
    result = _run_check_duplicates(repo)
    assert result.returncode == 1, result.stdout
    assert _G3_KEY in result.stdout


def test_g12_g3_a_baselined_pair_passes(tmp_path):
    second = _TEN_STATEMENTS.format(name="second").replace("total", "acc")
    repo = _g3_tree(tmp_path, {"a.py": _TEN_STATEMENTS.format(name="first"), "b.py": second})
    baseline = tmp_path / "baseline.txt"
    baseline.write_text(f"# reason\n{_G3_KEY}\n", encoding="utf-8")
    assert _run_check_duplicates(repo, "--baseline", str(baseline)).returncode == 0


def test_g12_g3_a_gone_pair_warns_and_update_drops_it_but_never_adds(tmp_path):
    repo = _g3_tree(tmp_path, {"a.py": _TEN_STATEMENTS.format(name="first")})
    baseline = tmp_path / "baseline.txt"
    baseline.write_text(f"# keep me\n{_G3_KEY}\n", encoding="utf-8")
    warned = _run_check_duplicates(repo, "--baseline", str(baseline))
    assert warned.returncode == 0 and "warning: baseline pair gone" in warned.stdout
    assert _run_check_duplicates(repo, "--baseline", str(baseline), "--update").returncode == 0
    assert baseline.read_text(encoding="utf-8") == "# keep me\n"
    (repo / "geoparquet_io" / "b.py").write_text(
        _TEN_STATEMENTS.format(name="second"), encoding="utf-8"
    )
    added = _run_check_duplicates(repo, "--baseline", str(baseline), "--update")
    assert added.returncode == 1 and baseline.read_text(encoding="utf-8") == "# keep me\n"


def test_g12_g3_short_or_different_functions_are_not_pairs(tmp_path):
    short = "def first(a):\n    b = a\n    return b\n"
    other = "def second(xs):\n" + "".join(f"    print('step {i}', xs[{i}])\n" for i in range(10))
    repo = _g3_tree(
        tmp_path,
        {
            "a.py": short,
            "b.py": short.replace("first", "second"),
            "c.py": other,
            "d.py": _TEN_STATEMENTS.format(name="third"),
        },
    )
    assert _run_check_duplicates(repo).returncode == 0


_PYLINT_REPORT = """************* Module geoparquet_io.x
geoparquet_io/x.py:1:0: R0801: Similar lines in 2 files
==geoparquet_io.x:[1:12]
==geoparquet_io.y:[3:14]
    a = 1
"""


def _pylint_tree(tmp_path: Path, y_source: str) -> Path:
    pkg = tmp_path / "geoparquet_io"
    pkg.mkdir(exist_ok=True)
    (pkg / "x.py").write_text("def f():\n" + "    a = 1\n" * 14, encoding="utf-8")
    (pkg / "y.py").write_text(y_source, encoding="utf-8")
    return tmp_path


_Y_COPY_IN_G = "def g():\n" + "    a = 1\n" * 14
_Y_COPY_IN_H = "def g():\n    return 0\ndef h():\n" + "    a = 1\n" * 12


def _run_pylint_wrapper(
    tmp_path: Path, pinned: str, y_source: str = _Y_COPY_IN_G
) -> subprocess.CompletedProcess[str]:
    repo = _pylint_tree(tmp_path, y_source)
    report = tmp_path / "report.txt"
    report.write_text(_PYLINT_REPORT, encoding="utf-8")
    toml = tmp_path / "owner_exemptions.toml"
    toml.write_text(pinned, encoding="utf-8")
    return subprocess.run(
        [
            sys.executable,
            str(CHECK_PYLINT_DUPLICATES),
            "--repo",
            str(repo),
            "--report",
            str(report),
            "--exemptions",
            str(toml),
        ],
        capture_output=True,
        text=True,
        check=False,
    )


_PINNED_BLOCK = '[[G3.pylint]]\nblock = "x:f|y:g"\nreason = "r"\n'


def test_g12_g3_pylint_wrapper_fails_an_unpinned_pair_and_passes_a_pinned_one(tmp_path):
    assert _run_pylint_wrapper(tmp_path, "").returncode == 1
    assert _run_pylint_wrapper(tmp_path, _PINNED_BLOCK).returncode == 0
    stale = _PINNED_BLOCK + '[[G3.pylint]]\nblock = "p:a|q:b"\nreason = "r"\n'
    result = _run_pylint_wrapper(tmp_path, stale)
    assert result.returncode == 1 and "stale" in result.stdout


def test_g12_g3_pylint_wrapper_fails_a_copy_swapped_between_the_same_modules(tmp_path):
    """The pin names the functions, so trading the copy in y.g for one in y.h fails."""
    result = _run_pylint_wrapper(tmp_path, _PINNED_BLOCK, _Y_COPY_IN_H)
    assert result.returncode == 1, result.stdout
    assert "x:f|y:h" in result.stdout


_BODY = """
    total = 0
    seen = set()
    for row in rows:
        if row in seen:
            continue
        seen.add(row)
        total += row
        if total > limit:
            break
    return [total, len(seen)]
"""


def test_g12_g3_the_signature_does_not_shift_the_numbering(tmp_path):
    """Identical bodies under signatures that differ slightly are one pair."""
    repo = _g3_tree(
        tmp_path,
        {
            "a.py": "def first(rows, limit):" + _BODY,
            "b.py": "def second(ctx, rows: list[int], limit: int = 5) -> list:" + _BODY,
        },
    )
    result = _run_check_duplicates(repo)
    assert result.returncode == 1 and _G3_KEY in result.stdout, result.stdout
    assert "(1.00)" in result.stdout


def test_g12_g3_update_refuses_to_write_on_a_failing_run(tmp_path):
    second = _TEN_STATEMENTS.format(name="second")
    repo = _g3_tree(tmp_path, {"a.py": _TEN_STATEMENTS.format(name="first"), "b.py": second})
    baseline = tmp_path / "baseline.txt"
    original = "geoparquet_io/a.py:gone|geoparquet_io/b.py:gone\n"
    baseline.write_text(original, encoding="utf-8")
    result = _run_check_duplicates(repo, "--baseline", str(baseline), "--update")
    assert result.returncode == 1 and "not updating" in result.stdout
    assert baseline.read_text(encoding="utf-8") == original


#: Second row-group policies the arm must catch, and owner answers it must not.
ROW_GROUP_POLICIES = [
    "x = 49152\n",
    "pq.write_table(t, p, row_group_size=100_000)\n",
    "writer.write_table(t, row_group_size=10000)\n",
    "con.execute('COPY t TO f (ROW_GROUP_SIZE 122880)')\n",
    "batch_size = row_group_rows or DEFAULT_BATCH_SIZE\n",
    "rows = self.row_group_rows or 50000\n",
    "rows = resolve_row_group_rows(None, None) or DEFAULT_ROW_GROUP_ROWS\n",
    "DEFAULT_BATCH_SIZE = 100_000\n",
    "ROW_GROUP_ROWS: int = 50_000\n",
]
ROW_GROUP_OWNER_ANSWERS = [
    "rows = resolve_row_group_rows(row_group_rows, row_group_size_mb)\n",
    "writer.write_table(t, row_group_size=rows_per_group)\n",
    "options.append(f'ROW_GROUP_SIZE {row_group_rows}')\n",
    "_LINEARIZE_BATCH_ROWS = 20_000\n",
    "count = len(groups) or 1\n",
    "chunks = get_native_geo_stats_by_row_group(path, col) or []\n",
    "if row_group_rows or row_group_size_mb:\n    pass\n",
    '"""A docstring may say ROW_GROUP_SIZE 100000."""\n',
]


@pytest.mark.parametrize("source", ROW_GROUP_POLICIES)
def test_g12_the_row_group_arm_catches_a_second_policy(tmp_path, source):
    assert arm_hits(_plant(tmp_path, "row_group_policy", source), "row_group_policy"), source


@pytest.mark.parametrize("source", ROW_GROUP_OWNER_ANSWERS)
def test_g12_the_row_group_arm_leaves_owner_answers_alone(tmp_path, source):
    assert arm_hits(_plant(tmp_path, "row_group_policy", source), "row_group_policy") == [], source


#: Copies of the output-version decision, each a shape the arm must flag...
OUTPUT_VERSION_COPIES = [
    'def passthrough(md):\n    return sanitized_carried_geo(md).get("version")\n',
    'def detect(t):\n    geo = sanitized_carried_geo(t.schema.metadata)\n    return geo["version"]\n',
    'def detect(md):\n    return carried_version(sanitized_carried_geo(md).get("version"))\n',
    'v = resolve_output_geoparquet_version(req, input_file=p) or "1.1"\n',
    "v = geoparquet_version or DEFAULT_GEOPARQUET_VERSION\n",
    'v = geo.get("version", "1.1.0")\n',
    'def advice(p):\n    geo = sanitized_carried_geo_of_file(p)\n    return geo.get("version", "")\n',
    # The first audit's probes (each passed the first arm at 0):
    'v = version or "1.1"\n',
    'v = info.get("geo_version") or "1.0.0"\n',
    "shown = geo_version or '2.0'\n",
    'def read(geo_meta):\n    return geo_meta["version"]\n',
    'gp_version = "1.1"\n',
    'if geo_version == "1.0.0":\n    pass\n',
    'def copy_to(path, geoparquet_version: str = "1.1"):\n    return path\n',
    'def copy_to(path, *, geoparquet_version="2.0"):\n    return path\n',
    'cfg = GEOPARQUET_VERSIONS.get(v, GEOPARQUET_VERSIONS["1.1"])\n',
    'mv = cfg.get("metadata_version", "1.1.0")\n',
    'keep = (declared_geo_version or "").startswith("1.0")\n',
    'native = file_info["geo_version"].startswith("2.")\n',
    # The second audit's two shapes:
    'MAP = {"geoparquet_v2": "2.0", "parquet_geo_only": "2.0", "geoparquet_v1": "1.1"}\n',
    'def pick(ft):\n    if ft == "geoparquet_v2":\n        return "2.0"\n    return None\n',
    'def pick(info):\n    if info["file_type"] == "parquet_geo_only":\n'
    '        gp_version = "parquet-geo-only"\n    return gp_version\n',
    'v = "parquet-geo-only" if ft == "parquet_geo_only" else None\n',
    'write(table, out, geoparquet_version="1.1")\n',
    'write(table, out, output_geoparquet_version="2.0")\n',
]
#: ...and the readers it must leave alone: reporting a declared version,
#: protocol versions, and a call to the owner.
OUTPUT_VERSION_NON_DECISIONS = [
    'def show(p):\n    return read_raw_geo(p).value.get("version")\n',
    'def fetch(url, version="1.1.0"):\n    return url\n',
    'SUPPORTED = ("1.0.0", "1.1.0")\n',
    "v = resolve_output_geoparquet_version(req, input_file=p)\n",
    'def stac(payload):\n    return payload["version"]\n',
    "label = version or 'unknown'\n",
    "cfg = GEOPARQUET_VERSIONS[v]\n",
    'mv = cfg["metadata_version"]\n',
    'if version == "1.0.0":\n    pass\n',
    'output_version = "parquet-geo-only"\n',
    'native = wfs_version.startswith("2.")\n',
    'def show(payload):\n    return payload["version"]\n',
    'if ft == "geoparquet_v1":\n    label = "1.x"\n',
    'KINDS = {"geoparquet_v2": "native", "parquet_geo_only": "native"}\n',
    "write(table, out, geoparquet_version=requested)\n",
    'fetch(url, version="2.0.0")\n',
    'def block(v):\n    return {"version": v or "1.1.0", "primary_column": "geometry"}\n',
]


@pytest.mark.parametrize("source", OUTPUT_VERSION_COPIES)
def test_g12_the_output_version_arm_catches_every_copy(tmp_path, source):
    assert arm_hits(_plant(tmp_path, "output_version", source), "output_version"), source


@pytest.mark.parametrize("source", OUTPUT_VERSION_NON_DECISIONS)
def test_g12_the_output_version_arm_leaves_non_decisions_alone(tmp_path, source):
    assert arm_hits(_plant(tmp_path, "output_version", source), "output_version") == [], source


@pytest.mark.parametrize(
    "name", ["ensure_h3_column", "_ensure_h3_column", "ensure_index_column", "ensurecell_column"]
)
def test_g12_g2_index_column_ensure_has_one_owner(tmp_path, name):
    repo = _g2_tree(tmp_path, {"index_copy.py": f"def {name}(x):\n    return x\n"})
    result = _run_owner_defs("--repo", str(repo))
    assert result.returncode == 1 and name in result.stdout, result.stdout


#: Every shape of an ``edges`` decision the G1.edges arm must see.
EDGES_SHAPES = {
    "literal compare": 'def f(e):\n    return e == "spherical"\n',
    "literal tuple": 'ONE_X = ("planar", "spherical")\n',
    "algorithm set": 'ELL = frozenset({"vincenty", "thomas", "andoyer", "karney"})\n',
    "click choice": 'CHOICE = ["spherical", "planar"]\n',
    "key read": 'def f(col):\n    return col["edges"]\n',
    "key get": 'def f(col):\n    return col.get("edges", None)\n',
    "key write": 'def f(col, e):\n    col["edges"] = e\n',
    "key test": 'def f(col):\n    return "edges" in col\n',
    "key filter": 'def f(d):\n    return {k: v for k, v in d.items() if k != "edges"}\n',
    "f-string part": 'def f(n):\n    return f"{n}" + "karney"\n',
    # The first audit's shapes, each passing the arm at 0 before it.
    "dict literal key": 'def f(e):\n    return {"edges": e}\n',
    "dict update": 'def f(d, e):\n    d.update({"edges": e})\n',
    "dict call": "def f(e):\n    return dict(edges=e)\n",
    "geography f-string": 'def f(alg):\n    return f"GEOGRAPHY(OGC:CRS84, {alg})"\n',
    "algorithm f-string": 'def f(a):\n    return f"algorithm={a}"\n',
    "algorithm regex": 'import re\n\nPAT = re.compile(r"algorithm=(\\w+)")\n',
    "case fold compare": "def f(edges, x):\n    return edges.lower() == x\n",
    "uppercase literal": 'ALL = ("SPHERICAL",)\n',
    "edge type member": "import geoarrow.pyarrow as ga\n\nT = ga.EdgeType.SPHERICAL\n",
    "edge type subscript": "import geoarrow.pyarrow as ga\n\n\ndef f(e):\n    return ga.EdgeType[e.upper()]\n",
    "edge type read": "def f(t):\n    return t.edge_type.name.lower()\n",
    # The second audit's shapes.
    "or planar": "from geoparquet_io.core.edges import PLANAR\n\n\ndef f(e):\n    return e or PLANAR\n",
    "not planar": "from geoparquet_io.core.edges import PLANAR\n\n\ndef f(e):\n    return e != PLANAR\n",
    "is spherical": "from geoparquet_io.core import edges\n\n\ndef f(a):\n    return a == edges.SPHERICAL\n",
    "in constants": "from geoparquet_io.core.edges import PLANAR, SPHERICAL\n\n\ndef f(e):\n    return e in (PLANAR, SPHERICAL)\n",
    "aliased edge type": "from geoarrow.pyarrow import EdgeType as ET\n\nT = ET.SPHERICAL\n",
    "geography concat": 'def f(alg):\n    return "GEOGRAPHY(OGC:CRS84, " + alg + ")"\n',
    "casefold": "def f(edges):\n    e = edges.casefold()\n    return e\n",
}

#: A planar centroid cell key, planted where a cell key is built.
CELL_KEY_PLANTS = {
    "geoparquet_io/core/add/some_cells.py": 'def f(g):\n    return f"h3_latlng_to_cell(ST_Y(ST_Centroid({g})), 0, 9)"\n',
    "geoparquet_io/core/partition/some_cells.py": 'SQL = "SELECT ST_Centroid(geometry) FROM t"\n',
    "geoparquet_io/core/process/aggregate/some_cells.py": 'def f(g):\n    return f"ST_Centroid({g})"\n',
    # The IndexSpec driver, where every add/sort/partition cell key is built.
    "geoparquet_io/core/index_ops.py": 'def f(g):\n    return f"ST_Y(ST_Centroid({g}))"\n',
}


@pytest.mark.parametrize("where", sorted(CELL_KEY_PLANTS))
def test_g12_edges_arm_flags_a_planar_cell_key(where, tmp_path):
    target = tmp_path / where
    target.parent.mkdir(parents=True)
    target.write_text(CELL_KEY_PLANTS[where], encoding="utf-8")
    assert arm_hits(tmp_path, "edges"), where


def test_g12_edges_arm_leaves_a_centroid_elsewhere_alone(tmp_path):
    target = tmp_path / "geoparquet_io/core/pmtiles_chunks.py"
    target.parent.mkdir(parents=True)
    target.write_text('def f(g):\n    return f"ST_X(ST_Centroid({g}))"\n', encoding="utf-8")
    assert arm_hits(tmp_path, "edges") == []


@pytest.mark.parametrize("shape", sorted(EDGES_SHAPES))
def test_g12_edges_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "edges", EDGES_SHAPES[shape])
    assert arm_hits(repo, "edges"), shape


#: Every shape of a column-name fold or hand-written suffixer the G1.column_fold
#: arm must see, and the look-alikes it must not.
COLUMN_FOLD_SHAPES = {
    "lower of a column": "def f(col, x):\n    return col.lower() == x\n",
    "upper of a field": "def f(field_name):\n    return field_name.upper()\n",
    "casefold of a column": "def f(column):\n    return column.casefold()\n",
    "attribute": "def f(spec):\n    return spec.column.lower()\n",
    "subscript": "def f(columns):\n    return columns[0].lower()\n",
    "str() wrapped": "def f(col):\n    return str(col).lower()\n",
    "comprehension target": (
        "def f(schema_rows, want):\n    return [n for n, _ in schema_rows if n.lower() == want]\n"
    ),
    "for target": (
        "def f(columns, want):\n    for c in columns:\n        if c.lower() == want:\n"
        "            return c\n"
    ),
    "set of folded": "def f(cols):\n    return {c.lower() for c in cols}\n",
    "while suffixer": (
        "def f(base, taken):\n    name = base\n    n = 0\n    while name in taken:\n"
        '        n += 1\n        name = f"{base}_{n}"\n    return name\n'
    ),
    "while on a fold": (
        "def f(base, taken):\n    name = base\n    n = 0\n    while name.lower() in taken:\n"
        '        n += 1\n        name = f"{base}_{n}"\n    return name\n'
    ),
    "for suffixer": (
        "def f(base, taken):\n    for i in range(1, 100):\n"
        '        cand = f"{base}_{i}"\n        if cand not in taken:\n            return cand\n'
    ),
    "loop over names": "def f(names, want):\n    return [n for n in names if n.lower() == want]\n",
    "for over names": (
        "def f(names, want):\n    for n in names:\n        if n.lower() == want:\n"
        "            return n\n"
    ),
    "lower map": "def f(names):\n    return {n.lower(): n for n in names}\n",
    "str.lower call": "def f(col):\n    return str.lower(col)\n",
    "map str.lower": "def f(columns):\n    return list(map(str.lower, columns))\n",
    "maketrans table": (
        "import string\n\nTABLE = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)\n"
    ),
    "sql lower": (
        'def f(path):\n    return f"SELECT name FROM parquet_schema({path}) WHERE lower(name) = 1"\n'
    ),
    "sql upper of a column": 'Q = "SELECT UPPER(column_name) FROM t"\n',
    "three-part f-string suffix": (
        "def f(base, taken):\n    n = 0\n    name = base\n    while name in taken:\n"
        '        n += 1\n        name = f"{base}_{n}_{n}"\n    return name\n'
    ),
    "joined f-string suffix": (
        "def f(base, taken):\n    n = 0\n    name = base\n    while name in taken:\n"
        '        n += 1\n        name = f"{base}{n}"\n    return name\n'
    ),
    "concatenated suffix": (
        "def f(base, taken):\n    n = 0\n    name = base\n    while name in taken:\n"
        '        n += 1\n        name = base + "_" + str(n)\n    return name\n'
    ),
    "underscore padding": (
        'def f(idx, geom):\n    while idx.lower() == geom.lower():\n        idx += "_"\n'
        "    return idx\n"
    ),
    "name receiver in a column function": (
        "def f(name, column_names):\n    return [c for c in column_names if c == name.lower()]\n"
    ),
    "requested receiver": ("def f(requested, columns):\n    return requested.lower() in columns\n"),
    "chained receiver": (
        "def f(field):\n    return field.strip().split(' ')[0].strip('\"').lower()\n"
    ),
    "str() chain": "def f(col):\n    return str(col).strip().lower()\n",
    "fold map": "from m import fold\n\ndef f(names):\n    return {fold(n): n for n in names}\n",
    "fold subscript map": (
        "from m import fold\n\ndef f(names):\n    out = {}\n    for n in names:\n"
        "        out[fold(n)] = n\n    return out\n"
    ),
    "fold setdefault map": (
        "from m import fold\n\ndef f(names):\n    out = {}\n    for n in names:\n"
        "        out.setdefault(fold(n), n)\n    return out\n"
    ),
    "exact schema membership": (
        "def f(schema, bbox_column_name):\n    return bbox_column_name in schema.names\n"
    ),
    "exact table membership": (
        "def f(table, column_name):\n    return column_name not in table.column_names\n"
    ),
    "loop target not in schema.names": (
        "def f(table, column_list):\n    for col in column_list:\n"
        "        if col not in table.column_names:\n            raise ValueError(col)\n"
    ),
    "loop target not in a column list": (
        "def f(existing_columns, column_list):\n    for col in column_list:\n"
        "        if col not in existing_columns:\n            raise ValueError(col)\n"
    ),
    "set difference": (
        "def f(requested_cols, all_columns):\n    return set(requested_cols) - set(all_columns)\n"
    ),
    "comprehension filtered by exclusion": (
        "def f(all_schema_cols, exclude_list):\n"
        "    return [c for c in all_schema_cols if c not in exclude_list]\n"
    ),
    "schema name equals the typed name": (
        "def f(schema_info, column_name):\n"
        '    return [col for col in schema_info if col.get("name") == column_name]\n'
    ),
    "parameter named column": ("def f(table, column):\n    return column in table.column_names\n"),
    "exclusion over table.column_names": (
        "def f(table, exclude_columns):\n"
        "    return [c for c in table.column_names if c not in exclude_columns]\n"
    ),
    "exclusion over schema.names": (
        "def f(schema, exclude_list):\n    return [c for c in schema.names if c not in exclude_list]\n"
    ),
    "exclusion over a dict's items": (
        "def f(edges_by_col, exclude_list):\n"
        "    return {k: v for k, v in edges_by_col.items() if k not in exclude_list}\n"
    ),
    "name-read inequality continue": (
        "def f(schema_info, geom_col):\n    for col in schema_info:\n"
        '        if col.get("name") != geom_col:\n            continue\n        return col\n'
    ),
    "name-read equality walk": (
        "def f(schema_info, geom_col):\n    for col in schema_info:\n"
        '        if col.get("name") == geom_col:\n            return col\n'
    ),
    "name-read in a local, then compared": (
        "def f(schema_info, geometry_col):\n    for col in schema_info:\n"
        '        name = col.get("name", "")\n        if name != geometry_col:\n'
        "            continue\n        return col\n"
    ),
    "name-read set form": (
        "def f(schema_info, columns):\n"
        '    return [col["name"] for col in schema_info if col["name"] not in columns]\n'
    ),
    "name-read dict form": (
        "def f(schema_info):\n"
        '    return {col["name"]: col.get("logical_type") for col in schema_info}\n'
    ),
    "name-read dict store": (
        "def f(schema_info):\n    out = {}\n    for col in schema_info:\n"
        '        out[col["name"]] = col\n    return out\n'
    ),
    "name-read through enumerate": (
        "def f(schema_info, columns):\n    for i, col in enumerate(schema_info):\n"
        '        if col["name"] in columns:\n            return i\n'
    ),
    "name-read over a listing held in a local": (
        "from m import get_schema_info\n\n"
        "def f(path, geom_col):\n    rows = get_schema_info(path)\n    for col in rows:\n"
        '        if col.get("name") == geom_col:\n            return col\n'
    ),
    "type-named loop target": (
        "def f(columns):\n    for col_type in columns:\n        yield col_type.lower()\n"
    ),
}


COLUMN_FOLD_NEAR_MISSES = {
    "a type": "def f(col_type):\n    return col_type.upper()\n",
    "a path suffix": "def f(path):\n    return path.suffix.lower()\n",
    "a codec": "def f(codec):\n    return codec.lower()\n",
    "a name that says nothing": "def f(name):\n    return name.lower()\n",
    "a one-shot suffix": 'def f(prefix, v):\n    base = f"{prefix}_{v}"\n    return base in {"a"}\n',
    "a loop over plain names": "def f(items):\n    return [i.lower() for i in items]\n",
    "a resolved geometry name": (
        "def f(table, geometry_column):\n    return geometry_column in table.column_names\n"
    ),
    "a type unpacked beside a name": (
        "def f(schema_rows):\n    return [(n, col_type.upper()) for n, col_type in schema_rows]\n"
    ),
    "an exact membership on a literal": ("def f(schema):\n    return 'id' in schema.names\n"),
    "a resolved name compared to a described one": (
        "def f(usable_columns, primary_geom_col):\n"
        '    return [col["name"] == primary_geom_col for col in usable_columns]\n'
    ),
    "a walk over the owner's root columns": (
        "from geoparquet_io.core.parquet_schema import root_schema_columns\n\n"
        "def f(schema_info, columns):\n"
        '    return [c for c in root_schema_columns(schema_info) if c["name"] not in columns]\n'
    ),
    "a walk over root columns held in a local": (
        "from geoparquet_io.core.parquet_schema import root_schema_columns\n\n"
        "def f(schema_info, columns):\n    rows = root_schema_columns(schema_info)\n"
        '    return [c for c in rows if c["name"] not in columns]\n'
    ),
    "a schema name read that is only listed": (
        'def f(schema_info):\n    return [col["name"] for col in schema_info]\n'
    ),
    "a table's own name": "def f(table):\n    return table.name.lower()\n",
    "sql lower of a path": 'Q = "SELECT lower(path) FROM t"\n',
    "a fold of a constant": "from m import fold\n\nKNOWN = {fold('A'): 1}\n",
    "the owner's lookups": (
        "from geoparquet_io.core.column_selection import matching_columns, unique_name\n\n"
        "def f(c, cols, taken):\n    return matching_columns(c, cols), unique_name(c, taken)\n"
    ),
}


@pytest.mark.parametrize("shape", sorted(COLUMN_FOLD_SHAPES))
def test_g12_column_fold_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "column_fold", COLUMN_FOLD_SHAPES[shape])
    assert arm_hits(repo, "column_fold"), shape


def _plant_in(tmp_path: Path, relative: str, source: str) -> Path:
    target = tmp_path / relative
    target.parent.mkdir(parents=True)
    target.write_text(source, encoding="utf-8")
    return tmp_path


def test_g12_the_schema_walk_owner_table_names_real_modules():
    owners = _schema_walk_owners()
    assert owners, "[G1.column_fold_walk_owners] is missing"
    for path in owners:
        assert (REPO / path).exists(), path


def test_g12_column_fold_owner_of_the_schema_walk_may_walk(tmp_path):
    walk = (
        "def f(schema_info, name):\n    for col in schema_info:\n"
        '        if col.get("name") == name:\n            return col\n'
    )
    repo = _plant_in(tmp_path, "geoparquet_io/core/parquet_schema.py", walk)
    assert arm_hits(repo, "column_fold") == []


@pytest.mark.parametrize(
    "source",
    [
        "def f(col, x):\n    return col.lower() == x\n",
        (
            "def f(base, taken):\n    n = 0\n    name = base\n    while name in taken:\n"
            '        n += 1\n        name = f"{base}_{n}"\n    return name\n'
        ),
        "def f(table, column):\n    return column in table.column_names\n",
    ],
    ids=["fold", "suffix loop", "exact membership"],
)
def test_g12_column_fold_owner_of_the_schema_walk_does_not_own_folds(source, tmp_path):
    repo = _plant_in(tmp_path, "geoparquet_io/core/parquet_schema.py", source)
    assert arm_hits(repo, "column_fold"), source


@pytest.mark.parametrize("shape", sorted(COLUMN_FOLD_NEAR_MISSES))
def test_g12_column_fold_arm_passes_its_look_alikes(shape, tmp_path):
    repo = _plant(tmp_path, "column_fold", COLUMN_FOLD_NEAR_MISSES[shape])
    assert arm_hits(repo, "column_fold") == [], shape


@pytest.mark.parametrize(
    ("module", "key", "flagged"),
    [
        ("crs_utils.py", "crs", False),
        ("crs_utils.py", "covering", True),
        ("edges.py", "orientation", False),
        ("edges.py", "bbox", True),
        ("some_module.py", "crs", True),
    ],
)
def test_g12_an_entry_key_owner_edits_only_its_listed_keys(tmp_path, module, key, flagged):
    """``[G1.geo_compose_entry_key_owners]`` excuses a listed key in its module only."""
    target = tmp_path / "geoparquet_io" / "core" / module
    target.parent.mkdir(parents=True)
    target.write_text(f"def f(col_meta, v):\n    col_meta[{key!r}] = v\n", encoding="utf-8")
    assert bool(arm_hits(tmp_path, "geo_compose")) is flagged


def test_g12_the_entry_key_owner_table_names_real_modules():
    owners = _entry_key_owners()
    assert owners, "[G1.geo_compose_entry_key_owners] is missing"
    for path, keys in owners.items():
        assert (REPO / path).exists(), path
        assert keys, path


def test_g12_geo_compose_neutral_comprehension_primary_store(tmp_path):
    source = (
        "def f(payload):\n    result = {k: v for k, v in payload.items()}\n"
        '    result["primary_column"] = "shape"\n    return result\n'
    )
    assert arm_hits(_plant(tmp_path, "geo_compose", source), "geo_compose")


def test_g12_pylint_missing_fails(tmp_path):
    # A fresh venv has no pylint; its interpreter is also used by the runner.
    import venv

    venv.EnvBuilder(with_pip=False, symlinks=sys.platform != "win32").create(tmp_path / "empty")
    result = subprocess.run(
        [
            str(
                tmp_path
                / ("empty/Scripts/python.exe" if sys.platform == "win32" else "empty/bin/python")
            ),
            str(CHECK_PYLINT_DUPLICATES),
            "--repo",
            str(REPO),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    assert "pylint failed to run" in result.stderr


# --- guard: version-dependent facts are read in the owner only ---------------------


def cap__owner_only_reads(path: Path, root: Path = REPO) -> list[str]:
    """``.core_geometry`` reads and ``hasattr``/``getattr(duckdb, ...)`` feature probes."""
    tree = parse(path).tree
    found = []
    for node in walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "core_geometry":
            found.append(f"{path.relative_to(root).as_posix()}:{node.lineno} core_geometry")
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in ("hasattr", "getattr")
            and node.args
            and isinstance(node.args[0], ast.Name)
            and node.args[0].id == "duckdb"
        ):
            found.append(
                f"{path.relative_to(root).as_posix()}:{node.lineno} {node.func.id}(duckdb)"
            )
    return sorted(found)


def test_cap_version_dependent_facts_are_decided_by_the_owner():
    """Auto spatial resolves in ``resolve_load_spatial``; no module probes ``duckdb`` itself."""
    found = [
        site
        for path in sorted(PACKAGE.rglob("*.py"))
        if path.resolve() != OWNER.resolve()
        for site in cap__owner_only_reads(path)
    ]
    assert not found, "decide these in core/duckdb_utils.py:\n  " + "\n  ".join(found)


def test_cap_owner_only_guard_sees_both_shapes(tmp_path):
    module = tmp_path / "rogue.py"
    module.write_text(
        "import duckdb\n"
        "from geoparquet_io.core.duckdb_utils import duckdb_capabilities\n"
        "A = not duckdb_capabilities().core_geometry\n"
        "B = hasattr(duckdb, 'HTTPException')\n",
        encoding="utf-8",
    )
    assert cap__owner_only_reads(module, root=tmp_path) == [
        "rogue.py:3 core_geometry",
        "rogue.py:4 hasattr(duckdb)",
    ]


# --- guard: one parser, one formatter, one SET ----------------------------------

size_SIZING = PACKAGE / "core" / "sizing.py"
size_SET_OWNERS = {PACKAGE / "core" / "duckdb_utils.py", PACKAGE / "core" / "memory_limits.py"}


def size__size_function_defs(tree: ast.AST) -> list[int]:
    return [
        node.lineno
        for node in walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name.lstrip("_").startswith(
            ("parse_size", "format_size", "format_memory_limit", "displayed_size", "nudged_size")
        )
    ]


def size__size_regexes(tree: ast.AST) -> list[int]:
    """``re.compile`` of a pattern that spells a size unit (``KiB``, ``MB``...)."""
    return [
        node.lineno
        for node in walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "compile"
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
        and ("iB" in node.args[0].value or "MB" in node.args[0].value.upper().replace("\\", ""))
    ]


def size__set_memory_limit_literals(tree: ast.AST) -> list[int]:
    """String literals that issue ``SET memory_limit`` (docstrings that mention it do not)."""
    docstrings = {
        id(node.value)
        for node in walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
    }
    return [
        node.lineno
        for node in walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in docstrings
        and "set memory_limit" in node.value.lower()
    ]


def size__violations(root: Path = PACKAGE) -> list[str]:
    found = []
    for path in sorted(root.rglob("*.py")):
        tree = parse(path).tree
        rel = path.relative_to(root).as_posix()
        if path.resolve() != size_SIZING.resolve():
            found += [f"{rel}:{n} size parser/formatter" for n in size__size_function_defs(tree)]
            found += [f"{rel}:{n} size grammar" for n in size__size_regexes(tree)]
        if path.resolve() not in {p.resolve() for p in size_SET_OWNERS}:
            found += [f"{rel}:{n} SET memory_limit" for n in size__set_memory_limit_literals(tree)]
    return found


def test_size_one_parser_one_formatter_one_set():
    found = size__violations()
    assert not found, (
        "size parsing/formatting belongs in core/sizing.py and SET memory_limit in "
        "duckdb_utils/memory_limits:\n  " + "\n  ".join(found)
    )


def test_size_guard_catches_both_patterns(tmp_path):
    (tmp_path / "rogue.py").write_text(
        '"""Docs may say SET memory_limit."""\n'
        "def _parse_size(t):\n    return 1\n\n"
        "def f(con, v):\n    con.execute(f\"SET memory_limit = '{v}'\")\n"
        "import re\nR = re.compile(r'^(\\d+) ([KMG]iB)$')\n"
        "def _displayed_size_max(t):\n    return t\n",
        encoding="utf-8",
    )
    assert size__violations(tmp_path) == [
        "rogue.py:2 size parser/formatter",
        "rogue.py:9 size parser/formatter",
        "rogue.py:8 size grammar",
        "rogue.py:6 SET memory_limit",
    ]


# --- guard: one place applies a memory limit and its thread cap -------------------

size_LIMIT_APPLIER = "core/duckdb_utils.py:_apply_memory_limit"
# Where the setting name is a variable on purpose: the SET primitive and the
# save/restore/pin trio that move any setting a write overrides.
size_SETTING_PRIMITIVES = {
    "core/duckdb_utils.py:_set_setting",
    "core/duckdb_utils.py:restore_duckdb_settings",
    "core/duckdb_utils.py:pin_duckdb_settings",
}


def size__limit_setters(path: Path, root: Path) -> set[str]:
    """``path:function`` for every function that SETs ``memory_limit`` or ``threads``."""
    tree = parse(path).tree
    docstrings = {
        id(node.value)
        for node in walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
    }

    def sets_a_limit(node: ast.AST) -> bool:
        if isinstance(node, ast.JoinedStr):
            # f"SET {name} = ..." -- a setting named by a variable can be either limit.
            parts = node.values
            return any(
                isinstance(a, ast.Constant)
                and isinstance(a.value, str)
                and re.search(r"(?<![A-Za-z_])SET\s+$", a.value, re.IGNORECASE) is not None
                and isinstance(b, ast.FormattedValue)
                for a, b in zip(parts, parts[1:], strict=False)
            )
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            text = node.value.lower()
            return id(node) not in docstrings and (
                "set memory_limit" in text or "set threads" in text
            )
        return (
            isinstance(node, ast.Call)
            and getattr(node.func, "id", getattr(node.func, "attr", None)) == "_set_setting"
            and len(node.args) >= 2
            and (
                not isinstance(node.args[1], ast.Constant)
                or node.args[1].value in ("memory_limit", "threads")
            )
        )

    rel = path.relative_to(root).as_posix()
    return {
        f"{rel}:{func.name}"
        for func in walk(tree)
        if isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(sets_a_limit(node) for node in ast.walk(func))
    }


def size__all_limit_setters(root: Path = PACKAGE) -> set[str]:
    return {site for path in sorted(root.rglob("*.py")) for site in size__limit_setters(path, root)}


def test_size_memory_limit_and_thread_cap_are_applied_in_one_place():
    """The connection default, a scoped write and an open connection share one apply step."""
    assert size__all_limit_setters() == {size_LIMIT_APPLIER, *size_SETTING_PRIMITIVES}


def test_size_limit_setter_guard_sees_each_spelling(tmp_path):
    (tmp_path / "rogue.py").write_text(
        '"""SET memory_limit in prose is fine."""\n'
        "def a(con, v):\n    con.execute(f\"SET memory_limit = '{v}'\")\n"
        "def b(con, n):\n    con.execute(f'SET threads = {n}')\n"
        "def c(con, n):\n    _set_setting(con, 'threads', n)\n"
        "def d(con):\n    con.execute('SET preserve_insertion_order = false')\n"
        'def e(con, key, v):\n    con.execute(f"SET {key} = {v}")\n'
        "def f(con, key, v):\n    _set_setting(con, key, v)\n"
        "def g(con, v):\n    _set_setting(con, 'preserve_insertion_order', v)\n",
        encoding="utf-8",
    )
    assert size__all_limit_setters(tmp_path) == {
        "rogue.py:a",
        "rogue.py:b",
        "rogue.py:c",
        "rogue.py:e",
        "rogue.py:f",
    }


# --- guards ---------------------------------------------------------------------------

#: A schema probe: ``LIMIT 0``, ``DESCRIBE``, or a ``TYPEOF(col)`` that reads a row for its type.
query__PROBE_SQL = re.compile(r"\bLIMIT\s+0\b|\bDESCRIBE\b|\b(?i:typeof)\s*\(")

#: The probe owner's own functions: the only code allowed to spell a schema probe. The last
#: two handle VARIANT columns, which a plain probe cannot export.
query_PROBE_OWNER = "geoparquet_io/core/duckdb_utils.py"
query_PROBE_OWNER_FUNCTIONS = frozenset(
    {"describe_query", "query_schema", "_query_schema_without_variant", "variant_columns"}
)

#: ``LIMIT 0`` / ``DESCRIBE`` literals left outside the owner functions, per file. May only
#: go down: a routed site lowers its file's number in the same commit.

#: A Parquet logical type read as a string, as DuckDB or PyArrow renders it, or a bare family
#: name used as a prefix or substring test. Comparing an owner's *label* is not a probe.
query__NATIVE_PROBE = re.compile(r"(?<!ST_)Geo(?:graphy|metry)Type|^Geo(?:graphy|metry)\\?\(")
query__FAMILIES = frozenset({"Geometry", "Geography"})

#: Native-type string probes left outside ``duckdb_metadata.py``. May only go down.

#: Tests of a DuckDB type name for GEOMETRY outside the owners, such as ``"GEOMETRY" in t``.
#: Call ``duckdb_utils.parse_duckdb_geo_type``; comparing its answer is allowed.

query__GEO_TYPE_OWNERS = frozenset(
    {"native_geo_type", "parse_duckdb_geo_type", "is_native_geo_column"}
)


def query__docstring_ids(tree: ast.AST) -> set[int]:
    return {
        id(node.value)
        for node in walk(tree)
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
    }


def query__string_literals(tree: ast.AST, skip: set[int] = frozenset()):
    docstrings = query__docstring_ids(tree)
    for node in walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) not in docstrings and id(node) not in skip:
                yield node


def query__owner_function_nodes(tree: ast.AST, names: frozenset[str]) -> set[int]:
    return {
        id(sub)
        for func in walk(tree)
        if isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)) and func.name in names
        for sub in ast.walk(func)
    }


def query__modules(root: Path):
    for path in sorted(root.rglob("*.py")):
        yield path.relative_to(root.parent).as_posix(), parse(path).tree


def query__probe_counts(root: Path = PACKAGE) -> Counter:
    counts: Counter = Counter()
    owner = query_PROBE_OWNER.split("/", 1)[1]
    for rel, tree in query__modules(root):
        skip = (
            query__owner_function_nodes(tree, query_PROBE_OWNER_FUNCTIONS)
            if rel.split("/", 1)[1] == owner
            else set()
        )
        counts[rel] += sum(
            1 for n in query__string_literals(tree, skip) if query__PROBE_SQL.search(n.value)
        )
    return +counts


def query__consts(node: ast.AST) -> list[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, ast.Tuple):
        return [v for e in node.elts for v in query__consts(e)]
    return []


query__MEMBERSHIP = (ast.In, ast.NotIn)  # codespell:ignore


def query__prefix_or_substring_tests(tree: ast.AST, wanted) -> int:
    """``x.startswith(c)`` / ``x.endswith(c)`` / ``c in x`` with a constant ``c`` in ``wanted``."""
    found = 0
    for node in walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in ("startswith", "endswith")
        ):
            found += any(wanted(c) for a in node.args for c in query__consts(a))
        elif isinstance(node, ast.Compare) and any(
            isinstance(op, query__MEMBERSHIP) for op in node.ops
        ):
            found += any(wanted(c) for c in query__consts(node.left))
    return found


def query__native_counts(root: Path = PACKAGE) -> Counter:
    counts: Counter = Counter()
    for rel, tree in query__modules(root):
        if rel.endswith("/duckdb_metadata.py"):
            continue
        counts[rel] += sum(
            1 for n in query__string_literals(tree) if query__NATIVE_PROBE.search(n.value)
        )
        counts[rel] += query__prefix_or_substring_tests(tree, query__FAMILIES.__contains__)
        if any(
            isinstance(n, ast.FunctionDef) and n.name == "_is_geography_column" for n in walk(tree)
        ):
            counts[f"{rel}::_is_geography_column"] += 1
    return +counts


def query__owner_names(tree: ast.AST) -> set[str]:
    """The geo-type owners' names in this module, ``import ... as`` aliases included."""
    return query__GEO_TYPE_OWNERS | {
        alias.asname
        for node in walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
        if alias.name in query__GEO_TYPE_OWNERS and alias.asname
    }


def query__owner_answers(tree: ast.AST, owners: set[str]) -> set[str]:
    """Names bound straight from a geo-type owner call (``parsed = parse_duckdb_geo_type(t)``)."""
    return {
        target.id
        for node in walk(tree)
        if isinstance(node, ast.Assign) and query__is_owner_call(node.value, owners, set())
        for target in node.targets
        if isinstance(target, ast.Name)
    }


def query__is_owner_call(node: ast.AST, owners: set[str], answers: set[str]) -> bool:
    if isinstance(node, ast.Subscript):
        node = node.value
    if isinstance(node, ast.Name):
        return node.id in answers
    if isinstance(node, ast.Call):
        func = node.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
        return name in owners
    return False


def query__duckdb_geo_type_checks(tree: ast.AST) -> int:
    owners = query__owner_names(tree)
    answers = query__owner_answers(tree, owners)
    found = query__prefix_or_substring_tests(tree, "GEOMETRY".__eq__)
    for node in walk(tree):
        if not isinstance(node, ast.Compare) or not any(
            isinstance(op, (ast.Eq, ast.NotEq)) for op in node.ops
        ):
            continue
        operands = [node.left, *node.comparators]
        if any(c == "GEOMETRY" for x in operands for c in query__consts(x)) and not any(
            query__is_owner_call(x, owners, answers) for x in operands
        ):
            found += 1
    return found


#: The DuckDB type-name owner's own functions, the only code that may spell the test.
query_GEO_TYPE_OWNER_FUNCTIONS = frozenset(
    {"parse_duckdb_geo_type", "duckdb_type_is_geometry", "duckdb_type_contains_geometry"}
)


def query__without_functions(tree: ast.AST, names: frozenset[str]) -> ast.AST:
    """*tree* with the named top-level functions dropped."""
    kept = [
        n
        for n in getattr(tree, "body", [])
        if not (isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) and n.name in names)
    ]
    return ast.Module(body=kept, type_ignores=[])


def query__duckdb_geo_type_counts(root: Path = PACKAGE) -> Counter:
    owner = query_PROBE_OWNER.split("/", 1)[1]
    return +Counter(
        {
            rel: query__duckdb_geo_type_checks(
                query__without_functions(tree, query_GEO_TYPE_OWNER_FUNCTIONS)
                if rel.split("/", 1)[1] == owner
                else tree
            )
            for rel, tree in query__modules(root)
            if not rel.endswith("/duckdb_metadata.py")
        }
    )


def test_query_guards_catch_new_copies(tmp_path):
    pkg = tmp_path / "pkg"
    (pkg / "core").mkdir(parents=True)
    (pkg / "rogue.py").write_text(
        '"""DESCRIBE in a docstring is fine."""\n'
        "def _is_geography_column(rows, col):\n"
        '    return "GeographyType" in rows[col]\n\n'
        "def pa_native(t):\n"
        '    return str(t).startswith(("Geometry", "Geography"))\n\n'
        "def pa_regex(t):\n"
        '    return re.match("Geography\\\\(.*algorithm=(\\\\w+)", t)\n\n'
        "def cols(con, src):\n"
        '    return con.execute(f"SELECT * FROM {src} LIMIT 0").description\n\n'
        "def col_type(con, src, c):\n"
        '    return con.execute(f"SELECT typeof({c}) FROM {src} LIMIT 1").fetchone()\n\n'
        "def is_geom(t):\n"
        '    return t.upper() == "GEOMETRY" or t.startswith("GEOMETRY") or "GEOMETRY" in t\n',
        encoding="utf-8",
    )
    # Near-misses: comparing an owner's answer or a decided label is not a probe.
    (pkg / "clean.py").write_text(
        "from x.duckdb_metadata import parse_duckdb_geo_type as parse_type\n\n"
        "def f(t, lt, info):\n"
        "    parsed = parse_type(t)\n"
        '    a = parsed[0] == "GEOMETRY"\n'
        '    b = native_geo_type(lt) != "GEOMETRY"\n'
        '    c = info["logical_type"] == "Geography"\n'
        '    return a, b, c, "geometry" in info\n',
        encoding="utf-8",
    )
    # The owner's probe functions may spell the probe; any other function there may not.
    (pkg / "core" / "duckdb_utils.py").write_text(
        "def describe_query(con, sql):\n"
        '    return con.execute(f"DESCRIBE ({sql})").fetchall()\n\n'
        "def query_schema(con, sql):\n"
        '    return con.sql(f"SELECT * FROM ({sql}) LIMIT 0")\n\n'
        "def _wrap(con, q):\n"
        '    return con.execute(f"DESCRIBE ({q})").fetchall()\n\n'
        "def duckdb_type_contains_geometry(t):\n"
        '    return "GEOMETRY" in t\n\n'
        "def _wkb(t):\n"
        '    return t.startswith("GEOMETRY")\n',
        encoding="utf-8",
    )
    assert dict(query__probe_counts(pkg)) == {"pkg/rogue.py": 2, "pkg/core/duckdb_utils.py": 1}
    assert dict(query__native_counts(pkg)) == {
        "pkg/rogue.py": 3,
        "pkg/rogue.py::_is_geography_column": 1,
    }
    assert dict(query__duckdb_geo_type_counts(pkg)) == {
        "pkg/rogue.py": 3,
        "pkg/core/duckdb_utils.py": 1,
    }


#: Where text reaches the user uncleaned. ``warn``/``error`` are not here, because the logging
#: layer (``logging_config``) cleans once.
exception_REPORTERS = {
    "echo",
    "print",
    "ClickException",
    "BadParameter",
    "UsageError",
    "could_not_run",
}
#: Parameter names / annotations that mean "this function was handed an exception".
exception_EXCEPTION_PARAMS = {"e", "exc", "err", "error", "exception"}
exception_EXCEPTION_ANNOTATIONS = {"Exception", "BaseException"}
#: Attributes of a gpio error that its constructor already cleaned.
exception_CLEAN_ATTRS = {"reason", "message"}
# `type(e)` names a class, not text the exception carries.
exception_SANITIZERS = {
    "sanitize_url_for_logging",
    "clean_error_text",
    "error_text",
    "type",
}

#: ``relative path:function`` -> reason the exception text is safe to print.


def exception__names(node: ast.AST) -> set[str]:
    return {n.id for n in ast.walk(node) if isinstance(n, ast.Name)}


def exception__call_name(call: ast.Call) -> str | None:
    func = call.func
    if isinstance(func, ast.Attribute):
        return func.attr
    if isinstance(func, ast.Name):
        return func.id
    return None


def exception__wrapped(arg: ast.AST, trusted: frozenset[str] = frozenset()) -> ast.AST:
    """The argument minus every cleaned subtree: ``sanitize_*`` and ``clean_error_text`` calls.
    ``.reason``/``.message`` are clean only on a gpio error, not on e.g. ``URLError.reason``.
    """

    class _Strip(ast.NodeTransformer):
        def visit_Call(self, node):  # noqa: N802
            if exception__call_name(node) in exception_SANITIZERS:
                return ast.Constant(value="")
            return self.generic_visit(node)

        def visit_Attribute(self, node):  # noqa: N802
            if (
                node.attr in exception_CLEAN_ATTRS
                and isinstance(node.value, ast.Name)
                and node.value.id in trusted
            ):
                return ast.Constant(value="")
            return self.generic_visit(node)

    import copy

    return _Strip().visit(copy.deepcopy(arg))


def exception__reports(
    node: ast.AST,
    names: set[str],
    scope: str,
    found: list[tuple[str, int]],
    trusted: frozenset[str] = frozenset(),
) -> None:
    for call in (n for n in ast.walk(node) if isinstance(n, ast.Call)):
        if exception__call_name(call) not in exception_REPORTERS:
            continue
        args = [*call.args, *(k.value for k in call.keywords)]
        if any(names & exception__names(exception__wrapped(a, trusted)) for a in args):
            found.append((scope, call.lineno))


def exception__exception_params(func: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    names = set()
    for arg in [*func.args.args, *func.args.kwonlyargs, *func.args.posonlyargs]:
        annotation = ast.unparse(arg.annotation) if arg.annotation else ""
        if arg.arg in exception_EXCEPTION_PARAMS or any(
            t in annotation for t in exception_EXCEPTION_ANNOTATIONS
        ):
            names.add(arg.arg)
    return names


@functools.lru_cache(maxsize=1)
def exception__gpio_error_names() -> frozenset[str]:
    """Names of ``GeoParquetError`` and every subclass defined in the package.
    Read on first use, not at import: collecting this module parses nothing."""
    bases: dict[str, set[str]] = {}
    for path in PACKAGE.rglob("*.py"):
        for node in walk(parse(path).tree):
            if isinstance(node, ast.ClassDef):
                bases.setdefault(node.name, set()).update(
                    b.id if isinstance(b, ast.Name) else b.attr
                    for b in node.bases
                    if isinstance(b, (ast.Name, ast.Attribute))
                )
    known = {"GeoParquetError"}
    grew = True
    while grew:
        grew = False
        for name, parents in bases.items():
            if name not in known and parents & known:
                known.add(name)
                grew = True
    return frozenset(known)


def exception__is_gpio_error(handler_type: ast.expr | None) -> bool:
    """Whether an ``except`` clause names only gpio error classes."""
    if handler_type is None:
        return False
    nodes = handler_type.elts if isinstance(handler_type, ast.Tuple) else [handler_type]
    names = [n.id if isinstance(n, ast.Name) else getattr(n, "attr", "") for n in nodes]
    return bool(names) and all(name in exception__gpio_error_names() for name in names)


def exception_unsanitized_reports(source: str | ast.Module) -> list[tuple[str, int]]:
    """``(enclosing function, line)`` for each raw-exception report in ``source``.
    Sees an ``except ... as e`` body that reports ``e``, and a function handed an exception.
    """
    tree = ast.parse(source) if isinstance(source, str) else source
    found: list[tuple[str, int]] = []

    def visit(node: ast.AST, scope: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = scope
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                inner = child.name
                names = exception__exception_params(child)
                if names:
                    exception__reports(child, names, inner, found)
            if isinstance(child, ast.ExceptHandler) and child.name:
                trusted = (
                    frozenset({child.name}) if exception__is_gpio_error(child.type) else frozenset()
                )
                for stmt in child.body:
                    exception__reports(stmt, {child.name}, scope, found, trusted)
            visit(child, inner)

    visit(tree, "<module>")
    return sorted(set(found))


def test_exception_the_detector_flags_a_raw_report_and_passes_a_sanitized_one():
    raw = (
        "def f():\n    try:\n        g()\n    except OSError as e:\n        click.echo(f'x {e}')\n"
    )
    safe = (
        "def f():\n    try:\n        g()\n    except OSError as e:\n"
        "        click.echo(f'x {clean_error_text(str(e))}')\n"
    )
    assert exception_unsanitized_reports(raw) == [("f", 5)]
    assert exception_unsanitized_reports(safe) == []


def test_exception_the_detector_flags_a_click_error_built_from_an_exception_argument():
    """No ``except`` body here: the helper is handed the exception."""
    by_name = "def to_click(exc):\n    return click.ClickException(exc.args[0])\n"
    by_annotation = "def to_click(problem: Exception):\n    raise click.UsageError(str(problem))\n"
    clean = "def to_click(exc):\n    return click.ClickException(clean_error_text(str(exc)))\n"
    assert exception_unsanitized_reports(by_name) == [("to_click", 2)]
    assert exception_unsanitized_reports(by_annotation) == [("to_click", 2)]
    assert exception_unsanitized_reports(clean) == []


def test_exception_the_detector_trusts_cleaned_attributes_only_on_a_gpio_error():
    gpio = (
        "def f():\n    try:\n        g()\n    except InvalidParameterError as exc:\n"
        "        raise click.BadParameter(exc.reason)\n"
    )
    url_error = (
        "def f():\n    try:\n        g()\n    except URLError as exc:\n"
        "        raise click.BadParameter(exc.reason)\n"
    )
    by_param = "def f(exc):\n    return click.BadParameter(exc.reason)\n"
    assert exception_unsanitized_reports(gpio) == []
    assert exception_unsanitized_reports(url_error) == [("f", 5)]
    assert exception_unsanitized_reports(by_param) == [("f", 2)]


def test_exception_the_detector_flags_could_not_run_fed_a_raw_exception():
    raw = "def f():\n    try:\n        g()\n    except Exception as e:\n        return could_not_run('x', str(e))\n"
    assert exception_unsanitized_reports(raw) == [("f", 5)]


def _find_schema_probe(m):
    skip = (
        query__owner_function_nodes(m.tree, query_PROBE_OWNER_FUNCTIONS)
        if m.path == query_PROBE_OWNER
        else set()
    )
    for n in query__string_literals(m.tree, skip):
        if query__PROBE_SQL.search(n.value):
            yield m.hit(n)


def _find_native_probe(m):
    for n in query__string_literals(m.tree):
        if query__NATIVE_PROBE.search(n.value):
            yield m.hit(n)
    for n in walk(m.tree):
        if isinstance(n, ast.FunctionDef) and n.name == "_is_geography_column":
            yield m.hit(n)
        if isinstance(n, (ast.Call, ast.Compare)):
            count = query__prefix_or_substring_tests(
                ast.Module(body=[ast.Expr(value=n)], type_ignores=[]), query__FAMILIES.__contains__
            )
            # Scan only a node's own comparison/call, avoiding descendants counted twice.
            if count and not any(
                isinstance(c, (ast.Call, ast.Compare)) for c in ast.iter_child_nodes(n)
            ):
                for _ in range(count):
                    yield m.hit(n)


def _find_geo_type_probe(m):
    tree = (
        query__without_functions(m.tree, query_GEO_TYPE_OWNER_FUNCTIONS)
        if m.path == query_PROBE_OWNER
        else m.tree
    )
    for _ in range(query__duckdb_geo_type_checks(tree)):
        yield m.hit(tree.body[0])


def _find_raw_exception(m):
    for scope, line in exception_unsanitized_reports(m.tree):
        yield Hit(m.path, line, scope, m.lines[line - 1])


def _find_spatial_filter(m):
    docstrings = _docstring_nodes(m.tree)
    for n in walk(m.tree):
        if (
            isinstance(n, ast.Constant)
            and isinstance(n.value, str)
            and id(n) not in docstrings
            and "ST_Intersects(" in n.value
        ):
            yield m.hit(n)


ARMS.update(
    {
        "schema_probe": Arm(_find_schema_probe, ()),
        "native_probe": Arm(_find_native_probe, ("geoparquet_io/core/duckdb_metadata.py",)),
        "geo_type_probe": Arm(_find_geo_type_probe, ("geoparquet_io/core/duckdb_metadata.py",)),
        "exception_report": Arm(
            _find_raw_exception,
            ("geoparquet_io/core/exceptions.py", "geoparquet_io/cli/exception_handler.py"),
        ),
        "spatial_filter": Arm(_find_spatial_filter, ("geoparquet_io/core/duckdb_utils.py",)),
    }
)
EXPECTED_COUNTS.update(
    {
        "G1.schema_probe": 2,
        "G1.native_probe": 0,
        "G1.geo_type_probe": 0,
        "G1.exception_report": 0,
        "G1.spatial_filter": 4,
    }
)


@pytest.mark.parametrize(
    ("arm", "source"),
    [
        (
            "retry_loop",
            "import time\ndef f(client):\n    for attempt in range(3):\n        client.get('u')\n        time.sleep(1)\n",
        ),
        ("retry_constants", "DEFAULT_RETRY_DELAY = 2.0\n"),
        ("retry_param_defaults", "def f(max_retries=3): pass\n"),
        ("retry_status_sets", "RETRY = {408, 429, 503}\n"),
        ("retry_after", "x = response.headers.get('Retry-After')\n"),
        ("retry_wrappers", "def f(timeout):\n    return get_shared_http_client(timeout=timeout)\n"),
        ("exception_report", "def f(exc):\n    print(str(exc))\n"),
        ("spatial_filter", "SQL = 'ON ST_Intersects(a.geom, b.geom)'\n"),
        ("schema_probe", "SQL = 'SELECT * FROM t LIMIT 0'\n"),
        ("native_probe", "x = str(t).startswith('Geometry')\n"),
        ("geo_type_probe", "x = t.upper() == 'GEOMETRY'\n"),
    ],
)
def test_migrated_arms_catch_plants(tmp_path, arm, source):
    assert arm_hits(_plant(tmp_path, arm, source), arm)


@pytest.mark.parametrize(
    "arm", ["schema_probe", "native_probe", "geo_type_probe", "exception_report", "spatial_filter"]
)
def test_migrated_arm_repository(arm):
    hits, stale = reconcile(arm_hits(REPO, arm), load_exemptions().get("G1", {}).get(arm, []))
    assert not hits, _format(hits)
    assert not stale, stale


STAGING_SHAPES = {
    "temporary_directory_parameter_name": "import tempfile\nfrom pathlib import Path\n\ndef download(directory):\n    return Path(directory.name) / 'response.gml'\n\ndef f():\n    d = tempfile.TemporaryDirectory()\n    return download(d)\n",
    "mkdtemp_join": "import os, tempfile\n\ndef f():\n    d = tempfile.mkdtemp()\n    return os.path.join(d, 'x.parquet')\n",
    "temporary_directory_div": "import tempfile\nfrom pathlib import Path\n\ndef f():\n    with tempfile.TemporaryDirectory() as d:\n        return Path(d) / 'x.parquet'\n",
    "replace": "import os\n\ndef f(a, b):\n    os.replace(a, b)\n",
    "rename_alias": "from os import rename\n\ndef f(a, b):\n    rename(a, b)\n",
    "move": "import shutil\n\ndef f(a, b):\n    shutil.move(a, b)\n",
    "mkstemp": "import tempfile\n\ndef f():\n    return tempfile.mkstemp(suffix='.parquet')\n",
    "named_kept": (
        "import tempfile\n\ndef f():\n"
        "    return tempfile.NamedTemporaryFile(suffix='.parquet', delete=False)\n"
    ),
    "gettempdir_div": (
        "import tempfile, uuid\nfrom pathlib import Path\n\ndef f():\n"
        "    return Path(tempfile.gettempdir()) / f'gpio_{uuid.uuid4()}.parquet'\n"
    ),
    "gettempdir_join": (
        "import os, tempfile\n\ndef f(n):\n    return os.path.join(tempfile.gettempdir(), n)\n"
    ),
    "gettempdir_concat": "import tempfile\n\ndef f(n):\n    return tempfile.gettempdir() + '/' + n\n",
    "gettempdir_fstring": "import tempfile\n\ndef f(n):\n    return f'{tempfile.gettempdir()}/{n}'\n",
}


@pytest.mark.parametrize("shape", sorted(STAGING_SHAPES))
def test_g12_staging_arm_flags_every_shape(shape, tmp_path):
    repo = _plant(tmp_path, "staging", STAGING_SHAPES[shape])
    assert len(arm_hits(repo, "staging")) == 1


@pytest.mark.parametrize(
    "expression", ["1024 * 1024", "1024**2", "2**20", "1 << 20", "16 * 1024 * 1024"]
)
def test_binary_mb_spellings_are_guarded(tmp_path, expression):
    assert len(arm_hits(_plant(tmp_path, "binary_mb", "size = " + expression), "binary_mb")) == 1


@pytest.mark.parametrize(
    "sql",
    [
        "COPY t TO 'x' (FORMAT PARQUET)",
        "COPY (SELECT * FROM t) TO 'x' (FORMAT 'parquet')",
    ],
)
def test_raw_parquet_copy_table_and_query_are_guarded(tmp_path, sql):
    assert (
        len(
            arm_hits(
                _plant(tmp_path, "raw_parquet_copy", "query = " + repr(sql)), "raw_parquet_copy"
            )
        )
        == 1
    )


def test_all_sort_commands_use_the_sort_owner():
    """Sort leaves may build keys, but cannot grow a second I/O pipeline."""
    for filename in ("hilbert_order.py", "str_order.py", "sort_by_column.py", "sort_quadkey.py"):
        tree = ast.parse((PACKAGE / "core" / filename).read_text(encoding="utf-8"))
        names = {
            node.func.id
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        }
        assert "run_sort" in names, filename
        assert not names & {
            "open_input",
            "write_output",
            "execute_transform",
            "write_parquet_with_metadata",
            "handle_output_overwrite",
            "should_stream_output",
            "validate_profile_for_urls",
        }, filename

    runner = ast.parse((PACKAGE / "core" / "sort_common.py").read_text(encoding="utf-8"))
    assert not any(
        isinstance(node, ast.Name) and node.id == "write_parquet_with_metadata"
        for node in ast.walk(runner)
    )
    for filename in ("sort_common.py", "write_strategies/duckdb_kv.py"):
        tree = ast.parse((PACKAGE / "core" / filename).read_text(encoding="utf-8"))
        assert not any(
            isinstance(node, ast.If)
            and isinstance(node.test, ast.Compare)
            and any(
                isinstance(value, ast.Constant) and value.value == "wkb"
                for value in node.test.comparators
            )
            for node in ast.walk(tree)
        ), filename


def _extractor_raw_reports(source):
    """Logging helpers and gpio errors clean once; direct sinks must clean explicitly."""
    violations = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import) and any(alias.name == "logging" for alias in node.names):
            violations.append(node.lineno)
        if isinstance(node, ast.ImportFrom) and (
            node.module == "logging"
            or (
                node.module == "geoparquet_io.core.logging_config"
                and any(alias.name in {"logger", "get_logger"} for alias in node.names)
            )
        ):
            violations.append(node.lineno)
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id in {"print", "echo"}
        ):
            violations.append(node.lineno)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in {
                "debug",
                "info",
                "warning",
                "error",
                "exception",
                "log",
                "critical",
            }:
                violations.append(node.lineno)
        if isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call):
            call = node.exc
            if isinstance(call.func, ast.Name) and call.func.id in {
                "ValueError",
                "RuntimeError",
                "FileNotFoundError",
            }:
                for arg in call.args:
                    if not isinstance(arg, ast.Constant) and not (
                        isinstance(arg, ast.Call)
                        and isinstance(arg.func, ast.Name)
                        and arg.func.id == "clean_error_text"
                    ):
                        violations.append(node.lineno)
    return violations


def test_extractors_use_sanitizing_report_owners():
    core = PACKAGE / "core"
    for path in [core / name for name in ("wfs.py", "carto.py", "arcgis.py")] + list(
        core.glob("extract*.py")
    ):
        assert not _extractor_raw_reports(path.read_text(encoding="utf-8")), path
    for unsafe in ('logger.debug(f"Fetching {url}")', 'raise ValueError(f"Bad query: {query}")'):
        assert _extractor_raw_reports(unsafe)
    assert not _extractor_raw_reports('debug(f"Fetching {url}")')
    assert not _extractor_raw_reports('raise ValueError(clean_error_text(f"Bad {url}"))')
