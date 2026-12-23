"""The source scan the tree guards share: each file is parsed and walked once per process."""

from __future__ import annotations

import ast
import functools
from collections.abc import Iterable
from pathlib import Path

#: Attribute set on a parsed module's tree: the :class:`Source` it came from.
_SOURCE = "_guard_scan_source"
#: Attribute set on a scope by :func:`walk_scope`: its own nodes, cached.
_SCOPE_NODES = "_guard_scan_scope_nodes"

_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


class Source:
    """One parsed file: its text and tree, and (built on first use, then kept)
    its lines, its node list in ``ast.walk`` order and its parent map."""

    def __init__(self, path: Path, text: str, tree: ast.Module) -> None:
        self.path = path
        self.text = text
        self.tree = tree
        self._nodes: list[ast.AST] | None = None
        self._parents: dict[int, ast.AST] | None = None
        setattr(tree, _SOURCE, self)

    @functools.cached_property
    def lines(self) -> list[str]:
        return self.text.splitlines()

    @property
    def nodes(self) -> list[ast.AST]:
        """Every node in ``ast.walk``'s breadth-first order."""
        if self._nodes is None:
            self._index()
        return self._nodes

    @property
    def parents(self) -> dict[int, ast.AST]:
        """Map id(node) to its parent.

        Trees share operator singletons such as ``ast.Load()``, so theirs is the last parent seen.
        """
        if self._parents is None:
            self._index()
        return self._parents

    def _index(self) -> None:
        """The one walk: the node list and the parent map, built together."""
        nodes: list[ast.AST] = [self.tree]
        parents: dict[int, ast.AST] = {}
        append = nodes.append
        # ``ast.iter_child_nodes`` inlined (same fields, same order): the list
        # grows as it is read, which is ``ast.walk``'s breadth-first order.
        for node in nodes:
            for name in node._fields:
                value = getattr(node, name, None)
                if isinstance(value, ast.AST):
                    parents[id(value)] = node
                    append(value)
                elif value.__class__ is list:
                    for item in value:
                        if isinstance(item, ast.AST):
                            parents[id(item)] = node
                            append(item)
        self._nodes = nodes
        self._parents = parents


@functools.lru_cache(maxsize=4096)
def _parse(path: str, _mtime_ns: int, _size: int) -> Source:
    text = Path(path).read_text(encoding="utf-8")
    return Source(Path(path), text, ast.parse(text))


def parse(path: Path) -> Source:
    """*path* parsed, once per process while the file is unchanged."""
    stat = path.stat()
    return _parse(str(path), stat.st_mtime_ns, stat.st_size)


def python_files(*roots: Path) -> list[Path]:
    """Every ``*.py`` under *roots*, sorted per root."""
    return [p for root in roots for p in sorted(root.rglob("*.py"))]


def walk(tree: ast.AST) -> Iterable[ast.AST]:
    """``ast.walk(tree)``, from the :class:`Source` node list when *tree* is a parsed module."""
    source = getattr(tree, _SOURCE, None)
    return source.nodes if source is not None else ast.walk(tree)


def walk_scope(scope: ast.AST) -> list[ast.AST]:
    """``ast.walk`` of one scope's own code, without nested functions and lambdas; cached."""
    cached = getattr(scope, _SCOPE_NODES, None)
    if cached is not None:
        return cached
    found: list[ast.AST] = []
    stack = list(ast.iter_child_nodes(scope))
    while stack:
        node = stack.pop()
        found.append(node)
        if not isinstance(node, _FUNCTIONS):
            stack.extend(ast.iter_child_nodes(node))
    setattr(scope, _SCOPE_NODES, found)
    return found
