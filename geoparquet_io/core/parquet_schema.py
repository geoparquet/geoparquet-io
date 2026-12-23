"""Walking the flat Parquet schema listing returned by ``get_schema_info()``.

It is depth first and ``num_children`` counts emitted rows. Imports nothing from the package.
"""


def _is_leaf_entry(entry: dict) -> bool:
    """True when the entry's own type rules out any subtree beneath it.

    DuckDB leaves a group's ``type`` at ``None``; pyarrow renders a nested type with a ``<``.
    """
    entry_type = entry.get("type")
    return isinstance(entry_type, str) and "<" not in entry_type


def schema_entry_is_group(entry: dict) -> bool:
    """True when ``entry`` is a nested (group) field rather than a leaf.

    ``num_children`` is not enough: the pyarrow path emits no child rows for a list or map.
    """
    return not _is_leaf_entry(entry)


def _declared_children(entry: dict) -> int:
    """How many following rows ``entry`` may claim as its children.

    A leaf's ``num_children`` is ignored, or a malformed listing would hide the columns after it.
    """
    if _is_leaf_entry(entry):
        return 0
    return entry.get("num_children") or 0


def schema_subtree_end(schema_info: list, index: int) -> int:
    """Index just past the depth-first subtree rooted at ``schema_info[index]``."""
    end = index + 1
    for _ in range(_declared_children(schema_info[index])):
        if end >= len(schema_info):
            break
        end = schema_subtree_end(schema_info, end)
    return end


def schema_root_offset(schema_info: list) -> int:
    """Index at which the root-level columns start: 0 or 1.

    Skips DuckDB's leading root group element; the pyarrow shape has none.
    """
    if not schema_info:
        return 0
    first = schema_info[0]
    return 1 if "file_name" in first and first.get("type") is None else 0


def root_schema_columns(schema_info: list) -> list[dict]:
    """Root-level schema entries, struct children and the root group excluded.

    Entries with an empty name are dropped: some listings render the schema root that way.
    """
    columns = []
    index = schema_root_offset(schema_info)
    while index < len(schema_info):
        if schema_info[index].get("name"):
            columns.append(schema_info[index])
        index = schema_subtree_end(schema_info, index)
    return columns


def schema_name_indexes(schema_info: list) -> tuple[dict, dict]:
    """First root and nested indices by name, for repeated lookups within one file."""
    roots: dict = {}
    root_indices = set()
    index = schema_root_offset(schema_info)
    while index < len(schema_info):
        roots.setdefault(schema_info[index].get("name"), index)
        root_indices.add(index)
        index = schema_subtree_end(schema_info, index)
    nested: dict = {}
    for index, entry in enumerate(schema_info):
        if index not in root_indices:
            nested.setdefault(entry.get("name"), index)
    return roots, nested


def root_schema_index(schema_info: list, name: str) -> int | None:
    """Index of the root-level schema entry called ``name``, else ``None``.

    Do not scan by name: a nested field such as ``meta.bbox`` can shadow the root column.
    """
    index = schema_root_offset(schema_info)
    while index < len(schema_info):
        if schema_info[index].get("name") == name:
            return index
        index = schema_subtree_end(schema_info, index)
    return None


def nested_schema_index(schema_info: list, name: str) -> int | None:
    """Index of the first *non-root* schema entry called ``name``, else ``None``."""
    roots = set()
    index = schema_root_offset(schema_info)
    while index < len(schema_info):
        roots.add(index)
        index = schema_subtree_end(schema_info, index)
    return next(
        (i for i, col in enumerate(schema_info) if i not in roots and col.get("name") == name),
        None,
    )


def schema_direct_children(schema_info: list, index: int) -> list[dict]:
    """Direct children of ``schema_info[index]``, grandchildren excluded."""
    children = []
    child = index + 1
    for _ in range(_declared_children(schema_info[index])):
        if child >= len(schema_info):
            break
        children.append(schema_info[child])
        child = schema_subtree_end(schema_info, child)
    return children
