"""Expand a tests.yml job matrix into the cells GitHub schedules for an event.
Matrix form: ``fromJSON(<condition> && '<json>' || '<json>')``, with ``||``-joined event names.
"""

from __future__ import annotations

import itertools
import json
import re
from typing import Any

EVENTS = ("pull_request", "push", "schedule", "workflow_dispatch")

_PICK = re.compile(
    r"^\$\{\{\s*fromJSON\((?P<cond>[^&]+?)\s*&&\s*'(?P<then>[^']*)'\s*\|\|\s*'(?P<other>[^']*)'\s*\)\s*\}\}$"
)
_EVENT_TERM = re.compile(r"github\.event_name\s*==\s*'([a-z_]+)'")


def resolve(value: Any, event: str) -> Any:
    """Return a matrix value as GitHub sees it on `event`."""
    if not isinstance(value, str):
        return value
    match = _PICK.match(value.strip())
    assert match, f"unsupported matrix expression: {value!r}"
    condition = match["cond"].strip()
    if condition.startswith("(") and condition.endswith(")"):
        condition = condition[1:-1]
    events = set()
    for term in condition.split("||"):
        term_match = _EVENT_TERM.fullmatch(term.strip())
        assert term_match, f"unsupported condition term {term.strip()!r} in {value!r}"
        events.add(term_match[1])
    return json.loads(match["then"] if event in events else match["other"])


def cells(job: dict[str, Any], event: str) -> list[dict[str, str]]:
    """The matrix cells of `job` on `event`, as `{key: value}` dicts."""
    matrix = {key: resolve(value, event) for key, value in job["strategy"]["matrix"].items()}
    include = matrix.pop("include", [])
    exclude = matrix.pop("exclude", [])
    if not matrix:
        assert not exclude, "exclude without dimensions excludes nothing"
        return [dict(entry) for entry in include]
    assert not include, "tests.yml matrices use dimensions or include, never both"
    combos = [
        dict(zip(matrix, values, strict=True)) for values in itertools.product(*matrix.values())
    ]
    for excluded in exclude:
        combos = [c for c in combos if not all(c.get(k) == v for k, v in excluded.items())]
    return combos
