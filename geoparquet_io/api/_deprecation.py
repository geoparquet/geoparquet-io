"""Deprecated name aliases on the Python API, each kept for one minor release.
An alias warns once per process and carries :data:`ALIAS_ATTRIBUTE`, its canonical name.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import Any

from geoparquet_io.core.deprecation import warn_deprecated

#: The attribute an alias carries: the canonical name it forwards to. Read by
#: the parity census, so a new alias needs no second list to stay accounted for.
ALIAS_ATTRIBUTE = "__gpio_deprecated_alias__"


def deprecated_alias(canonical: Callable[..., Any], *, old: str, new: str) -> Callable[..., Any]:
    """*canonical*, wrapped as the deprecated spelling *old*.
    It forwards every argument and warns with ``DeprecationWarning`` once per process.

    Args:
        canonical: The function or method the alias forwards to.
        old: The deprecated dotted name (``"ops.read_bigquery"``), also the warned-once key.
        new: The canonical dotted name, given in the warning as the replacement.

    Returns:
        The alias, carrying :data:`ALIAS_ATTRIBUTE` set to *new*.
    """

    @functools.wraps(canonical)
    def alias(*args: Any, **kwargs: Any) -> Any:
        warn_deprecated({old: (f"{old}()", f"call {new}() instead")})
        return canonical(*args, **kwargs)

    alias.__name__ = old.rsplit(".", 1)[-1]
    alias.__qualname__ = old
    alias.__doc__ = (
        f"Deprecated alias of ``{new}``, removed in the next minor release.\n\n"
        f"{canonical.__doc__ or ''}"
    )
    alias.__dict__[ALIAS_ATTRIBUTE] = new
    return alias


def alias_target(value: Any) -> str | None:
    """The canonical name *value* is a deprecated alias of, or None.
    A ``classmethod``/``staticmethod`` descriptor is unwrapped first.
    """
    return getattr(getattr(value, "__func__", value), ALIAS_ATTRIBUTE, None)
