"""Lazy import shims for the optional feature dependencies."""

from __future__ import annotations

import importlib
import sys
from types import ModuleType

from geoparquet_io.core.exceptions import OptionalDependencyError

__all__ = [
    "load_module",
    "require_coarsen",
    "require_contourrs",
    "require_fastavro",
    "require_rasterio",
]


def _require(name: str, purpose: str, extra: str, note: str = "") -> ModuleType:
    try:
        return importlib.import_module(name)
    except ImportError as e:
        raise OptionalDependencyError(
            f"{name} is required for {purpose}. "
            f"Install with: pip install 'geoparquet-io[{extra}]' — "
            f"or: uv tool install geoparquet-io --with {name}.{note}"
        ) from e


def load_module(name: str) -> ModuleType:
    """Import an always-present runtime dependency (numpy, shapely) dynamically.
    A literal import fails mypy, whose 3.11 target cannot parse numpy's PEP 695 stubs.
    """
    return importlib.import_module(name)


def require_coarsen() -> ModuleType:
    """Return the coarsen module, or explain how to install it."""
    return _require("coarsen", "'gpio process simplify'", "simplify")


def require_contourrs() -> ModuleType:
    """Return the contourrs module, or explain how to install it."""
    note = ""
    if sys.version_info < (3, 12):
        # The [raster] extra's environment marker silently skips contourrs
        # here: it publishes no wheels for this Python.
        note = (
            " Note: contourrs requires Python >= 3.12 (it ships no wheels for this Python version)."
        )
    return _require(
        "contourrs",
        "'gpio process polygonize' and 'gpio process contour'",
        "raster",
        note,
    )


def require_rasterio() -> ModuleType:
    """Return the rasterio module, or explain how to install it."""
    return _require(
        "rasterio",
        "reading raster input in 'gpio process polygonize' and 'gpio process contour'",
        "raster",
    )


def require_fastavro() -> ModuleType:
    """Return the fastavro module, or explain how to install it."""
    return _require(
        "fastavro",
        "relocating an Iceberg table's paths ('gpio convert iceberg --location')",
        "iceberg",
    )
