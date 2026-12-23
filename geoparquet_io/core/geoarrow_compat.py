"""Keep a ``srid:N`` type crs readable once ``geoarrow.pyarrow`` is loaded.

Without it ``pq.read_table`` segfaults: https://github.com/geoarrow/geoarrow-python/issues/73
"""

from __future__ import annotations

import json
import sys

_INSTALLED_FLAG = "_gpio_srid_compat"


def srid_crs_as_text(metadata: dict) -> dict:
    """Rewrite ``{"crs": "5070", "crs_type": "srid"}`` as ``{"crs": "srid:5070"}``.

    Anything else is returned as given.
    """
    if metadata.get("crs_type") != "srid" or metadata.get("crs") is None:
        return metadata
    out = {k: v for k, v in metadata.items() if k != "crs_type"}
    out["crs"] = f"srid:{metadata['crs']}"
    return out


def _json_values(self) -> dict:
    try:
        parsed = json.loads(self._crs)
    except ValueError:
        return {"crs": self._crs}
    return {"crs": parsed if isinstance(parsed, dict | str) else self._crs}


def crs_round_trip_is_broken(gcrs) -> bool:
    """Whether ``crs.create`` cannot read back the JSON form of ``StringCrs("0")``.

    ``__arrow_ext_deserialize__`` does that round trip, and an exception there kills the process.
    """
    try:
        gcrs.create(gcrs.create("0").__geoarrow_crs_json_values__()["crs"])
    except (ValueError, TypeError, KeyError):
        return True
    return False


def _type_spec_drops_the_srid_prefix(type_spec) -> bool:
    """Whether the srid ``crs_type`` is ignored, leaving the bare number."""
    try:
        spec = type_spec.TypeSpec.from_extension_metadata('{"crs": "0", "crs_type": "srid"}')
        value = spec.crs.__geoarrow_crs_json_values__().get("crs")
    except (ValueError, TypeError, AttributeError):
        return True
    return str(value) == "0"


def _patch_type_spec() -> bool:
    import geoarrow.types.type_spec  # noqa: F401  -- the name is shadowed by a function

    type_spec = sys.modules["geoarrow.types.type_spec"]
    if not _type_spec_drops_the_srid_prefix(type_spec):
        return False
    original = type_spec.TypeSpec.from_extension_metadata

    def from_extension_metadata(extension_metadata):
        try:
            metadata = json.loads(extension_metadata) if extension_metadata else None
        except (TypeError, ValueError):
            metadata = None
        if isinstance(metadata, dict) and metadata.get("crs_type") == "srid":
            extension_metadata = json.dumps(srid_crs_as_text(metadata))
        return original(extension_metadata)

    from_extension_metadata.__doc__ = original.__doc__
    type_spec.TypeSpec.from_extension_metadata = staticmethod(from_extension_metadata)
    return True


def _patch_crs(gcrs) -> bool:
    if not crs_round_trip_is_broken(gcrs):
        return False
    original_create = gcrs.create

    def create(obj):
        if isinstance(obj, int | float) and not isinstance(obj, bool):
            return gcrs.StringCrs(str(obj))
        return original_create(obj)

    create.__doc__ = original_create.__doc__
    gcrs.StringCrs.__geoarrow_crs_json_values__ = _json_values
    gcrs.create = create
    return True


def install() -> None:
    """Patch geoarrow-types so a ``srid`` crs never crashes a PyArrow read.

    Idempotent, and a no-op for each part a probe finds already fixed.
    """
    try:
        from geoarrow.types import crs as gcrs
    except ImportError:  # pragma: no cover - geoarrow-pyarrow is a hard dependency
        return
    if getattr(gcrs, _INSTALLED_FLAG, False):
        return
    _patch_crs(gcrs)
    _patch_type_spec()
    setattr(gcrs, _INSTALLED_FLAG, True)
