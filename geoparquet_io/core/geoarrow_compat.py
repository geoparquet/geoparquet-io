"""Keep a ``srid:N`` type crs readable once ``geoarrow.pyarrow`` is loaded.

Without it ``pq.read_table`` segfaults: https://github.com/geoarrow/geoarrow-python/issues/73
"""

from __future__ import annotations

import atexit
import contextlib
import json
import sys
import threading

_INSTALLED_FLAG = "_gpio_srid_compat"

#: Longest the exit waits. Only a program that leaves pyarrow work running gets near it.
_EXIT_WAIT_SECONDS = 5.0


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


def _run_on_both_arrow_pools() -> None:
    """One tiny CSV read: its bytes come from the I/O pool and are parsed on the CPU pool."""
    import pyarrow as pa
    from pyarrow import csv

    # Arrow-owned memory: freeing a Python buffer on a worker would need the GIL again.
    sink = pa.BufferOutputStream()
    sink.write(b"a\n1\n")
    csv.read_csv(pa.BufferReader(sink.getvalue()))


def wait_for_arrow_threads(timeout: float) -> None:
    """Return once pyarrow's worker threads have finished their tasks, or after *timeout*.
    A worker that frees a file's GeoArrow type during finalization aborts or hangs the process.
    """
    if "geoarrow.pyarrow" not in sys.modules:
        return
    import pyarrow as pa

    # An error here must not add noise to a program that is done; it then exits as it did before.
    with contextlib.suppress(Exception):
        cpu, io = pa.cpu_count(), pa.io_thread_count()
        try:
            # A pool cut to one worker runs new work only after every other worker has finished
            # its task and left, so the read below returning means all earlier tasks are over.
            pa.set_cpu_count(1)
            pa.set_io_thread_count(1)
            # A thread, because the read itself cannot be given a timeout.
            waiter = threading.Thread(target=_run_on_both_arrow_pools, daemon=True)
            try:
                waiter.start()
            except RuntimeError:
                # Python 3.12.0 to 3.12.2 start no thread at exit, so wait without a limit.
                _run_on_both_arrow_pools()
            else:
                waiter.join(timeout)
        finally:
            pa.set_cpu_count(cpu)
            pa.set_io_thread_count(io)


def install() -> None:
    """Patch geoarrow-types so a ``srid`` crs never crashes a PyArrow read, and guard the exit.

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
    atexit.register(wait_for_arrow_threads, _EXIT_WAIT_SECONDS)
    setattr(gcrs, _INSTALLED_FLAG, True)
