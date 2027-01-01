"""The options every grid aggregation takes, as one object."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields
from typing import Any

__all__ = ["BUCKET_POINT_GEOMETRY", "AggregateOptions"]

# --bucket-point mode keyword for the default: key each feature by its geometry.
BUCKET_POINT_GEOMETRY = "geometry"


@dataclass(frozen=True)
class AggregateOptions:
    """The aggregation a caller asks for, independent of the grid or the output.
    ``metric`` reads like "sum:area_ha,avg:yield"; ``breakdown_metric`` None means count.
    """

    metric: str | None = None
    metric_nodata: str | None = None
    breakdown: str | None = None
    breakdown_limit: int = 20
    breakdown_metric: str | None = None
    out_geometry: str = "polygon"
    where: str | None = None
    bucket_point: str = BUCKET_POINT_GEOMETRY
    bbox_column: str | None = None
    memory_limit: str | None = None

    @classmethod
    def pick(cls, values: Mapping[str, Any]) -> AggregateOptions:
        """The options named in *values* (``pick(locals())`` in a function that takes them).
        Other keys are ignored and absent fields keep their defaults.
        """
        return cls(**{f.name: values[f.name] for f in fields(cls) if f.name in values})
