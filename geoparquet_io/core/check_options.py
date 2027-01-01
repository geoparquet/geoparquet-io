"""The check-options object: what a check looks at and what its fix writes."""

from __future__ import annotations

from dataclasses import dataclass, fields, replace
from typing import TYPE_CHECKING, Any

from geoparquet_io.core.check_bbox_values import DEFAULT_BBOX_SAMPLE_ROWS
from geoparquet_io.core.deprecation import warn_deprecated
from geoparquet_io.core.remote import RemoteOptions

if TYPE_CHECKING:
    from collections.abc import Mapping

    from geoparquet_io.core.check_parquet_structure import CheckProfile

#: Random consecutive/paired distances the spatial-order check compares
#: (``--random-sample-size``).
DEFAULT_SPATIAL_SAMPLE_PAIRS = 100
#: Rows the spatial-order check reads at most (``--limit-rows``).
DEFAULT_SPATIAL_LIMIT_ROWS = 500_000
#: Rows the spec check samples for data validation (``check spec --sample-size``).
DEFAULT_SPEC_SAMPLE_ROWS = 1000

#: The repairs ``check all --fix`` applies, and the names ``Table.fix(checks=)`` takes.
FIXABLE_CHECKS = ("bbox", "covering", "compression", "row_groups", "spatial")

#: CLI parameter -> ``CheckOptions`` field, where the two spell it differently.
_CLI_SPELLINGS = {"sample_size": "spec_sample_size"}

#: Fields filled by a Click ``is_flag=True`` option. An absent flag arrives as ``False``,
#: which means "not asked", so it must not beat a value set elsewhere.
_FLAG_FIELDS = frozenset({"all_rows", "fix", "no_backup", "overwrite"})


@dataclass(frozen=True, kw_only=True)
class CheckOptions:
    """What a check looks at and what its fix writes, as one value (``gpio.CheckOptions``).

    ``None`` means "not asked"; ``resolved_*`` give defaults. ``profile`` is not an AWS profile.
    """

    #: Use-case band to judge against (``CheckProfile.web``). Not an AWS profile: see ``remote``.
    profile: CheckProfile | None = None
    #: Rows whose bbox is compared against their geometry; 0 skips the comparison.
    sample_rows: int | None = None
    #: Compare every row's bbox.
    all_rows: bool | None = None
    #: Random pairs the spatial-order check compares.
    random_sample_size: int | None = None
    #: Most rows the spatial-order check reads.
    limit_rows: int | None = None
    #: Rows the spec check samples for data validation.
    spec_sample_size: int | None = None
    #: Apply the repairs the check offers.
    fix: bool | None = None
    #: Which repairs to apply, from ``FIXABLE_CHECKS``; None means all.
    checks: tuple[str, ...] | None = None
    #: Where the repaired file goes; None overwrites in place.
    fix_output: str | None = None
    #: Skip the ``.bak`` backup when repairing in place.
    no_backup: bool | None = None
    #: Replace an existing ``fix_output``.
    overwrite: bool | None = None
    #: How the file is reached.
    remote: RemoteOptions = RemoteOptions()

    def __post_init__(self) -> None:
        """Normalise a forwarded ``remote=None`` and a ``checks`` given as a str or list."""
        if self.remote is None:  # a caller that forwards `remote=None` by name
            object.__setattr__(self, "remote", RemoteOptions())
        if self.checks is not None and not isinstance(self.checks, tuple):
            names = (self.checks,) if isinstance(self.checks, str) else tuple(self.checks)
            object.__setattr__(self, "checks", names)

    @classmethod
    def pick(cls, values: Mapping[str, Any]) -> CheckOptions:
        """The options named in *values*; other keys are ignored, absent fields stay unset."""
        return cls(
            **{
                f.name: values[f.name]
                for f in fields(cls)
                if f.name in values and values[f.name] is not None
            }
        )

    @classmethod
    def from_cli(cls, **params: Any) -> CheckOptions:
        """The one ``CheckOptions`` a ``gpio check`` command builds from its Click parameters.

        A flag's ``False`` leaves its field unset. Parameters that match no field are ignored.
        """
        values: dict[str, Any] = {}
        for name, value in params.items():
            field = _CLI_SPELLINGS.get(name, name)
            values[field] = None if field in _FLAG_FIELDS and not value else value
        return cls.pick(values)

    def merge(self, other: CheckOptions | None) -> CheckOptions:
        """This value with *other*'s asked-for fields on top."""
        if other is None:
            return self
        return replace(self, **{name: getattr(other, name) for name in other.asked()})

    def asked(self) -> frozenset[str]:
        """The names of the fields that were asked for (not None, and a non-empty ``remote``)."""
        names = {f.name for f in fields(self) if getattr(self, f.name) is not None}
        if not self.remote:
            names.discard("remote")
        return frozenset(names)

    def __bool__(self) -> bool:
        """Whether anything was asked for at all."""
        return bool(self.asked())

    # -- the resolved numbers: one owner per default -------------------------

    def resolved_sample_rows(self) -> int:
        """Rows whose bbox is compared against their geometry (``all_rows`` overrides it)."""
        return DEFAULT_BBOX_SAMPLE_ROWS if self.sample_rows is None else self.sample_rows

    def resolved_random_sample_size(self) -> int:
        """Random pairs the spatial-order check compares."""
        if self.random_sample_size is None:
            return DEFAULT_SPATIAL_SAMPLE_PAIRS
        return self.random_sample_size

    def resolved_limit_rows(self) -> int:
        """Rows the spatial-order check reads at most."""
        return DEFAULT_SPATIAL_LIMIT_ROWS if self.limit_rows is None else self.limit_rows

    def resolved_spec_sample_size(self) -> int:
        """Rows the spec check samples for data validation."""
        return DEFAULT_SPEC_SAMPLE_ROWS if self.spec_sample_size is None else self.spec_sample_size

    def resolved_checks(self) -> tuple[str, ...]:
        """Which repairs to apply; unset means all of :data:`FIXABLE_CHECKS`."""
        return FIXABLE_CHECKS if self.checks is None else self.checks


def check_options_from_keywords(
    where: str,
    options: CheckOptions | None,
    **legacy: Any,
) -> CheckOptions:
    """*options*, or one built from the deprecated keywords, warning once per process for each.

    *legacy* is keyed by field name. Naming a field in both places is a ``TypeError``.
    """
    asked = {name: value for name, value in legacy.items() if value is not None}
    base = options or CheckOptions()
    if not asked:
        return base

    both = sorted(asked.keys() & base.asked())
    if both:
        # Quote the keyword the caller wrote, not the field it sets:
        # `validate(sample_size=)` sets `spec_sample_size`.
        keywords = _SPELLINGS_BY_ENTRY_POINT.get(where, {})
        named = ", ".join(keywords.get(field, field) for field in both)
        raise TypeError(
            f"{where}() got {named} both in options= and as a keyword; set each field in one place"
        )
    keywords = _SPELLINGS_BY_ENTRY_POINT.get(where, {})
    warn_deprecated(
        {
            field: (
                f"{where}({keywords.get(field, field)}=...)",
                f"pass options=gpio.CheckOptions({field}=...) instead",
            )
            for field in asked
        }
    )
    return base.merge(CheckOptions.pick(asked))


#: Field -> the keyword an entry point spells it with, when the two differ.
_SPELLINGS_BY_ENTRY_POINT: dict[str, dict[str, str]] = {
    "check_all": {"random_sample_size": "sample_size"},
    "check_spatial": {"random_sample_size": "sample_size"},
    "Table.check_spatial": {"random_sample_size": "sample_size"},
    "validate": {"spec_sample_size": "sample_size"},
    "Table.fix": {"fix_output": "output"},
}
