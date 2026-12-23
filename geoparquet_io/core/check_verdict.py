"""How bad a check result is, and what that does to the exit code."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from enum import IntEnum

PASS_GLYPH = "✓"
WARNING_GLYPH = "⚠"
FAILURE_GLYPH = "✗"

#: The results-dict key a check states its severity in.
SEVERITY_KEY = "severity"

#: ``{issue text: severity label}`` for issues whose severity is not the result's own.
ISSUE_SEVERITY_KEY = "issue_severity"

#: The reason a check could not run (see :func:`could_not_run`).
ERROR_KEY = "error"

#: The lines naming each check that could not run, in a result or a combination of them.
COULD_NOT_RUN_KEY = "could_not_run"

#: The failure every ``check`` subcommand reports for a file with no geo at all.
NOT_GEOPARQUET = "Not a GeoParquet file: no geo metadata and no native Parquet geo types"


class Verdict(IntEnum):
    """A check's outcome, ordered so the worst of several is their ``max``."""

    PASS = 0
    WARNING = 1
    FAILURE = 2

    @property
    def label(self) -> str:
        """The value a results dict carries under :data:`SEVERITY_KEY`."""
        return self.name.lower()


_BY_LABEL = {verdict.label: verdict for verdict in Verdict}


def severity(passed: bool, *, failure: bool = False) -> str:
    """The :data:`SEVERITY_KEY` value for a check that did or did not pass.
    ``failure`` says whether not passing is a failure; otherwise it is a warning.
    """
    if passed:
        return Verdict.PASS.label
    return (Verdict.FAILURE if failure else Verdict.WARNING).label


def _label_verdict(label: str) -> Verdict:
    try:
        return _BY_LABEL[label]
    except KeyError:
        raise ValueError(
            f"unknown check severity {label!r}; expected one of {sorted(_BY_LABEL)}"
        ) from None


def _stated_verdict(result: Mapping) -> Verdict:
    """The severity a result states for itself, before its per-issue exceptions."""
    label = result.get(SEVERITY_KEY)
    if label is not None:
        return _label_verdict(label)
    return Verdict.PASS if result.get("passed", True) else Verdict.WARNING


def result_verdict(result: object) -> Verdict:
    """The verdict of one check's results dict: explicit severity, else ``PASS`` or ``WARNING``.
    Never better than an issue it labels. A non-dict is ``PASS``.
    """
    if not isinstance(result, Mapping):
        return Verdict.PASS
    levels = result.get(ISSUE_SEVERITY_KEY) or {}
    return worst([_stated_verdict(result), *map(_label_verdict, levels.values())])


def labelled_issues(result: object) -> list[tuple[Verdict, str]]:
    """Each of ``result``'s issues with its own verdict, in order.
    An issue not named in :data:`ISSUE_SEVERITY_KEY` takes the result's severity.
    """
    if not isinstance(result, Mapping):
        return []
    own = _stated_verdict(result)
    levels = result.get(ISSUE_SEVERITY_KEY) or {}
    return [
        (_label_verdict(levels[issue]) if issue in levels else own, issue)
        for issue in result.get("issues", [])
    ]


def combine_results(results: Iterable[object]) -> dict:
    """Several checks' results as one, as bad as the worst of them.
    Each issue keeps its own check's verdict; a duplicated text keeps the worse label.
    """
    verdicts: list[Verdict] = []
    levels: dict[str, Verdict] = {}
    could_not: list[str] = []
    for result in results:
        if not isinstance(result, Mapping):
            continue
        verdicts.append(result_verdict(result))
        for level, issue in labelled_issues(result):
            levels[issue] = max(level, levels.get(issue, Verdict.PASS))
        could_not.extend(result.get(COULD_NOT_RUN_KEY) or [])
    verdict = worst(verdicts)
    return {
        "passed": verdict is Verdict.PASS,
        SEVERITY_KEY: verdict.label,
        "issues": list(levels),
        ISSUE_SEVERITY_KEY: {issue: level.label for issue, level in levels.items()},
        COULD_NOT_RUN_KEY: could_not,
    }


def could_not_run(check: str, reason: str, **fields) -> dict:
    """The result of a ``check`` that could not run: a failure, never a pass, and not fixable.
    ``fields`` are the check's own keys (``ratio``, ...) for callers that read them.
    """
    line = f"{check} could not run, {reason}"
    return {
        "passed": False,
        SEVERITY_KEY: Verdict.FAILURE.label,
        ERROR_KEY: reason,
        COULD_NOT_RUN_KEY: [line],
        "issues": [line],
        "recommendations": [],
        "fix_available": False,
        **fields,
    }


def is_could_not_run(result: object) -> bool:
    """Whether ``result`` is a check that could not run (see :func:`could_not_run`)."""
    return isinstance(result, Mapping) and bool(result.get(COULD_NOT_RUN_KEY))


def worst(verdicts: Iterable[Verdict]) -> Verdict:
    """The most severe of ``verdicts``; ``PASS`` when there are none."""
    return max(verdicts, default=Verdict.PASS)


def validation_verdict(*, failed: int, warnings: int) -> Verdict:
    """The verdict of a ``check spec`` run from its failed and warning counts."""
    if failed:
        return Verdict.FAILURE
    return Verdict.WARNING if warnings else Verdict.PASS


def spec_result(spec: object) -> dict:
    """A ``check spec`` run (a ``ValidationResult`` or a results dict) as a results dict."""
    if isinstance(spec, Mapping):
        return dict(spec)
    failed, warnings = spec.failed_count, spec.warning_count  # type: ignore[attr-defined]
    verdict = validation_verdict(failed=failed, warnings=warnings)
    issues = []
    if failed:
        issues.append(f"Spec validation: {failed} checks failed")
    elif warnings:
        issues.append(f"Spec validation: {warnings} warnings")
    return {"passed": verdict is Verdict.PASS, SEVERITY_KEY: verdict.label, "issues": issues}


def all_checks_result(structure: Mapping, spatial: object, spec: object) -> dict:
    """One file's ``check all`` outcome: structure, spatial order and spec, the worst wins.
    A withheld spatial verdict keeps ``judged: False``, so it is not counted as a pass.
    """
    combined = combine_results([*structure.values(), spatial, spec_result(spec)])
    if isinstance(spatial, Mapping) and not spatial.get("judged", True):
        combined["judged"] = False
    return combined


def not_geoparquet_result(file_path: str) -> dict | None:
    """The failure for a file with neither a ``geo`` key nor a native geo type, else None.
    An unreadable file is also None, so the check itself reports the reader's error.
    """
    from geoparquet_io.core.duckdb_utils import is_interrupt
    from geoparquet_io.core.file_type import detect_geoparquet_file_type

    try:
        file_type = detect_geoparquet_file_type(file_path)["file_type"]
    except Exception as e:
        if is_interrupt(e):
            raise
        return None
    if file_type != "unknown":
        return None
    return {"passed": False, SEVERITY_KEY: Verdict.FAILURE.label, "issues": [NOT_GEOPARQUET]}


def exit_code(verdict: Verdict, *, strict: bool) -> int:
    """1 for a failure, and for a warning under ``--strict``; 0 otherwise."""
    if verdict is Verdict.FAILURE or (strict and verdict is Verdict.WARNING):
        return 1
    return 0
