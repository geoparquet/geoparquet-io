"""Snapshot of the ``gpio`` CLI structure: groups, commands and parameters, not help prose.

To accept a change (not in CI): GPIO_UPDATE_SNAPSHOT=1 uv run pytest tests/test_cli_surface.py
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import click
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.main import cli
from tests.conftest import CLICK_HAS_UNSET
from tests.conftest import UNSET as _UNSET

SNAPSHOT_PATH = Path(__file__).parent / "data" / "cli_surface.json"
UPDATE_ENV_VAR = "GPIO_UPDATE_SNAPSHOT"

# A stable token for Click 8.2's "no default declared" sentinel. Click 8.1 cannot tell it from
# an explicit ``None``, so the snapshot comparison is skipped there.
UNSET_TOKEN = "<unset>"
requires_click_unset = pytest.mark.skipif(
    not CLICK_HAS_UNSET,
    reason=(
        "click < 8.2 has no click.core.UNSET sentinel, so every unset default "
        "reads back as None and cannot match the recorded '<unset>' token"
    ),
)

# Commands from third-party ``gpio.plugins`` entry points are excluded from the snapshot, so an
# installed plugin cannot break this test.
BUILTIN_PACKAGE = "geoparquet_io"


def _origin_module(command: click.Command) -> str:
    """Return the module a command was defined in (for plugin filtering)."""
    callback = getattr(command, "callback", None)
    if callback is not None:
        return getattr(callback, "__module__", "") or ""
    return type(command).__module__ or ""


def _is_builtin(command: click.Command) -> bool:
    module = _origin_module(command)
    return module == BUILTIN_PACKAGE or module.startswith(f"{BUILTIN_PACKAGE}.")


def _type_repr(param_type: click.ParamType) -> str:
    """Render a param type as a stable string; ``str(click.Path(...))`` embeds a memory address."""
    if isinstance(param_type, click.Choice):
        choices = "|".join(str(choice) for choice in param_type.choices)
        return f"choice[{choices},case_sensitive={param_type.case_sensitive}]"
    if isinstance(param_type, click.Path):
        return (
            "path["
            f"exists={param_type.exists},"
            f"file_okay={param_type.file_okay},"
            f"dir_okay={param_type.dir_okay},"
            f"writable={param_type.writable},"
            f"readable={param_type.readable},"
            f"resolve_path={param_type.resolve_path}"
            "]"
        )
    if isinstance(param_type, (click.IntRange, click.FloatRange)):
        return (
            f"{param_type.name}["
            f"min={param_type.min},"
            f"max={param_type.max},"
            f"min_open={param_type.min_open},"
            f"max_open={param_type.max_open},"
            f"clamp={param_type.clamp}"
            "]"
        )
    if isinstance(param_type, click.Tuple):
        return "tuple[" + ",".join(_type_repr(inner) for inner in param_type.types) + "]"
    return param_type.name


def _default_repr(param: click.Parameter) -> str:
    """Return ``repr`` of a parameter default, invoking callable defaults.

    A flag with no ``default=`` reads ``UNSET`` on click 8.5 and ``False`` on 8.4; both match.
    """
    default = param.default
    if default is _UNSET and getattr(param, "is_flag", False):
        return repr(False)
    if default is _UNSET:
        return UNSET_TOKEN
    if callable(default):
        default = default()
    return repr(default)


def describe_param(param: click.Parameter) -> dict:
    """Describe one Click parameter as a JSON-serializable dict.

    ``opts`` and ``secondary_opts`` stay separate: ``--x/--no-x`` is not two aliases for one switch.
    """
    return {
        "name": param.name,
        "param_type": type(param).__name__,
        "opts": sorted(param.opts),
        "secondary_opts": sorted(param.secondary_opts),
        "type": _type_repr(param.type),
        "required": bool(param.required),
        "default": _default_repr(param),
        "is_flag": bool(getattr(param, "is_flag", False)),
        "multiple": bool(getattr(param, "multiple", False)),
        "hidden": bool(getattr(param, "hidden", False)),
        "metavar": param.metavar,
        "nargs": param.nargs,
    }


def _dispatch_target(ctx: click.Context, group: click.Group) -> str | None:
    """Return the subcommand name ``parse_args`` left on a context, if it names a real one.

    Prefers ``_protected_args``: the public name is a deprecated property from Click 8.2 on.
    """
    attrs = (
        ("_protected_args", "args")
        if hasattr(ctx, "_protected_args")
        else ("protected_args", "args")
    )
    for attr in attrs:
        found = getattr(ctx, attr, None)
        if found and str(found[0]) in group.commands:
            return str(found[0])
    return None


def _probe_dispatch(group: click.Group, argv: list[str]) -> str | None:
    """Return the subcommand a group rewrites ``argv`` to, or ``None``.

    ``resilient_parsing=True`` stops click from printing help and exiting, or enforcing parameters.
    """
    ctx = click.Context(group, resilient_parsing=True)
    try:
        group.parse_args(ctx, list(argv))
    except click.UsageError:
        # Defensive: a click that answers "no subcommand" this way must not become a collection-time
        # error for the whole module.
        return None
    return _dispatch_target(ctx, group)


def _probe_default_subcommand(group: click.Group) -> str | None:
    """Return the subcommand a group dispatches to when given no arguments."""
    return _probe_dispatch(group, [])


# Output extensions probed against each group's argv rewriting. The fixed baseline catches a
# dropped mapping; each group's own declared extensions reveal an added one.
BASELINE_PROBE_EXTENSIONS = (
    ".csv",
    ".fgb",
    ".geojson",
    ".gpkg",
    ".json",
    ".parquet",
    ".shp",
    ".unrecognized",
)


def _probe_extension_dispatch(group: click.Group, default_subcommand: str | None) -> dict:
    """Map output-file extension -> subcommand, for extensions that differ from a bare argv."""
    declared = getattr(type(group), "EXTENSION_TO_SUBCOMMAND", None) or {}
    extensions = sorted({*BASELINE_PROBE_EXTENSIONS, *declared})
    dispatch = {}
    for ext in extensions:
        target = _probe_dispatch(group, ["in.parquet", f"out{ext}"])
        if target != default_subcommand:
            dispatch[ext] = target
    return dispatch


def describe_command(command: click.Command) -> dict:
    """Describe a command (or group, recursively) as a JSON-serializable dict."""
    described: dict = {
        "kind": "group" if isinstance(command, click.Group) else "command",
        "class": type(command).__name__,
        "hidden": bool(getattr(command, "hidden", False)),
        "params": sorted(
            (describe_param(param) for param in command.params),
            key=lambda entry: entry["name"] or "",
        ),
    }
    if isinstance(command, click.Group):
        default_subcommand = _probe_default_subcommand(command)
        described["default_subcommand"] = default_subcommand
        described["extension_dispatch"] = _probe_extension_dispatch(command, default_subcommand)
        described["commands"] = {
            name: describe_command(sub)
            for name, sub in sorted(command.commands.items())
            if _is_builtin(sub)
        }
    return described


def build_surface() -> dict:
    """Walk the built-in ``gpio`` command tree into a JSON-serializable dict."""
    return describe_command(cli)


def iter_leaf_paths(described: dict, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
    """Yield the argv path of every non-group command in a described tree."""
    if described["kind"] != "group":
        return [prefix]
    leaves: list[tuple[str, ...]] = []
    for name, sub in described["commands"].items():
        leaves.extend(iter_leaf_paths(sub, prefix + (name,)))
    return leaves


def iter_group_paths(described: dict, prefix: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
    """Yield the argv path of every group in a described tree, root included."""
    if described["kind"] != "group":
        return []
    groups = [prefix]
    for name, sub in described["commands"].items():
        groups.extend(iter_group_paths(sub, prefix + (name,)))
    return groups


def _serialize(surface: dict) -> str:
    return json.dumps(surface, indent=1, sort_keys=True) + "\n"


def _is_name_keyed_list(value) -> bool:
    """True for a list of dicts that each carry a ``name`` (i.e. a params list)."""
    return (
        isinstance(value, list)
        and bool(value)
        and all(isinstance(item, dict) and "name" in item for item in value)
    )


def _describe_subtree(value, prefix: str, verb: str) -> list[str]:
    """Render a wholly added or removed value as readable, path-addressed lines.

    Recursion stops at the first level with nothing nested below it.
    """
    if _is_name_keyed_list(value):
        names = ", ".join(sorted(str(item["name"]) for item in value))
        return [f"{prefix}: {verb} ({len(value)} entries: {names})"]
    if isinstance(value, dict) and any(
        isinstance(v, dict) or _is_name_keyed_list(v) for v in value.values()
    ):
        lines = []
        for key in sorted(value):
            lines.extend(_describe_subtree(value[key], f"{prefix}/{key}", verb))
        if lines:
            return lines
    return [f"{prefix}: {verb} ({value!r})"]


def _diff_paths(expected, actual, prefix: str = "") -> list[str]:
    """Return human-readable descriptions of every difference between two trees."""
    where = prefix or "<root>"
    if type(expected) is not type(actual):
        return [f"{where}: type changed {type(expected).__name__} -> {type(actual).__name__}"]
    if isinstance(expected, dict):
        diffs = []
        for key in sorted(set(expected) - set(actual)):
            diffs.extend(_describe_subtree(expected[key], f"{prefix}/{key}", "removed, was"))
        for key in sorted(set(actual) - set(expected)):
            diffs.extend(_describe_subtree(actual[key], f"{prefix}/{key}", "added"))
        for key in sorted(set(expected) & set(actual)):
            diffs.extend(_diff_paths(expected[key], actual[key], f"{prefix}/{key}"))
        return diffs
    if isinstance(expected, list):
        # Params are keyed by name so a reorder is not reported as a change.
        if all(isinstance(item, dict) and "name" in item for item in expected + actual):
            keyed_expected = {item["name"]: item for item in expected}
            keyed_actual = {item["name"]: item for item in actual}
            return _diff_paths(keyed_expected, keyed_actual, prefix)
        if expected != actual:
            return [f"{where}: {expected!r} != {actual!r}"]
        return []
    if expected != actual:
        return [f"{where}: expected {expected!r}, got {actual!r}"]
    return []


TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})


def _env_flag(name: str) -> bool:
    """True only for an explicitly affirmative value, so ``GPIO_UPDATE_SNAPSHOT=0`` means no."""
    return os.environ.get(name, "").strip().lower() in TRUTHY_ENV_VALUES


@requires_click_unset
def test_cli_surface_matches_snapshot():
    """The Click command tree matches the committed structural snapshot."""
    surface = build_surface()

    if _env_flag(UPDATE_ENV_VAR):
        # Never let a stray env var turn CI green by rewriting the baseline.
        assert not os.environ.get("CI"), (
            f"{UPDATE_ENV_VAR} must not be set in CI: it would rewrite the "
            "baseline instead of checking against it. Re-record the snapshot "
            "locally and commit the diff."
        )
        # newline="\n" keeps a re-record on Windows from rewriting every line with CRLF.
        SNAPSHOT_PATH.write_text(_serialize(surface), encoding="utf-8", newline="\n")
        pytest.skip(f"{UPDATE_ENV_VAR} set: refreshed {SNAPSHOT_PATH.name}")

    assert SNAPSHOT_PATH.exists(), (
        f"Missing CLI surface snapshot {SNAPSHOT_PATH}. "
        f"Create it with {UPDATE_ENV_VAR}=1 uv run pytest {Path(__file__).name}"
    )
    expected = json.loads(SNAPSHOT_PATH.read_text(encoding="utf-8"))

    diffs = _diff_paths(expected, surface)
    assert not diffs, (
        "CLI surface drifted from tests/data/cli_surface.json:\n"
        + "\n".join(f"  - {line}" for line in diffs[:40])
        + (f"\n  ... and {len(diffs) - 40} more" if len(diffs) > 40 else "")
        + f"\n\nIf the change is intentional, re-record the snapshot with:\n"
        f"  {UPDATE_ENV_VAR}=1 uv run pytest tests/{Path(__file__).name}\n"
        "and review the resulting diff before committing."
    )


LEAF_PATHS = iter_leaf_paths(build_surface())


@pytest.mark.parametrize(
    "argv",
    LEAF_PATHS,
    ids=["/".join(path) for path in LEAF_PATHS],
)
def test_leaf_command_help_renders(argv):
    """``--help`` renders successfully for every built-in leaf command."""
    result = CliRunner().invoke(cli, [*argv, "--help"])
    assert result.exit_code == 0, (
        f"gpio {' '.join(argv)} --help exited {result.exit_code}\n{result.output}"
    )
    assert "Usage:" in result.output


GROUP_PATHS = iter_group_paths(build_surface())


@pytest.mark.parametrize(
    "argv",
    GROUP_PATHS,
    ids=["/".join(path) or "gpio" for path in GROUP_PATHS],
)
def test_group_help_renders(argv):
    """``--help`` renders for every group, including the groups ``create_default_group`` builds.

    Those intercept ``--help`` in their own ``parse_args``.
    """
    result = CliRunner().invoke(cli, [*argv, "--help"])
    assert result.exit_code == 0, (
        f"gpio {' '.join(argv)} --help exited {result.exit_code}\n{result.output}"
    )
    assert "Usage:" in result.output


def test_command_inventory_is_non_trivial():
    """Guard against the walker silently collecting nothing."""
    assert len(LEAF_PATHS) > 40
    assert len(GROUP_PATHS) > 10
