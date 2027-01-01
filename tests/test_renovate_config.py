"""Hold .github/renovate.json5 to what uv.lock contains."""

import re
import tomllib
from collections import Counter
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.mark.meta
def test_packages_locked_twice_do_not_auto_merge():
    """Renovate cannot pin an update to a package uv.lock holds twice."""
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    requirements = list(pyproject["project"]["dependencies"])
    for extra in pyproject["project"]["optional-dependencies"].values():
        requirements += extra
    for group in pyproject["dependency-groups"].values():
        requirements += [entry for entry in group if isinstance(entry, str)]
    names = {re.match(r"[\w.-]+", requirement)[0] for requirement in requirements}
    direct = {re.sub(r"[-_.]+", "-", name).lower() for name in names}
    entries = Counter(package["name"] for package in lock["package"])
    locked_twice = {name for name in direct if entries[name] > 1}

    config = (ROOT / ".github" / "renovate.json5").read_text(encoding="utf-8")
    rule = re.search(
        r'matchPackageNames: \[([^\]]*)\],\s*groupName: "python dependencies locked twice"', config
    )
    assert rule, "the rule for packages locked twice is gone from renovate.json5"
    listed = set(re.findall(r'"([^"]+)"', rule[1]))
    assert listed == locked_twice, "update matchPackageNames in .github/renovate.json5"
