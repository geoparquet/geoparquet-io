"""Tests for security scanning configuration."""

import subprocess
import tomllib
from pathlib import Path

import pytest

# Timeout for security tool subprocess calls (seconds).
_SUBPROCESS_TIMEOUT = 120

# Root of the project, resolved relative to this test file so the tests
# work regardless of pytest's working directory.
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_PYPROJECT = _PROJECT_ROOT / "pyproject.toml"

# Upper bound on bandit skips, so that the skip list cannot grow unchecked.
_MAX_BANDIT_SKIPS = 15


def _load_pyproject() -> dict:
    """Load and return the parsed pyproject.toml."""
    with open(_PYPROJECT, "rb") as f:
        return tomllib.load(f)


@pytest.mark.meta
class TestSecurityToolAvailability:
    """Security tools are installed and runnable.

    Marked `meta`: these spawn `uv run`, and the `security` CI job runs the tools for real.
    """

    def test_bandit_command_exists(self):
        """Verify bandit is installed and reports its version."""
        result = subprocess.run(
            ["uv", "run", "bandit", "--version"],
            capture_output=True,
            text=True,
            timeout=_SUBPROCESS_TIMEOUT,
            cwd=_PROJECT_ROOT,
        )
        assert result.returncode == 0, f"bandit --version failed:\n{result.stderr}"

    def test_pip_audit_command_exists(self):
        """Verify pip-audit is installed and reports its version."""
        result = subprocess.run(
            ["uv", "run", "pip-audit", "--version"],
            capture_output=True,
            text=True,
            timeout=_SUBPROCESS_TIMEOUT,
            cwd=_PROJECT_ROOT,
        )
        assert result.returncode == 0, f"pip-audit --version failed:\n{result.stderr}"


# The live dependency audit runs only in the `security` job of tests.yml, and its ignore list
# lives only in .pip-audit-ignores. Do not add a second copy here.


class TestBanditConfiguration:
    """Validate bandit configuration in pyproject.toml."""

    def test_bandit_config_exists(self):
        """Verify [tool.bandit] section is present."""
        config = _load_pyproject()
        assert "bandit" in config.get("tool", {}), "Missing [tool.bandit] section in pyproject.toml"

    def test_exclude_dirs_includes_tests(self):
        """Verify bandit excludes the tests directory."""
        config = _load_pyproject()
        exclude_dirs = config["tool"]["bandit"].get("exclude_dirs", [])
        assert "tests" in exclude_dirs, "tests dir not excluded from bandit scan"

    def test_exclude_dirs_includes_venv(self):
        """Verify bandit excludes the .venv directory."""
        config = _load_pyproject()
        exclude_dirs = config["tool"]["bandit"].get("exclude_dirs", [])
        assert ".venv" in exclude_dirs, ".venv dir not excluded from bandit scan"

    def test_skips_list_is_bounded(self):
        """Each bandit skip weakens the scan, so the list has an upper limit.

        To raise it, update _MAX_BANDIT_SKIPS and add a comment explaining why.
        """
        config = _load_pyproject()
        skips = config["tool"]["bandit"].get("skips", [])
        assert len(skips) <= _MAX_BANDIT_SKIPS, (
            f"Bandit skip list has {len(skips)} entries (max {_MAX_BANDIT_SKIPS}). "
            f"Review whether all skips are still necessary before raising the limit."
        )

    def test_every_skip_has_valid_id_format(self):
        """Verify each skip is a valid bandit test ID (e.g., B101, B608)."""
        config = _load_pyproject()
        skips = config["tool"]["bandit"].get("skips", [])
        for skip in skips:
            assert skip.startswith("B") and skip[1:].isdigit(), (
                f"Invalid bandit skip ID: {skip!r}. Expected format: B<digits>"
            )


class TestDevDependencies:
    """Verify security tools are declared as dev dependencies."""

    def test_bandit_in_dev_deps(self):
        """Verify bandit is listed in [project.optional-dependencies.dev]."""
        config = _load_pyproject()
        dev_deps = config.get("project", {}).get("optional-dependencies", {}).get("dev", [])
        dep_names = [
            d.split(">=")[0].split("==")[0].split("<")[0].strip().lower() for d in dev_deps
        ]
        assert "bandit" in dep_names, "bandit not found in dev extras"

    def test_pip_audit_in_dev_deps(self):
        """Verify pip-audit is listed in [project.optional-dependencies.dev]."""
        config = _load_pyproject()
        dev_deps = config.get("project", {}).get("optional-dependencies", {}).get("dev", [])
        dep_names = [
            d.split(">=")[0].split("==")[0].split("<")[0].strip().lower() for d in dev_deps
        ]
        assert "pip-audit" in dep_names, "pip-audit not found in dev extras"
