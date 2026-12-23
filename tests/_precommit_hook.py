"""Run a pre-commit hook's own script against a synthetic ``geoparquet_io/core/`` tree.
The hook's real script runs, not a copy of it, so a test sees whether the guard still bites.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).parent.parent


def hook_entry(hook_id: str) -> dict:
    """The named hook's own YAML entry from ``.pre-commit-config.yaml``."""
    config = yaml.safe_load((REPO_ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8"))
    for repo in config["repos"]:
        for hook in repo.get("hooks", []):
            if hook["id"] == hook_id:
                return hook
    raise AssertionError(f"{hook_id} hook not found in .pre-commit-config.yaml")


def hook_script(hook_id: str) -> str:
    """The named hook's script, exactly as pre-commit invokes it."""
    return str(hook_entry(hook_id)["args"][-1])


def bash_can_run_scripts() -> bool:
    """Whether ``bash`` on this platform can actually execute a script.
    On Windows runners ``bash`` may be WSL's, which exits non-zero when no distro is installed.
    """
    try:
        probe = subprocess.run(["bash", "-c", "exit 0"], capture_output=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return False
    return probe.returncode == 0


needs_bash = pytest.mark.skipif(
    not bash_can_run_scripts(),
    reason="pre-commit hook scripts are POSIX shell; no usable bash on this platform",
)


def run_hook_script(script: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    """Run a hook script with *cwd* as the repo root it scans."""
    return subprocess.run(
        ["bash", "-c", script],
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def core_tree(tmp_path: Path, files: dict[str, str]) -> Path:
    """Build an isolated ``geoparquet_io/core/`` tree and return its repo root.
    ``files`` keys are paths relative to ``geoparquet_io/core/`` and may name a subdirectory.
    """
    core_dir = tmp_path / "geoparquet_io" / "core"
    core_dir.mkdir(parents=True)
    for name, content in files.items():
        target = core_dir / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    return tmp_path
