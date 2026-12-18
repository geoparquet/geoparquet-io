"""Meta-tests for the CI wiring: the `all-checks` aggregator, the branch
ruleset that requires it (G10).

Before `all-checks`, the branch ruleset named 13 contexts one by one
(`lint`, `security`, `notebooks` and ten `test` cells) while
`scripts/apply_branch_protection.sh` said 14. Every job added since --
`embeddable-import`, `test-duckdb-2`, `docs-examples` -- could fail with the
merge button still green, because nobody remembered to add its context to the
ruleset. One aggregator job that `needs:` every other job, plus a ruleset that
requires only that job and `pr-title`, makes a new job a gate the moment it is
added to tests.yml, and these tests stop the aggregator's `needs:` list from
drifting away from the job list.

`pr-title` stays in its own workflow and its own required context: it must
rerun when a title is edited (`pull_request: edited`), and re-triggering the
whole suite on a title edit would let a trivially re-run `all-checks` overwrite
the real one.

These run in the fast lane: they only parse YAML and text, and the gate step
test runs a short bash script.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests._ci_matrix import EVENTS, cells

PROJECT_ROOT = Path(__file__).parent.parent
WORKFLOWS = PROJECT_ROOT / ".github" / "workflows"
BRANCH_PROTECTION = PROJECT_ROOT / "scripts" / "apply_branch_protection.sh"

AGGREGATOR = "all-checks"

# Jobs whose `if:` skips them by design on some events (slow-tests runs on
# push/schedule/dispatch or a labelled PR; network-tests never runs on a PR).
# For these alone `skipped` counts as a pass; any other skipped job fails
# `all-checks`, because a required job that silently stops running is exactly
# the hole the aggregator exists to close.
SKIPPABLE_JOBS = {"slow-tests", "network-tests"}

# The only contexts the ruleset may require.
REQUIRED_CONTEXTS = ["all-checks", "pr-title"]

# A line of the gate step: `check <job-id> "$<VAR>" <skip-ok|required>`.
CHECK_LINE = re.compile(r'^\s*check\s+(\S+)\s+"\$(\w+)"\s+(skip-ok|required)\s*$', re.M)


def _load_workflow(name: str) -> dict[str, Any]:
    path = WORKFLOWS / name
    assert path.exists(), f"{name} workflow missing"
    # encoding is explicit: the workflows contain em-dashes, and Windows
    # defaults to cp1252.
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


@pytest.fixture()
def tests_jobs() -> dict[str, Any]:
    return _load_workflow("tests.yml")["jobs"]


@pytest.fixture()
def aggregator(tests_jobs: dict[str, Any]) -> dict[str, Any]:
    assert AGGREGATOR in tests_jobs, (
        f"tests.yml has no `{AGGREGATOR}` job. The branch ruleset requires it; "
        "without it no PR can merge, and without the ruleset requiring it every "
        "job not named one by one in the ruleset is advisory."
    )
    return tests_jobs[AGGREGATOR]


@pytest.fixture()
def gate_step(aggregator: dict[str, Any]) -> dict[str, Any]:
    steps = aggregator.get("steps", [])
    assert len(steps) == 1, f"`{AGGREGATOR}` must have exactly one step, the result check"
    return steps[0]


def _needs(job: dict[str, Any]) -> list[str]:
    needs = job.get("needs", [])
    return [needs] if isinstance(needs, str) else list(needs)


class TestAllChecksJob:
    def test_runs_even_when_a_needed_job_failed(self, aggregator: dict[str, Any]):
        # Without always(), a failed dependency SKIPS all-checks, and GitHub
        # treats a skipped required check as passing.
        condition = str(aggregator.get("if", "")).strip()
        assert condition in ("always()", "${{ always() }}"), (
            f"`{AGGREGATOR}` must run with `if: always()`, got {condition!r}"
        )

    def test_needs_every_other_job(self, tests_jobs: dict[str, Any], aggregator: dict[str, Any]):
        needs = _needs(aggregator)
        assert len(needs) == len(set(needs)), f"duplicate entries in needs: {needs}"
        expected = set(tests_jobs) - {AGGREGATOR}
        assert set(needs) == expected, (
            f"`{AGGREGATOR}` needs must equal every other job in tests.yml. "
            f"missing: {sorted(expected - set(needs))}, "
            f"unknown: {sorted(set(needs) - expected)}"
        )

    def test_no_other_job_depends_on_another(self, tests_jobs: dict[str, Any]):
        # A `needs:` edge between two gated jobs would turn a failure upstream
        # into a `skipped` downstream, which the gate step reads as a failure
        # for most jobs but as a pass for SKIPPABLE_JOBS.
        chained = {
            job_id: _needs(job)
            for job_id, job in tests_jobs.items()
            if job_id != AGGREGATOR and _needs(job)
        }
        assert not chained, f"jobs other than `{AGGREGATOR}` declare needs: {chained}"

    def test_skippable_jobs_are_exactly_the_conditional_ones(self, tests_jobs: dict[str, Any]):
        conditional = {
            job_id for job_id, job in tests_jobs.items() if job_id != AGGREGATOR and "if" in job
        }
        assert conditional == SKIPPABLE_JOBS, (
            "The jobs allowed to be skipped must be exactly the jobs with a "
            f"job-level `if:`. conditional: {sorted(conditional)}, "
            f"allowed to skip: {sorted(SKIPPABLE_JOBS)}"
        )

    def test_gate_step_checks_every_needed_job_once(
        self, aggregator: dict[str, Any], gate_step: dict[str, Any]
    ):
        env = gate_step.get("env", {})
        script = gate_step.get("run", "")
        checks = CHECK_LINE.findall(script)
        checked_jobs = [job for job, _var, _mode in checks]
        assert sorted(checked_jobs) == sorted(_needs(aggregator)), (
            "the gate step must run `check` exactly once for every needed job; "
            f"checked: {sorted(checked_jobs)}"
        )
        for job, var, mode in checks:
            assert env.get(var, "").replace(" ", "") == f"${{{{needs.{job}.result}}}}", (
                f"check {job} reads ${var}, which must be set from needs.{job}.result"
            )
            expected_mode = "skip-ok" if job in SKIPPABLE_JOBS else "required"
            assert mode == expected_mode, f"check {job} must be {expected_mode}, got {mode}"

    @pytest.mark.skipif(
        sys.platform == "win32" or shutil.which("bash") is None,
        reason="the gate step is a bash script that runs on ubuntu-latest",
    )
    @pytest.mark.parametrize(
        ("overrides", "passes"),
        [
            ({}, True),
            ({"slow-tests": "skipped", "network-tests": "skipped"}, True),
            ({"lint": "failure"}, False),
            ({"test": "cancelled"}, False),
            ({"docs-examples": "skipped"}, False),
            ({"slow-tests": "failure"}, False),
            ({"network-tests": "cancelled"}, False),
            ({"embeddable-import": ""}, False),
        ],
    )
    def test_gate_step_verdict(
        self,
        aggregator: dict[str, Any],
        gate_step: dict[str, Any],
        tmp_path: Path,
        overrides: dict[str, str],
        passes: bool,
    ):
        """Run the gate script with the results GitHub would hand it."""
        results = dict.fromkeys(_needs(aggregator), "success")
        results.update(overrides)
        env = dict(os.environ)
        for var, expression in gate_step["env"].items():
            job = re.fullmatch(r"\$\{\{\s*needs\.([\w-]+)\.result\s*\}\}", expression).group(1)
            env[var] = results[job]
        script = tmp_path / "gate.sh"
        script.write_text(gate_step["run"], encoding="utf-8")
        proc = subprocess.run(
            ["bash", "-euo", "pipefail", str(script)],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert (proc.returncode == 0) is passes, (
            f"results {overrides or 'all success'}: exit {proc.returncode}\n{proc.stdout}{proc.stderr}"
        )


class TestTriggers:
    def test_a_pr_branch_runs_the_workflow_once(self):
        # A branch with an open PR gets its run from `pull_request`; listing it
        # under `push` too starts a second, identical run on every push.
        workflow = _load_workflow("tests.yml")
        # PyYAML reads the bare key `on` as the boolean True.
        triggers = workflow.get("on", workflow.get(True))
        branches = triggers["push"]["branches"]
        assert branches == ["main", "refactor"], f"tests.yml push branches: {branches}"
        assert triggers["pull_request"]["branches"] == ["main"]
        # A new push to a PR cancels its old run; runs on main never cancel
        # each other.
        group = workflow["concurrency"]["group"].replace(" ", "")
        assert group == (
            "${{github.workflow}}-${{github.event_name=='pull_request'&&github.ref||github.run_id}}"
        )


def _ruleset_contexts() -> list[str]:
    text = BRANCH_PROTECTION.read_text(encoding="utf-8")
    return re.findall(r'\{\s*context:\s*"([^"]+)"\s*\}', text)


class TestBranchRuleset:
    def test_requires_exactly_all_checks_and_pr_title(self):
        contexts = _ruleset_contexts()
        assert contexts == REQUIRED_CONTEXTS, (
            f"apply_branch_protection.sh must require exactly {REQUIRED_CONTEXTS}; "
            f"it lists {len(contexts)}: {contexts}"
        )

    def test_comments_do_not_count_a_stale_number_of_checks(self):
        text = BRANCH_PROTECTION.read_text(encoding="utf-8")
        stale = re.findall(r"\b(\d+) (?:status )?checks\b", text)
        assert all(int(n) == len(REQUIRED_CONTEXTS) for n in stale), (
            f"apply_branch_protection.sh counts checks as {stale}, "
            f"but requires {len(REQUIRED_CONTEXTS)}"
        )

    def test_pr_title_workflow_reports_the_pr_title_context(self):
        workflow = _load_workflow("pr-title.yml")
        jobs = workflow["jobs"]
        assert "pr-title" in jobs, "pr-title.yml lost its `pr-title` job"
        assert jobs["pr-title"].get("name", "pr-title") == "pr-title"
        # PyYAML reads the bare key `on` as the boolean True.
        triggers = workflow.get("on", workflow.get(True))
        assert "edited" in triggers["pull_request"]["types"], (
            "pr-title must rerun when the title is edited; that is why it is "
            "its own workflow and its own required context"
        )


PR_TEST_CELLS = [
    {"os": "ubuntu-latest", "python-version": "3.11"},
    {"os": "ubuntu-latest", "python-version": "3.13"},
    {"os": "windows-latest", "python-version": "3.13"},
]
MAIN_TEST_CELLS = [*PR_TEST_CELLS, {"os": "macos-latest", "python-version": "3.13"}]
SLOW_OSES = ["ubuntu-latest", "windows-latest"]
NIGHTLY_SLOW_OSES = [*SLOW_OSES, "macos-latest"]

# Cells per event: (`test` cells, `slow-tests` operating systems).
EXPECTED_CELLS = {
    "pull_request": (PR_TEST_CELLS, SLOW_OSES),
    "push": (MAIN_TEST_CELLS, SLOW_OSES),
    "schedule": (MAIN_TEST_CELLS, NIGHTLY_SLOW_OSES),
    "workflow_dispatch": (MAIN_TEST_CELLS, NIGHTLY_SLOW_OSES),
}

# The jobs whose cells name a Python version, and so must run that version.
MATRIX_PYTHON_JOBS = ("test", "slow-tests")
INTERPRETER_CHECK = "Check the interpreter matches the cell"


class TestMatrix:
    """Which cells run on which event, and that each runs its own Python."""

    def test_cells_per_event(self, tests_jobs: dict[str, Any]):
        """A pull request runs the 3.11 floor with coverage, 3.13, and Windows.

        macOS joins after merge: in the 30 days to 2026-12-14 no macOS fast
        cell failed unless every cell failed. Python 3.10 reached EOL on
        2026-10-04, so CI starts at 3.11. 3.12 runs on every pull request in
        `test-duckdb-2`.
        """
        assert set(EXPECTED_CELLS) == set(EVENTS)
        for event, (test_cells, slow_oses) in EXPECTED_CELLS.items():
            assert cells(tests_jobs["test"], event) == test_cells, event
            slow = cells(tests_jobs["slow-tests"], event)
            assert [cell["os"] for cell in slow] == slow_oses, event
            assert {cell["python-version"] for cell in slow} == {"3.11"}, event
        duckdb_2_steps = yaml.safe_dump(tests_jobs["test-duckdb-2"]["steps"])
        assert "--python 3.12" in duckdb_2_steps

    def test_cells_run_their_own_python(self, tests_jobs: dict[str, Any], tmp_path: Path):
        """UV_PYTHON picks the cell's version; the step after install proves it.

        Without UV_PYTHON, a `.python-version` file would pin every cell to one
        interpreter while the job names still claimed three.
        """
        for job_id in MATRIX_PYTHON_JOBS:
            job = tests_jobs[job_id]
            uv_python = job.get("env", {}).get("UV_PYTHON", "").replace(" ", "")
            assert uv_python == "${{matrix.python-version}}", job_id
            names = [step.get("name", "") for step in job["steps"]]
            check = names.index(INTERPRETER_CHECK)
            assert check == names.index("Install dependencies") + 1, job_id
            step = job["steps"][check]
            assert step["env"]["EXPECTED"].replace(" ", "") == "${{matrix.python-version}}"
        if sys.platform == "win32":
            return  # the step runs under bash on every runner; run it on POSIX
        # The step runs the venv's python through uv; the current interpreter
        # stands in for it.
        script = step["run"].replace("uv run --no-sync python", shlex.quote(sys.executable))
        running = f"{sys.version_info.major}.{sys.version_info.minor}"
        for expected, passes in ((running, True), ("2.7", False)):
            proc = subprocess.run(
                ["bash", "-c", script],
                env={**os.environ, "EXPECTED": expected},
                capture_output=True,
                text=True,
                check=False,
            )
            assert (proc.returncode == 0) is passes, proc.stdout + proc.stderr
