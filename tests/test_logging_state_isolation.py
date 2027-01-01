"""Every test starts from a known-clean ``geoparquet_io`` logger, not a restored snapshot.

A module-scoped fixture that runs ``--verbose`` raises the level before a snapshot is taken.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from pathlib import Path

import click
import duckdb
import pytest
from click.testing import CliRunner

from geoparquet_io.cli.decorators import ErrorBoundaryGroup
from geoparquet_io.core.logging_config import configure_verbose, setup_cli_logging
from tests.conftest import pristine_package_logging

PACKAGE_LOGGER = logging.getLogger("geoparquet_io")
ROOT_LOGGER = logging.getLogger()

REPO_ROOT = Path(__file__).resolve().parent.parent


def _boundary_result():
    """Invoke a throwaway ``ErrorBoundaryGroup`` whose command fails.

    The real ``cli`` would hide the leak: its callback resets the level on every invocation.
    """

    @click.group(cls=ErrorBoundaryGroup)
    def root():
        pass

    @root.command()
    def boom():
        raise duckdb.InvalidInputException(
            "Invalid Input Error: Geoparquet metadata does not have a columns object"
        )

    return CliRunner().invoke(root, ["boom"])


class TestTheGuardSetsAKnownState:
    """What the guard puts in place: level, handlers and ``propagate``.

    No module-level flag records verbosity; the logger's level is the state.
    """

    def test_a_raised_level_is_gone_on_entry_not_merely_on_exit(self):
        """Entering the guard cleans the level; it does not record it."""
        configure_verbose(True)
        assert PACKAGE_LOGGER.level == logging.DEBUG

        with pristine_package_logging():
            assert PACKAGE_LOGGER.level == logging.NOTSET

    def test_handlers_are_gone_on_entry(self):
        setup_cli_logging(verbose=True)
        assert PACKAGE_LOGGER.handlers

        with pristine_package_logging():
            assert PACKAGE_LOGGER.handlers == []

    def test_a_child_logger_is_cleaned_too(self):
        """``get_logger(__name__)`` hands out children, and the record that
        broke the boundary tests is logged on ``geoparquet_io.cli.decorators``."""
        child = logging.getLogger("geoparquet_io.cli.decorators")
        child.setLevel(logging.DEBUG)
        child.propagate = False

        with pristine_package_logging():
            assert child.level == logging.NOTSET
            assert child.propagate is True

    def test_a_root_level_that_would_switch_debug_back_on_is_clamped(self):
        """The package loggers sit at ``NOTSET``, so a root left at DEBUG would re-enable them."""
        ROOT_LOGGER.setLevel(logging.DEBUG)
        try:
            with pristine_package_logging():
                assert PACKAGE_LOGGER.getEffectiveLevel() > logging.DEBUG
        finally:
            ROOT_LOGGER.setLevel(logging.WARNING)

    def test_the_root_level_is_handed_back(self):
        """The root belongs to pytest, not to us."""
        before = ROOT_LOGGER.level
        with pristine_package_logging():
            pass
        assert ROOT_LOGGER.level == before

    def test_an_explicit_log_level_is_not_clamped_away(self):
        """``--log-level=DEBUG`` is a developer asking for output, not a leak."""
        ROOT_LOGGER.setLevel(logging.DEBUG)
        try:
            with pristine_package_logging(guard_root=False):
                assert ROOT_LOGGER.level == logging.DEBUG
        finally:
            ROOT_LOGGER.setLevel(logging.WARNING)

    def test_the_guard_cleans_up_even_when_the_body_raises(self):
        with pytest.raises(RuntimeError), pristine_package_logging():
            setup_cli_logging(verbose=True)
            raise RuntimeError("a failing test still has to leave the logger clean")

        assert PACKAGE_LOGGER.level == logging.NOTSET
        assert PACKAGE_LOGGER.handlers == []


@pytest.fixture(scope="module", autouse=True)
def _poison_before_any_test_in_this_module():
    """Poison the package and root loggers from a module-scoped fixture, then undo it.

    Module-scoped setup runs before the autouse guard in ``tests/conftest.py``.
    """
    root_level = ROOT_LOGGER.level
    setup_cli_logging(verbose=True, use_colors=False)  # DEBUG + a stream handler
    ROOT_LOGGER.setLevel(logging.DEBUG)
    yield
    PACKAGE_LOGGER.setLevel(logging.NOTSET)
    PACKAGE_LOGGER.handlers[:] = []
    PACKAGE_LOGGER.propagate = True
    ROOT_LOGGER.setLevel(root_level)


class TestAPoisonedWorkerStillStartsClean:
    """Every test in this module runs on a worker poisoned before it started."""

    def test_the_level_did_not_survive_into_this_test(self):
        assert PACKAGE_LOGGER.level == logging.NOTSET
        assert PACKAGE_LOGGER.getEffectiveLevel() > logging.DEBUG

    def test_the_stream_handler_did_not_survive_into_this_test(self):
        assert PACKAGE_LOGGER.handlers == []

    def test_the_boundary_still_answers_with_an_error_line_and_no_traceback(self):
        """The error boundary gives one error line, no traceback, on a poisoned worker."""
        result = _boundary_result()

        assert result.exit_code == 1
        assert "Error: Invalid Input Error: Geoparquet metadata" in result.output
        assert "Traceback" not in result.output


def test_this_test_did_not_inherit_a_raised_level():
    """The invariant the autouse guard buys, asserted from inside a test."""
    assert PACKAGE_LOGGER.level != logging.DEBUG
    assert PACKAGE_LOGGER.getEffectiveLevel() > logging.DEBUG


@pytest.mark.integration
def test_the_poisoning_orders_no_longer_fail_the_error_boundary_tests():
    """The error-boundary tests pass after the tests that poison the loggers.

    A subprocess fixes the order; under ``-n auto`` the scheduler decides it.
    """
    boundary = "tests/test_cli_error_boundary.py"
    orders = [
        # `TestAddBboxCLI` is the smallest real poisoner: its module-scoped fixture runs `gpio add
        # bbox --verbose` before any function-scoped fixture.
        [
            "tests/test_add.py::TestAddBboxCLI",
            f"{boundary}::TestTheRootGroupIsTheBoundary"
            "::test_a_duckdb_error_reaches_the_user_as_an_error_line",
            f"{boundary}::TestInnerHandlersStillRunFirst"
            "::test_a_refusal_the_inner_handler_declines_still_becomes_an_error_line",
        ],
        [
            "tests/test_cli_error_boundary.py::test_a_rejected_file_gets_an_error_line_and_exit_one[inspect head]",
            "tests/test_decorators.py::TestVerboseOption::test_verbose_option_adds_flag",
            "tests/test_cli_error_boundary.py::TestTheRootGroupIsTheBoundary"
            "::test_a_duckdb_error_reaches_the_user_as_an_error_line",
        ],
    ]
    # The child must not inherit the parent run's coverage hooks, xdist worker
    # identity, shuffle seed or extra flags -- CI supplies --cov and -n auto to the outer run.
    dropped = (
        "COV_CORE",
        "PYTEST_XDIST",
        "PYTEST_ADDOPTS",
        "PYTEST_CURRENT_TEST",
        "GPIO_TEST_SHUFFLE",
    )
    env = {k: v for k, v in os.environ.items() if not k.startswith(dropped)}

    for order in orders:
        run = subprocess.run(
            [
                sys.executable,
                "-m",
                "pytest",
                "-p",
                "no:cacheprovider",
                "-p",
                "no:randomly",
                "-n",
                "0",
                "-q",
                "--no-header",
                *order,
            ],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=900,
        )
        assert run.returncode == 0, f"{order}\n{run.stdout}{run.stderr}"
