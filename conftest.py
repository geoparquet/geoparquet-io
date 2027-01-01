"""Repository-root pytest configuration.
``pytest_collect_file`` lives here because docs/guide is outside ``tests/``.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# Subprocess tests run `gpio` by name: make that this environment's, not another install.
os.environ["PATH"] = os.pathsep.join([str(Path(sys.executable).parent), os.environ["PATH"]])

DOCS_GUIDE = Path(__file__).parent / "docs" / "guide"


def pytest_collect_file(parent, file_path: Path):
    """Collect ``docs/guide/*.md`` as documentation-example test files."""
    if file_path.suffix != ".md" or file_path.parent != DOCS_GUIDE:
        return None
    from tests.docs_examples.collector import DocExampleFile

    return DocExampleFile.from_parent(parent, path=file_path)
