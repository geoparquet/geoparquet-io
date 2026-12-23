"""Skip notebooks CI cannot execute; each must carry an ``nbsignal: illustrative`` directive.
``collect_ignore`` would not work: pytest bypasses it for files passed explicitly.
"""

import pytest

#: Notebooks nbmake must not execute. Keep this list as short as the truth allows.
ILLUSTRATIVE_NOTEBOOKS = {
    # Every cell uploads to S3/GCS/Azure.
    "05_cloud_workflows.ipynb": (
        "illustrative only: every cell uploads to cloud storage and needs live "
        "credentials. See the note at the top of the notebook."
    ),
}


def pytest_collection_modifyitems(items):
    """Skip the illustrative notebooks however they were passed to pytest."""
    for item in items:
        reason = ILLUSTRATIVE_NOTEBOOKS.get(item.path.name)
        if reason is not None:
            item.add_marker(pytest.mark.skip(reason=reason))
