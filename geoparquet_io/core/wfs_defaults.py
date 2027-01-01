"""Lightweight defaults shared by WFS clients and CLI options."""

from typing import Final

# The default page size for every WFS entry point. It must stay inside the CLI option's
# `click.IntRange(1000, 500000)`.
DEFAULT_WFS_PAGE_SIZE: Final[int] = 100_000
