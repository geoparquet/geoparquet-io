"""Run the fenced ``bash`` and ``python`` examples in ``docs/guide/*.md`` as tests.
``parser`` finds the blocks, ``seeder`` builds their inputs and ``collector`` makes pytest items.
"""

from tests.docs_examples.parser import (
    DIRECTIVE_KEYWORDS,
    EXECUTABLE_LANGUAGES,
    INERT_LANGUAGES,
    Block,
    Directives,
    DirectiveSyntaxError,
    iter_blocks,
    iter_fences,
    strip_prompts,
)
from tests.docs_examples.seeder import SEED_FILES, seed_workdir

__all__ = [
    "DIRECTIVE_KEYWORDS",
    "EXECUTABLE_LANGUAGES",
    "INERT_LANGUAGES",
    "SEED_FILES",
    "Block",
    "Directives",
    "DirectiveSyntaxError",
    "iter_blocks",
    "iter_fences",
    "seed_workdir",
    "strip_prompts",
]
