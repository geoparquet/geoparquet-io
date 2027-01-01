"""Profile report formatting utilities for benchmark profiling."""

from __future__ import annotations

import cProfile
from pathlib import Path


def save_profile_data(profiler: cProfile.Profile, output_path: Path) -> None:
    """Save cProfile data to a .prof file, creating parent directories."""
    # Ensure parent directory exists
    output_path.parent.mkdir(parents=True, exist_ok=True)

    # Save profile stats
    profiler.dump_stats(output_path)
