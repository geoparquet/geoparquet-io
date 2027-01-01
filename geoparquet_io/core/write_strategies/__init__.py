"""Write strategies for GeoParquet output, for writes that need a metadata rewrite."""

from __future__ import annotations

from functools import lru_cache

from .base import (
    BaseWriteStrategy,
    WriteStrategy,
    needs_metadata_rewrite,
)


class WriteStrategyFactory:
    """Factory for creating write strategies."""

    _strategy_classes: dict = {}
    _initialized = False

    @classmethod
    def _ensure_initialized(cls) -> None:
        """Lazily initialize strategy classes to avoid circular imports."""
        if cls._initialized:
            return

        from .arrow_memory import ArrowMemoryStrategy
        from .arrow_streaming import ArrowStreamingStrategy
        from .disk_rewrite import DiskRewriteStrategy
        from .duckdb_kv import DuckDBKVStrategy

        cls._strategy_classes = {
            WriteStrategy.ARROW_MEMORY: ArrowMemoryStrategy,
            WriteStrategy.ARROW_STREAMING: ArrowStreamingStrategy,
            WriteStrategy.DUCKDB_KV: DuckDBKVStrategy,
            WriteStrategy.DISK_REWRITE: DiskRewriteStrategy,
        }
        cls._initialized = True

    @classmethod
    @lru_cache(maxsize=4)
    def get_strategy(cls, strategy: WriteStrategy) -> BaseWriteStrategy:
        """Get the cached strategy instance for an enum value."""
        cls._ensure_initialized()
        return cls._strategy_classes[strategy]()

    @classmethod
    def clear_cache(cls) -> None:
        """
        Clear the strategy instance cache.

        Useful for testing.
        """
        cls.get_strategy.cache_clear()


__all__ = [
    "WriteStrategy",
    "WriteStrategyFactory",
    "BaseWriteStrategy",
    "needs_metadata_rewrite",
]
