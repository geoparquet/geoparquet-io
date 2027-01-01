#!/usr/bin/env python3

"""Admin partition dataset abstraction layer."""

import hashlib
import os
import re
import shutil
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path

import duckdb

from geoparquet_io.core import duckdb_utils
from geoparquet_io.core.compression import resolve_codec
from geoparquet_io.core.crs_utils import reproject_to_source_sql, transform_geom_sql
from geoparquet_io.core.duckdb_metadata import get_per_row_group_bbox_stats
from geoparquet_io.core.duckdb_utils import (
    build_spatial_join_condition,
    build_spatial_join_query,
    fetch_one,
    get_duckdb_connection,
    orphaned_spill_dirs,
    pin_duckdb_settings,
    quote_identifier,
    s3_config_scope,
    spill_directory,
    sql_literal,
    sql_path,
    sweep_orphaned_spill_dirs,
)
from geoparquet_io.core.exceptions import (
    FileNotFoundGeoParquetError,
    InvalidParameterError,
    RemoteAccessError,
)
from geoparquet_io.core.file_utils import (
    _SPILL_LOCK_NAME,
    _spill_base_lock,
    _staging_directory_owner,
    atomic_write,
    glob_matches,
    has_glob_pattern,
    sweep_orphaned_dirs,
    sweep_orphaned_staging_dirs,
)
from geoparquet_io.core.geo_metadata import QuerySource, bounds_of
from geoparquet_io.core.logging_config import debug, info, warn
from geoparquet_io.core.memory_limits import open_bounded_connection, scoped_write_memory_limit
from geoparquet_io.core.overture import (
    OVERTURE_RELEASE_PATTERN,
    get_latest_overture_release,
    release_order,
)
from geoparquet_io.core.remote import is_remote_url


class _BoundedAdminSource(str):
    """SQL relation already filtered and simplified for one input extent."""


# Cache age threshold in seconds (6 months)
CACHE_AGE_THRESHOLD_SECONDS = 6 * 30 * 24 * 60 * 60  # ~180 days

# Degrees; ~11 m near the equator. Trades near-border accuracy for smaller caches. Layers are
# simplified independently, so shared borders are not perfectly coincident.
_OVERTURE_SIMPLIFY_TOLERANCE_DEG = 0.0001

# ``IS NOT FALSE`` (not ``= true``) keeps land polygons whose flag is NULL and drops only
# explicitly-maritime (EEZ) ones.
_OVERTURE_LAND_FILTER = "is_land IS NOT FALSE"

# Overture files Saba (XS), Sint Eustatius (XE) and Jan Mayen (XJ) under placeholder codes,
# which the X* filter would drop. Other X* codes (XK, ...) have no ISO code and stay excluded.
_OVERTURE_PLACEHOLDER_CODE_REMAP = {"XE": "BQ", "XS": "BQ", "XJ": "SJ"}


def _overture_country_code_sql(col: str = "country") -> str:
    """The country code for ``col``, with Overture's placeholder codes remapped.
    The remap is idempotent, so it is safe on a cache that already stores remapped codes.
    """
    whens = " ".join(
        f"WHEN {col} = {sql_literal(raw)} THEN {sql_literal(iso)}"
        for raw, iso in _OVERTURE_PLACEHOLDER_CODE_REMAP.items()
    )
    return f"CASE {whens} ELSE {col} END"


# Per-level subtypes, projected columns and row filters. The cache producer and the no-cache
# filter both read this, so an unknown level fails loudly.
_OVERTURE_LEVEL_CACHE_CONFIG: dict[str, dict[str, list[str]]] = {
    "country": {
        # Dependencies (Puerto Rico, Greenland, ...) carry ISO codes too, and Overture keeps them
        # out of the sovereign's polygon. Only sub-hectare border slivers overlap.
        "subtypes": ["country", "dependency"],
        "cols": ["bbox", "country", "subtype"],
        # Exclude Antarctica and the disputed/uncoded X* territories — applied
        # to the remapped code so BQ/SJ survive.
        "extra_filters": [f"{_overture_country_code_sql()} NOT LIKE 'X%'", "country != 'AQ'"],
    },
    "region": {
        # Only the country level widens: a dependency polygon is country-shaped,
        # so admitting it here would shadow the regions nested inside it.
        "subtypes": ["region"],
        "cols": ["bbox", "country", "region", "subtype"],
        "extra_filters": [],
    },
}


def _overture_subtype_sql(subtypes: list[str]) -> str:
    """Render an ``IN`` predicate over the given subtypes."""
    return "subtype IN ({})".format(", ".join(sql_literal(s) for s in subtypes))


def _overture_subtypes_for_levels(levels: list[str]) -> list[str]:
    """Overture subtypes backing the given levels, in order, without repeats."""
    subtypes: list[str] = []
    for level in levels:
        for subtype in _OVERTURE_LEVEL_CACHE_CONFIG.get(level, {}).get("subtypes", []):
            if subtype not in subtypes:
                subtypes.append(subtype)
    return subtypes


def _level_cache_config(level: str) -> dict[str, list[str]]:
    """The cache config for ``level``, or raise for an unconfigured level."""
    try:
        return _OVERTURE_LEVEL_CACHE_CONFIG[level]
    except KeyError:
        raise ValueError(f"No per-level cache config for admin level: {level!r}") from None


def _remove_stale_level_caches(cache_dir: Path, version: str, level: str, cache_path: Path) -> None:
    """Delete this level's superseded cache files for ``version``.
    The cache key encodes the filters, so any other file for this level and version is stale.
    """
    for stale in cache_dir.glob(f"overture-{version}-{level}*.parquet"):
        if stale == cache_path:
            continue
        try:
            stale.unlink()
        except OSError:
            pass  # A cache we cannot delete is not worth failing the run over.

    current_parts = cache_dir / f".{cache_path.stem}-parts"
    sweep_orphaned_dirs(
        cache_dir,
        lambda: (
            (str(parts), None)
            for parts in cache_dir.glob(f".overture-*-{level}*-parts")
            if parts != current_parts or cache_path.exists()
        ),
        minimum_age=0,
    )


def _overture_level_predicate(level: str) -> str | None:
    """The full row predicate for one Overture admin level, or ``None`` with no cache config.
    It is exactly the ``WHERE`` the level's cache is built with.
    """
    config = _OVERTURE_LEVEL_CACHE_CONFIG.get(level)
    if not config:
        return None
    return " AND ".join(
        [
            _overture_subtype_sql(config["subtypes"]),
            _OVERTURE_LAND_FILTER,
            *config["extra_filters"],
        ]
    )


def _overture_levels_predicate(levels: list[str]) -> str | None:
    """OR together the row predicates of ``levels``, so one level's filters never leak onto another.
    Parenthesised when it contains an ``OR``, because callers AND it with an extent filter.
    """
    seen: list[str] = []
    for level in levels:
        if level not in seen:
            seen.append(level)
    predicates = [p for p in (_overture_level_predicate(level) for level in seen) if p]
    if not predicates:
        return None
    if len(predicates) == 1:
        return predicates[0]
    return "({})".format(" OR ".join(f"({p})" for p in predicates))


def get_cache_dir() -> Path:
    """Get the cache directory for admin datasets: ~/.geoparquet-io/cache/admin/"""
    return Path.home() / ".geoparquet-io" / "cache" / "admin"


def get_cached_path(dataset: "AdminDataset") -> Path:
    """Get the expected cache file path for a dataset."""
    cache_dir = get_cache_dir()
    dataset_name = dataset.get_default_prefix()  # "gaul", "overture", "current"
    version = dataset.get_version()
    filename = f"{dataset_name}-{version}.parquet"
    return cache_dir / filename


def check_cache_age(cache_file: Path) -> str | None:
    """Return a warning message if a cache file is older than 6 months, else None."""
    if not cache_file.exists():
        return None

    file_mtime = cache_file.stat().st_mtime
    age_seconds = time.time() - file_mtime

    if age_seconds >= CACHE_AGE_THRESHOLD_SECONDS:
        age_days = int(age_seconds / (24 * 60 * 60))
        age_months = age_days // 30
        return (
            f"Cached admin dataset is {age_months} months old. "
            f"Consider clearing cache with --clear-cache to get updated data."
        )

    return None


def spill_dir_bytes(paths: Iterable[Path]) -> int:
    """Total size of the files under each of ``paths``; unreadable entries count as zero."""
    total = 0
    for path in paths:
        for entry in Path(path).rglob("*"):
            try:
                if entry.is_file():
                    total += entry.stat().st_size
            except OSError:
                continue
    return total


def cache_spill_dirs(cache_dir: Path | None = None) -> list[Path]:
    """Leftover spill directories in the admin cache whose owning process has exited.
    A concurrent run's scratch space is never listed.
    """
    return [
        Path(p) for p in orphaned_spill_dirs(get_cache_dir() if cache_dir is None else cache_dir)
    ]


def _cache_inventory(cache_dir: Path) -> dict[str, list[Path]]:
    """The cache entries confirmation prices and cleanup removes."""
    roots = [cache_dir] + [
        path
        for path in cache_dir.glob(".overture-*-parts")
        if path.is_dir() and not path.is_symlink()
    ]
    return {
        "roots": roots,
        "files": [path for root in roots for path in root.glob("*.parquet")],
        "spill_dirs": cache_spill_dirs(cache_dir),
        "staging_dirs": [
            Path(path) for root in roots for path in sweep_orphaned_staging_dirs(root, dry_run=True)
        ],
    }


def clear_cache(confirm: bool = False) -> dict | None:
    """Clear level caches, completed object parts, and abandoned cache scratch.
    Returns deletion stats per group; if `confirm` is False, None or {"cancelled": True}.
    """
    if not confirm:
        return {"cancelled": True}

    cache_dir = get_cache_dir()

    empty = {
        "files_deleted": 0,
        "bytes_freed": 0,
        "spill_dirs_deleted": 0,
        "spill_bytes_freed": 0,
        "staging_dirs_deleted": 0,
        "staging_bytes_freed": 0,
    }
    if not cache_dir.exists():
        return empty

    files_deleted = 0
    bytes_freed = 0

    entries = _cache_inventory(cache_dir)
    sizes = {
        path: spill_dir_bytes([path]) for path in entries["spill_dirs"] + entries["staging_dirs"]
    }
    stages = []
    for root in entries["roots"]:
        owner = nullcontext() if root == cache_dir else _staging_directory_owner(root, wait=False)
        try:
            with owner:
                for cache_file in entries["files"]:
                    if cache_file.parent != root:
                        continue
                    try:
                        size = cache_file.stat().st_size
                        cache_file.unlink()
                        bytes_freed += size
                        files_deleted += 1
                    except OSError:
                        pass  # Ignore deletion errors.
                stages.extend(sweep_orphaned_staging_dirs(root))
                if root != cache_dir:
                    with _spill_base_lock(cache_dir):
                        (root / _SPILL_LOCK_NAME).unlink(missing_ok=True)
                        root.rmdir()
        except OSError:
            pass  # A live owner or inaccessible cache is left for a later run.

    removed = sweep_orphaned_spill_dirs(cache_dir)

    return {
        "files_deleted": files_deleted,
        "bytes_freed": bytes_freed,
        "spill_dirs_deleted": len(removed),
        "spill_bytes_freed": sum(sizes.get(Path(path), 0) for path in removed),
        "staging_dirs_deleted": len(stages),
        "staging_bytes_freed": sum(sizes.get(Path(path), 0) for path in stages),
    }


def get_or_cache_dataset(
    dataset: "AdminDataset",
    no_cache: bool = False,
    verbose: bool = False,
) -> str:
    """Get the data source for a dataset, downloading a remote one to the cache if needed.
    `no_cache` returns the remote URL; a local dataset returns its path as-is.
    """
    # Custom/local sources are not cached
    if dataset.source_path is not None:
        if verbose:
            debug(f"Using custom source (not cached): {dataset.source_path}")
        return dataset.source_path

    # Local files are not cached
    if not dataset.is_remote():
        return dataset.get_source()

    # If no_cache is requested, return remote URL directly
    if no_cache:
        if verbose:
            debug("Cache disabled, using remote source directly")
        return dataset.get_default_source()

    # Check for cached version
    cached_path = get_cached_path(dataset)

    # Check if cache exists and is valid (non-empty)
    if cached_path.exists() and cached_path.stat().st_size > 0:
        # Check and warn about old cache
        age_warning = check_cache_age(cached_path)
        if age_warning:
            warn(age_warning)

        if verbose:
            debug(f"Using cached dataset: {cached_path}")

        return str(cached_path)

    # Cache miss - need to download
    try:
        # Ensure cache directory exists
        cache_dir = get_cache_dir()
        cache_dir.mkdir(parents=True, exist_ok=True)

        info(f"Downloading {dataset.get_dataset_name()} to local cache...")
        info("This is a one-time download. Future runs will use the cached version.")

        # Download to cache
        result_path = dataset._download_to_cache(cached_path)

        info(f"Cached dataset at: {result_path}")
        return str(result_path)

    except PermissionError:
        warn("Cannot create cache directory. Using remote source directly.")
        return dataset.get_default_source()
    except Exception as e:
        warn(f"Failed to cache dataset: {e}. Using remote source directly.")
        return dataset.get_default_source()


class AdminDataset(ABC):
    """Base class for administrative partition datasets with hierarchical levels."""

    # Version identifier for this dataset release.
    # A subclass defines it, or overrides get_version() when the release changes.
    VERSION: str = "unknown"

    # The --write-memory limit for this dataset's cache downloads. Set by the commands that
    # have the flag; None means the ceiling-based default.
    memory_limit: str | None = None

    def __init__(self, source_path: str | None = None, verbose: bool = False):
        """Initialize the admin dataset; a None `source_path` uses the dataset's default."""
        self.source_path = source_path
        self.verbose = verbose

    def get_version(self) -> str:
        """Get the version identifier for this dataset, usually a release date."""
        return self.VERSION

    def _download_to_cache(self, cache_path: Path) -> Path:
        """Download the full remote dataset to `cache_path` with DuckDB and return that path."""

        source = self.get_default_source()
        cache_path.parent.mkdir(parents=True, exist_ok=True)

        with s3_config_scope(self.get_s3_config()):
            # Spill to a private leaf on the cache volume, never the cache dir itself: DuckDB's
            # spill filenames carry no connection identity, so two runs would overwrite each other.
            con = open_bounded_connection(
                load_spatial=True,
                load_httpfs=True,
                memory_limit=self.memory_limit,
                verbose=self.verbose,
                preserve_insertion_order=True,
                temp_directory=spill_directory(cache_path.parent),
            )
            try:
                # Get read options
                query = f"SELECT * FROM {self.table_reference(source)}"

                self._copy_to_cache(con, query, cache_path)
            finally:
                con.close()

        return cache_path

    def _copy_to_cache(self, con: duckdb.DuckDBPyConnection, query: str, cache_path: Path) -> None:
        """Publish only complete downloads, with the shared write memory and codec policy."""
        cache_codec = resolve_codec("ZSTD", 3, context="write")
        with (
            atomic_write(str(cache_path), reclaim_staging=True) as staged,
            scoped_write_memory_limit(con, self.memory_limit, self.verbose),
        ):
            con.execute(
                f"COPY ({query}) TO {sql_path(staged)} "
                f"(FORMAT PARQUET, {', '.join(cache_codec.duckdb_copy_options())})"
            )

    @abstractmethod
    def get_dataset_name(self) -> str:
        """Get the human-readable name of this dataset."""
        pass

    @abstractmethod
    def get_default_source(self) -> str:
        """Get the default source URL/path for this dataset."""
        pass

    @abstractmethod
    def get_available_levels(self) -> list[str]:
        """Get the hierarchical level names, such as ["continent", "country", "department"]."""
        pass

    @abstractmethod
    def get_level_column_mapping(self) -> dict[str, str]:
        """Get mapping from level names to dataset column names."""
        pass

    @abstractmethod
    def get_geometry_column(self) -> str:
        """Get the name of the geometry column in this dataset."""
        pass

    @abstractmethod
    def get_bbox_column(self) -> str | None:
        """Get the name of the bbox column in this dataset, or None."""
        pass

    def get_source(self) -> str:
        """Get the data source path (either custom or default)."""
        return self.source_path if self.source_path else self.get_default_source()

    def is_remote(self) -> bool:
        """Check if the data source is a remote URL (:func:`is_remote_url`)."""
        source = self.get_source()
        return is_remote_url(source)

    def validate_levels(self, levels: list[str]) -> None:
        """Raise InvalidParameterError if any requested level is not available."""
        available = self.get_available_levels()
        invalid = [level for level in levels if level not in available]
        if invalid:
            raise InvalidParameterError(
                "levels",
                f"Invalid levels for {self.get_dataset_name()}: {', '.join(invalid)}. "
                f"Available levels: {', '.join(available)}",
            )

    def get_partition_columns(self, levels: list[str]) -> list[str]:
        """Get the dataset's column names for the requested levels.
        Raises InvalidParameterError if any level is invalid.
        """
        self.validate_levels(levels)
        mapping = self.get_level_column_mapping()
        return [mapping[level] for level in levels]

    def supports_per_level_sources(self) -> bool:
        """Whether this dataset provides separate source files per admin level."""
        return False

    def get_source_for_level(self, level: str, no_cache: bool = False) -> str:
        """The source of one admin level, for a dataset that :meth:`supports_per_level_sources`."""
        raise NotImplementedError(f"{self.get_dataset_name()} has no per-level sources")

    def source_for_level(self, level: str, no_cache: bool = False) -> str | None:
        """The source a join of ``level`` reads, or ``None`` for the dataset's own source."""
        if not self.supports_per_level_sources():
            return None
        return self.get_source_for_level(level, no_cache=no_cache)

    def _source_for_join(
        self,
        level: str,
        no_cache: bool,
        extent: tuple[float, float, float, float] | None,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> tuple[str | None, str]:
        source = self.source_for_level(level, no_cache=no_cache)
        return source, self.table_reference(source)

    def get_read_parquet_options(self) -> dict:
        """Get additional read_parquet() options for this dataset, as names to values."""
        return {}

    def get_subtype_filter(self, levels: list[str], source: str | None = None) -> str | None:
        """Get the SQL WHERE clause selecting ``levels``, or None if the dataset has no subtypes.
        `source` is the resolved source: a raw release needs filters a pre-filtered cache does not.
        """
        return None

    def get_column_transform(self, level_name: str) -> str | None:
        """Get SQL that makes a level's values Vecorel-compliant, or None if none is needed."""
        return None

    def get_default_prefix(self) -> str:
        """Get the default output column prefix: the dataset name's first word, lowercased."""
        # Extract first word from dataset name and lowercase
        dataset_name = self.get_dataset_name()
        first_word = dataset_name.split()[0]
        return first_word.lower()

    def get_output_column_name(self, level_name: str, prefix: str | None = None) -> str:
        """Get the output column name for a level: ``prefix_level`` (default prefix if None).
        Prefix "admin" gives ``admin:level``; "vecorel" gives the Vecorel-compliant name.
        """
        if prefix is None:
            # Use dataset's default prefix with underscore format
            prefix = self.get_default_prefix()
            return f"{prefix}_{level_name}"
        elif prefix == "admin":
            # Special case: use colon format for "admin" prefix
            return f"admin:{level_name}"
        elif prefix == "vecorel":
            return self.get_vecorel_column_name(level_name)
        else:
            # Custom prefix with underscore format
            return f"{prefix}_{level_name}"

    def get_vecorel_column_name(self, level_name: str) -> str:
        """Get the Vecorel-compliant output column name; defaults to admin:{level_name}."""
        return f"admin:{level_name}"

    def get_s3_config(self) -> dict:
        """Return S3 configuration for this dataset. Override in subclasses.
        A public dataset returns ``"profile": None`` so an outer AWS profile cannot sign the read.
        """
        return {}

    @abstractmethod
    def configure_s3(self, con: duckdb.DuckDBPyConnection) -> None:
        """Configure S3 settings for this dataset, such as an endpoint; no-op by default."""
        pass  # Default: no custom S3 configuration needed (standard AWS S3)

    def table_reference(self, source: str | None = None) -> str:
        """Build ``read_parquet(<source>, <options>)`` from a RAW path or URL, escaped here.
        None reads the dataset's own source, raising FileNotFoundGeoParquetError if it is missing.
        """
        if source is None:
            source = self.get_source()
            if not self.is_remote() and not os.path.exists(source):
                raise FileNotFoundGeoParquetError(source, "admin dataset")
            if self.verbose:
                where = "remote dataset" if self.is_remote() else "local data source"
                debug(f"Using {where}: {source}")
        options = self.get_read_parquet_options()
        if not options:
            return sql_path(source)
        options_sql = ", ".join(f"{k}={v}" for k, v in options.items())
        return f"read_parquet({sql_path(source)}, {options_sql})"


class CurrentAdminDataset(AdminDataset):
    """
    Current built-in admin dataset (countries from source.coop).

    This is a wrapper around the existing country-level partition functionality.
    """

    # Version from source.coop countries dataset
    VERSION = "2024-01-01"

    def get_dataset_name(self) -> str:
        return "Current (source.coop countries)"

    def get_default_source(self) -> str:
        return "https://data.source.coop/cholmes/admin-boundaries/countries.parquet"

    def get_available_levels(self) -> list[str]:
        return ["country"]

    def get_level_column_mapping(self) -> dict[str, str]:
        return {"country": "country"}

    def get_geometry_column(self) -> str:
        return "geometry"

    def get_bbox_column(self) -> str | None:
        return "bbox"

    def get_s3_config(self) -> dict:
        return {"s3_endpoint": "data.source.coop", "s3_use_ssl": True, "profile": None}

    def configure_s3(self, con: duckdb.DuckDBPyConnection) -> None:
        """Configure S3 for source.coop endpoint."""
        con.execute("SET s3_endpoint='data.source.coop';")
        con.execute("SET s3_url_style='path';")
        con.execute("SET s3_use_ssl=true;")


class GAULAdminDataset(AdminDataset):
    """GAUL L2 Admin Boundaries: continent, country (GAUL0) and department (GAUL2) levels."""

    # GAUL dataset version (from source.coop release)
    VERSION = "2024-12-19"

    def get_dataset_name(self) -> str:
        return "GAUL L2 Admin Boundaries"

    def get_default_source(self) -> str:
        # Using S3 URL with wildcard pattern for by_country partitioning
        # DuckDB configured with source.coop endpoint in calling code
        return "s3://nlebovits/gaul-l2-admin/by_country/*.parquet"

    def get_available_levels(self) -> list[str]:
        return ["continent", "country", "department"]

    def get_level_column_mapping(self) -> dict[str, str]:
        return {
            "continent": "continent",
            "country": "gaul0_name",
            "department": "gaul2_name",
        }

    def get_geometry_column(self) -> str:
        return "geometry"

    def get_bbox_column(self) -> str | None:
        return "geometry_bbox"

    def get_s3_config(self) -> dict:
        return {"s3_endpoint": "data.source.coop", "s3_use_ssl": True, "profile": None}

    def configure_s3(self, con: duckdb.DuckDBPyConnection) -> None:
        """Configure S3 for source.coop endpoint."""
        con.execute("SET s3_endpoint='data.source.coop';")
        con.execute("SET s3_url_style='path';")
        con.execute("SET s3_use_ssl=true;")


class OvertureAdminDataset(AdminDataset):
    """Overture Maps Divisions, latest release: country (with dependencies) and region levels.
    See https://docs.overturemaps.org/guides/divisions/
    """

    def __init__(self, source_path: str | None = None, verbose: bool = False):
        super().__init__(source_path, verbose)
        # Kept so that an outage warns once for each level.
        self._outage_caches: dict[str, Path] = {}

    def get_dataset_name(self) -> str:
        return "Overture Maps Divisions"

    def get_version(self) -> str:
        return get_latest_overture_release(verbose=self.verbose)

    def get_default_source(self) -> str:
        from geoparquet_io.core.overture import get_overture_divisions_url

        return get_overture_divisions_url(verbose=self.verbose)

    def get_available_levels(self) -> list[str]:
        return ["country", "region"]

    def get_level_column_mapping(self) -> dict[str, str]:
        return {
            "country": "country",  # Maps to admin:country_code
            "region": "region",  # Maps to admin:subdivision_code (needs transform)
        }

    def get_geometry_column(self) -> str:
        return "geometry"

    def get_bbox_column(self) -> str | None:
        return "bbox"

    def get_read_parquet_options(self) -> dict:
        """Overture uses Hive partitioning."""
        return {"hive_partitioning": 1}

    def _is_prefiltered_source(self, source: str | None) -> bool:
        """Whether ``source`` already holds exactly the rows a level selects.
        Caches have no ``is_land`` column to filter on; an ``--admin-source`` schema is unknown.
        """
        if self.source_path is not None:
            return True
        if source is None:
            return False
        return isinstance(source, _BoundedAdminSource) or Path(source).parent == get_cache_dir()

    def get_subtype_filter(self, levels: list[str], source: str | None = None) -> str | None:
        """The row filter that selects the requested admin levels.
        A raw release needs the full cache predicate; a pre-filtered source gets only subtypes.
        """
        if self._is_prefiltered_source(source):
            subtypes = _overture_subtypes_for_levels(levels)
            return _overture_subtype_sql(subtypes) if subtypes else None
        return _overture_levels_predicate(levels)

    def get_column_transform(self, level_name: str) -> str | None:
        """Get SQL that makes a level's values Vecorel-compliant, or None if none is needed.
        Remaps placeholder country codes, and strips the country from regions ('US-CA' to 'CA').
        """
        if level_name == "country":
            # Qualified with the admin alias `b.`: the input may carry its own `country` column,
            # which `a.*` forwards through the join.
            return _overture_country_code_sql('b."country"')
        if level_name == "region":
            # Strip the country prefix. Qualified with the admin alias `b.`: the input may carry
            # its own `region` column, which `a.*` forwards through the join.
            return (
                "CASE WHEN b.\"region\" LIKE '%-%' "
                'THEN split_part(b."region", \'-\', 2) ELSE b."region" END'
            )
        return None

    def get_vecorel_column_name(self, level_name: str) -> str:
        """Map Overture levels to Vecorel admin division column names."""
        mapping = {
            "country": "admin:country_code",
            "region": "admin:subdivision_code",
        }
        return mapping.get(level_name, f"admin:{level_name}")

    def supports_per_level_sources(self) -> bool:
        return True

    def get_cached_path_for_level(self, level: str) -> Path:
        """The level's cache file for the latest release, whether or not it exists yet.
        During an outage of Overture it is the newest one on disk, if there is any.
        """
        # The filename encodes the filters baked into the file, so a cache built with other
        # filters is never reused. An unknown level raises here.
        config = _level_cache_config(level)
        extra = [s for s in config["subtypes"] if s != level]
        suffix = f"-{'-'.join(extra)}" if extra else ""
        if level in self._outage_caches:
            return self._outage_caches[level]
        try:
            version = self.get_version()
        except RemoteAccessError:
            pattern = re.compile(
                rf"overture-({OVERTURE_RELEASE_PATTERN})-{level}{suffix}-land\.parquet"
            )
            cached = {
                match[1]: path
                for path in get_cache_dir().glob("overture-*.parquet")
                if (match := pattern.fullmatch(path.name)) and path.stat().st_size > 0
            }
            if not cached:
                raise
            version = max(cached, key=release_order)
            warn(f"Overture Maps is not answering, using the cached {level} data of {version}")
            self._outage_caches[level] = cached[version]
        return get_cache_dir() / f"overture-{version}-{level}{suffix}-land.parquet"

    def _build_level_cache_query(
        self, level: str, source: str, extent: tuple[float, float, float, float] | None = None
    ) -> str:
        """Build the SELECT for a level's cache: land polygons only, placeholder codes remapped.
        A division's maritime (EEZ) polygon spans its land too, so keeping both would match twice.
        """
        config = _level_cache_config(level)
        tol = _OVERTURE_SIMPLIFY_TOLERANCE_DEG
        cols = ", ".join(
            _overture_country_code_sql() + " AS country" if col == "country" else col
            for col in config["cols"]
        )
        where = f"WHERE {_overture_level_predicate(level)}"
        if extent is not None:
            where += f" AND {_admin_bbox_predicate('bbox', extent)}"
        return (
            f"SELECT ST_SimplifyPreserveTopology(geometry, {tol}) as geometry, "
            f"{cols} "
            f"FROM read_parquet({sql_path(source)}, hive_partitioning=1) "
            f"{where}"
        )

    def get_source_for_level(self, level: str, no_cache: bool = False) -> str:
        """Get the cached source path for a specific admin level."""
        if self.source_path is not None:
            return self.source_path
        if no_cache:
            return self.get_default_source()

        cache_path = self.get_cached_path_for_level(level)
        if cache_path.exists() and cache_path.stat().st_size > 0:
            age_warning = check_cache_age(cache_path)
            if age_warning:
                from geoparquet_io.core.logging_config import warn

                warn(age_warning)
            return str(cache_path)

        self._download_per_level_caches([level])
        return str(cache_path)

    def _source_for_join(
        self,
        level: str,
        no_cache: bool,
        extent: tuple[float, float, float, float] | None,
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> tuple[str | None, str]:
        if extent is not None and not no_cache and self.source_path is None:
            cache_path = self.get_cached_path_for_level(level)
            if not (cache_path.exists() and cache_path.stat().st_size > 0):
                # A global cache key must never hold only one command's extent.
                # Read the bounded relation directly, retaining cache simplification.
                source = self.get_default_source()
                if self._extent_prunes_most_geometry(source, extent, con):
                    relation = f"({self._build_level_cache_query(level, source, extent)})"
                    return _BoundedAdminSource(relation), relation
        return super()._source_for_join(level, no_cache, extent, con)

    def _extent_prunes_most_geometry(
        self,
        source: str,
        extent: tuple[float, float, float, float],
        con: duckdb.DuckDBPyConnection | None = None,
    ) -> bool:
        """Read inline when two estimated remote scans cost less than one complete scan.
        Unknown bounds count as fetched; unknown sizes cannot prove savings.
        """
        xmin, xmax, ymin, ymax = extent
        fetched = pruned = 0
        own_connection = con is None
        with s3_config_scope(self.get_s3_config()):
            if con is None:
                con = get_duckdb_connection(load_spatial=False, load_httpfs=True)
            try:
                objects = glob_matches(source) if has_glob_pattern(source) else [source]
                for obj in objects:
                    for row in get_per_row_group_bbox_stats(
                        obj, "bbox", con, geometry_column=self.get_geometry_column()
                    ):
                        size = row["geometry_bytes"]
                        if size is None:
                            return False
                        known = all(
                            row[key] is not None for key in ("xmin", "xmax", "ymin", "ymax")
                        )
                        outside = known and (
                            row["xmin"] > xmax
                            or row["xmax"] < xmin
                            or row["ymin"] > ymax
                            or row["ymax"] < ymin
                        )
                        if outside:
                            pruned += size
                        else:
                            fetched += size
                return pruned > fetched
            finally:
                if own_connection:
                    con.close()

    def _download_per_level_caches(self, levels: Iterable[str] | None = None) -> None:
        """Download only the requested level caches (all levels for the base fallback)."""

        cache_dir = get_cache_dir()
        cache_dir.mkdir(parents=True, exist_ok=True)

        source = self.get_default_source()
        info(f"Downloading {self.get_dataset_name()} to local cache...")
        info("This is a one-time download. Future runs will use the cached version.")

        with s3_config_scope(self.get_s3_config()):
            # Spill onto the cache volume so scanning the ~4.5GB dataset does not OOM, into a leaf
            # of its own so concurrent runs cannot collide.
            con = open_bounded_connection(
                load_spatial=True,
                load_httpfs=True,
                memory_limit=self.memory_limit,
                verbose=self.verbose,
                preserve_insertion_order=True,
                temp_directory=spill_directory(cache_dir),
            )
            version = self.get_version()
            objects = None
            try:
                for level in self.get_available_levels() if levels is None else levels:
                    cache_path = self.get_cached_path_for_level(level)
                    parts_dir = cache_path.parent / f".{cache_path.stem}-parts"
                    with _staging_directory_owner(parts_dir):
                        # Drop every superseded cache for this level/version so
                        # renamed keys don't strand ~40MB files in the cache dir.
                        _remove_stale_level_caches(cache_dir, version, level, cache_path)

                        if cache_path.exists() and cache_path.stat().st_size > 0:
                            with _spill_base_lock(cache_dir):
                                shutil.rmtree(parts_dir, ignore_errors=True)
                            continue

                        sweep_orphaned_staging_dirs(cache_dir)
                        if objects is None:
                            objects = glob_matches(source) if has_glob_pattern(source) else [source]
                            if not objects:
                                raise FileNotFoundGeoParquetError(source, "Overture source objects")
                        query = self._cache_source_objects(con, level, objects, cache_path)
                        self._copy_to_cache(con, query, cache_path)
                        with _spill_base_lock(cache_dir):
                            shutil.rmtree(parts_dir, ignore_errors=True)
                        info(f"Cached {level} dataset at: {cache_path}")
            finally:
                con.close()

    def _cache_source_objects(
        self, con: duckdb.DuckDBPyConnection, level: str, objects: list[str], cache_path: Path
    ) -> str:
        """Keep each completed object, then assemble the level in source order."""
        if len(objects) == 1:
            return self._build_level_cache_query(level, objects[0])
        parts_dir = cache_path.parent / f".{cache_path.stem}-parts"
        parts_dir.mkdir(exist_ok=True)
        sweep_orphaned_staging_dirs(parts_dir)
        parts = []
        for index, obj in enumerate(objects):
            # Immutable release object identity survives a changed listing order.
            part = parts_dir / f"{hashlib.sha256(obj.encode()).hexdigest()}.parquet"
            if not (part.exists() and part.stat().st_size > 0):
                info(f"Caching {level} object {index + 1}/{len(objects)}...")
                self._copy_to_cache(con, self._build_level_cache_query(level, obj), part)
            parts.append(sql_path(part))
        return f"SELECT * FROM read_parquet([{', '.join(parts)}])"

    def _download_to_cache(self, cache_path: Path) -> Path:
        """Download per-level caches (called by base class fallback)."""
        self._download_per_level_caches()
        return cache_path

    def get_s3_config(self) -> dict:
        return {"s3_region": "us-west-2", "profile": None}

    def configure_s3(self, con: duckdb.DuckDBPyConnection) -> None:
        """Configure S3 for AWS us-west-2 region where Overture data is stored."""
        con.execute("SET s3_region='us-west-2';")


class AdminDatasetFactory:
    """Factory for creating admin dataset instances."""

    _datasets = {
        "current": CurrentAdminDataset,
        "gaul": GAULAdminDataset,
        "overture": OvertureAdminDataset,
    }

    @classmethod
    def get_available_datasets(cls) -> list[str]:
        """Get list of available dataset names."""
        return list(cls._datasets.keys())

    @classmethod
    def create(
        cls, dataset_name: str, source_path: str | None = None, verbose: bool = False
    ) -> AdminDataset:
        """Create an admin dataset instance ("current", "gaul" or "overture").
        Raises InvalidParameterError if dataset_name is invalid.
        """
        if dataset_name not in cls._datasets:
            raise InvalidParameterError(
                "dataset_name",
                f"Unknown admin dataset: {dataset_name}. "
                f"Available: {', '.join(cls.get_available_datasets())}",
            )

        dataset_class = cls._datasets[dataset_name]
        return dataset_class(source_path=source_path, verbose=verbose)


def default_admin_levels(dataset_name: str, source_path: str | None = None) -> list[str]:
    """Return the levels to add when the caller named none: every level the dataset provides.
    Raises InvalidParameterError if dataset_name is invalid.
    """
    dataset = AdminDatasetFactory.create(dataset_name, source_path, verbose=False)
    return dataset.get_available_levels()


def _boundary_column_ref(i: int, col: str) -> tuple[str, str]:
    """(subquery projection, name the join reads it by) for one boundary column.
    An expression with ``[`` or ``(`` is projected unquoted, so it must never come from a file.
    """
    if "[" in col or "(" in col:
        return f"{col} as _col_{i}", f"_col_{i}"
    q = quote_identifier(col)
    return q, q


def admin_column_ref(i: int, col: str, alias: str = "b") -> str:
    """How a select list reads boundary column ``i`` off :func:`build_admin_subquery`."""
    return f"{alias}.{_boundary_column_ref(i, col)[1]}"


def admin_side_reprojected(source_crs: str | None, admin_bbox_col: str | None) -> bool:
    """Whether an admin join reprojects the admin side into the input CRS.
    Needs an admin bbox, which is rebuilt in the input CRS to keep the cheap bbox pre-filter.
    """
    return bool(source_crs) and bool(admin_bbox_col)


def admin_input_reprojected(source_crs: str | None, admin_bbox_col: str | None) -> bool:
    """Whether an admin join reprojects the *input* geometry into OGC:CRS84.
    A non-CRS84 input moves only when the admin side has no bbox to rebuild.
    """
    return bool(source_crs) and not admin_side_reprojected(source_crs, admin_bbox_col)


def _admin_input_extent(
    con: duckdb.DuckDBPyConnection,
    input_relation: str,
    input_bbox_col: str | None,
    input_geom_col: str,
    source_crs: str | None = None,
) -> tuple[float, float, float, float] | None:
    """The input's (xmin, xmax, ymin, ymax) in the admin CRS (OGC:CRS84), or None.
    ``input_relation`` is a SQL relation: a :func:`sql_path` literal or a table name.
    """
    if input_bbox_col and not source_crs:
        source = QuerySource(con, f"SELECT * FROM {input_relation}")
        bbox = bounds_of(source, input_geom_col, bbox_column=input_bbox_col)
    else:
        geom = transform_geom_sql(quote_identifier(input_geom_col), source_crs)
        source = QuerySource(con, f"SELECT {geom} AS __geometry FROM {input_relation}")
        bbox = bounds_of(source, "__geometry")
    return None if bbox is None else (bbox[0], bbox[2], bbox[1], bbox[3])


def _admin_bbox_predicate(bbox_col: str, extent: tuple[float, float, float, float]) -> str:
    """Overlap against a CRS84 extent, shared by remote reads and local joins."""
    xmin, xmax, ymin, ymax = extent
    q_bbox = quote_identifier(bbox_col)
    return f"""
        ({q_bbox}.xmin <= {xmax} AND
         {q_bbox}.xmax >= {xmin} AND
         {q_bbox}.ymin <= {ymax} AND
         {q_bbox}.ymax >= {ymin})
    """


def _admin_where_clause(
    dataset: "AdminDataset",
    levels: list[str],
    admin_bbox_col: str | None,
    extent: tuple[float, float, float, float] | None,
    *,
    admin_source: str | None = None,
    verbose: bool = False,
) -> str:
    """The admin side's ``WHERE`` for an admin join, or ``""``.
    It filters on the stored (CRS84) columns, before any reprojection.
    """
    clauses = []
    subtype_filter = dataset.get_subtype_filter(levels, source=admin_source)
    if subtype_filter:
        clauses.append(subtype_filter)
        if verbose:
            debug(f"Filtering admin boundaries: {subtype_filter}")
    if admin_bbox_col and extent:
        xmin, xmax, ymin, ymax = extent
        clauses.append(_admin_bbox_predicate(admin_bbox_col, extent))
        if verbose:
            debug(
                "Filtering admin boundaries to input extent: "
                f"({xmin:.2f}, {ymin:.2f}, {xmax:.2f}, {ymax:.2f})"
            )
    return "WHERE " + " AND ".join(clauses) if clauses else ""


def build_admin_subquery(
    admin_table_ref: str,
    admin_geom_col: str,
    admin_bbox_col: str | None,
    boundary_columns: list[str],
    where_sql: str = "",
    *,
    reproject_to: str | None = None,
) -> str:
    """The admin side of an admin spatial join, as a parenthesised subquery.
    ``reproject_to`` ("AUTH:CODE") needs ``admin_bbox_col``; ``where_sql`` runs before reprojection.
    """
    cols = ", ".join(_boundary_column_ref(i, c)[0] for i, c in enumerate(boundary_columns))
    q_geom = quote_identifier(admin_geom_col)
    if reproject_to:
        radmin = reproject_to_source_sql(q_geom, reproject_to)
        bbox_struct = (
            f"struct_pack(xmin := ST_XMin({radmin}), xmax := ST_XMax({radmin}), "
            f"ymin := ST_YMin({radmin}), ymax := ST_YMax({radmin})) "
            f"AS {quote_identifier(admin_bbox_col)}"
        )
        projection = f"{radmin} AS {q_geom}, {bbox_struct}"
    elif admin_bbox_col:
        projection = f"{q_geom}, {quote_identifier(admin_bbox_col)}"
    else:
        projection = q_geom
    return f"""(
        SELECT {projection}, {cols}
        FROM {admin_table_ref}
        {where_sql}
    )"""


def admin_match_order(boundary_columns: list[str], alias: str = "b") -> list[str]:
    """The tiebreak keys for a one-match admin join: the boundary columns, in order.
    A feature meeting two admin polygons keeps the one with the smallest codes.
    """
    return [admin_column_ref(i, c, alias) for i, c in enumerate(boundary_columns)]


def build_admin_join_query(
    *,
    input_relation: str,
    admin_table_ref: str,
    admin_select_clause: str,
    input_geom_col: str,
    admin_geom_col: str,
    input_bbox_col: str | None,
    admin_bbox_col: str | None,
    boundary_columns: list[str],
    admin_where_sql: str = "",
    source_crs: str | None = None,
    input_alias: str = "a",
    input_is_point: bool = False,
) -> str:
    """The admin ``LEFT JOIN``: one row per input row, the region whose codes sort first.
    ``input_is_point`` marks ``input_geom_col`` as a per-row POINT already in CRS84.
    """
    reproject_admin = admin_side_reprojected(source_crs, admin_bbox_col)
    input_geom_sql = None
    if admin_input_reprojected(source_crs, admin_bbox_col):
        input_geom_sql = transform_geom_sql(
            f"{input_alias}.{quote_identifier(input_geom_col)}", source_crs
        )
    admin_relation = build_admin_subquery(
        admin_table_ref,
        admin_geom_col,
        admin_bbox_col,
        boundary_columns,
        admin_where_sql,
        reproject_to=source_crs if reproject_admin else None,
    )
    return build_spatial_join_query(
        input_relation=input_relation,
        target_relation=admin_relation,
        target_select=admin_select_clause,
        condition=build_spatial_join_condition(
            input_geom_col,
            admin_geom_col,
            input_bbox_col,
            admin_bbox_col,
            input_alias=input_alias,
            input_geom_sql=input_geom_sql,
            input_is_point=input_is_point,
        ),
        match_order=admin_match_order(boundary_columns),
        input_alias=input_alias,
    )


def open_admin_join_connection(
    *,
    spill_to_cache: bool,
    materialize: bool = False,
    memory_limit: str | None = None,
    verbose: bool = False,
) -> duckdb.DuckDBPyConnection:
    """Open the DuckDB connection an admin spatial join runs on.
    ``memory_limit`` needs ``materialize``: other joins get theirs from ``scoped_write_memory_limit``.
    """
    if memory_limit is not None and not materialize:
        raise ValueError(
            "memory_limit is carried by the connection only with materialize=True; "
            "a join run as a statement takes it from scoped_write_memory_limit"
        )
    if materialize:
        if spill_to_cache:
            raise ValueError("materialize=True keeps the bounded thread cap; not spill_to_cache")
        return open_bounded_connection(
            load_spatial=True, load_httpfs=True, memory_limit=memory_limit, verbose=verbose
        )
    # Looked up on the module, as the callers' call-time imports did, so a spy
    # patched onto duckdb_utils.get_duckdb_connection sees these connections.
    if not spill_to_cache:
        return duckdb_utils.get_duckdb_connection(load_spatial=True, load_httpfs=True)
    temp_dir = get_cache_dir()
    temp_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb_utils.get_duckdb_connection(
        load_spatial=True,
        load_httpfs=True,
        temp_directory=spill_directory(temp_dir),
        # Parallel join and window operators run out of memory instead of spilling:
        # https://github.com/duckdb/duckdb/issues/8270
        threads=1,
    )
    try:
        # Lets operators flush to disk; the one-match join orders its own output by input row.
        con.execute("SET preserve_insertion_order = false")
    except BaseException:
        con.close()
        raise
    return con


@dataclass(frozen=True)
class AdminJoinStep:
    """One join of an admin chain, as :func:`run_admin_join` hands it out.
    ``source`` None is the dataset's own; ``target`` None sends the query to ``final_step``.
    """

    index: int
    count: int
    levels: list[str]
    source: str | None
    query: str
    target: str | None
    per_level: bool

    @property
    def source_description(self) -> str:
        """A single line for status and executable dry-run comments."""
        if isinstance(self.source, _BoundedAdminSource):
            return "Overture boundaries within the input extent (uncached)"
        return str(self.source).replace("\n", " ").replace("\r", " ")


def _admin_join_steps(
    dataset: "AdminDataset", levels: list[str]
) -> list[tuple[list[str], list[str]]]:
    """``(levels, boundary columns)`` per join: one per level when each has its own source."""
    columns = dataset.get_partition_columns(levels)
    if not dataset.supports_per_level_sources():
        return [(list(levels), columns)]
    return [([level], [col]) for level, col in zip(levels, columns, strict=True)]


def _run_admin_join_step(
    con: duckdb.DuckDBPyConnection,
    step: AdminJoinStep,
    final_step: Callable[[AdminJoinStep], None] | None,
    memory_limit: str | None,
    verbose: bool,
) -> None:
    """Fill the step's temp table under the write memory policy, or hand it to ``final_step``."""
    if step.target is None:
        if final_step is not None:  # always, when there is no target table
            final_step(step)
        return
    with scoped_write_memory_limit(con, memory_limit, verbose):
        con.execute(f"CREATE OR REPLACE TEMP TABLE {step.target} AS {step.query}")


def run_admin_join(
    con: duckdb.DuckDBPyConnection,
    dataset: "AdminDataset",
    levels: list[str],
    *,
    input_path: str,
    input_geom_col: str,
    input_bbox_col: str | None,
    admin_bbox_col: str | None,
    select_for: Callable[[list[str], list[str]], str],
    final_step: Callable[[AdminJoinStep], None] | None = None,
    final_table: str | None = None,
    admin_source: str | None = None,
    source_crs: str | None = None,
    no_cache: bool = False,
    memory_limit: str | None = None,
    verbose: bool = False,
    dry_run: bool = False,
    on_step: Callable[[AdminJoinStep], None] | None = None,
) -> None:
    """Join the admin levels onto the RAW ``input_path``, one per step when each has its source.
    Pass exactly one of ``final_table`` and ``final_step``; ``dry_run`` only builds the steps.
    """
    if (final_step is None) == (final_table is None):
        raise ValueError("run_admin_join takes final_step or final_table, not both or neither")
    admin_geom_col = dataset.get_geometry_column()
    extent = None
    if admin_bbox_col:
        extent = _admin_input_extent(
            con, sql_path(input_path), input_bbox_col, input_geom_col, source_crs
        )
    steps = _admin_join_steps(dataset, levels)
    per_level = dataset.supports_per_level_sources()
    relation = sql_path(input_path)
    intermediates = []
    for i, (step_levels, step_columns) in enumerate(steps):
        if per_level:
            source, admin_table_ref = dataset._source_for_join(
                step_levels[0], no_cache, extent, con
            )
        else:
            source = admin_source
            admin_table_ref = dataset.table_reference(source)
        if isinstance(source, _BoundedAdminSource) and not dry_run:
            # Read/simplify before the join's single-thread setting takes effect.
            bounded_table = f"_gpio_admin_boundaries_{i}"
            with pin_duckdb_settings(con, {"threads": None}):
                with scoped_write_memory_limit(con, memory_limit, verbose):
                    con.execute(
                        f"CREATE TEMP TABLE {bounded_table} AS SELECT * FROM {admin_table_ref}"
                    )
            admin_table_ref = bounded_table
            intermediates.append(bounded_table)
        query = build_admin_join_query(
            input_relation=relation,
            admin_table_ref=admin_table_ref,
            admin_select_clause=select_for(step_levels, step_columns),
            input_geom_col=input_geom_col,
            admin_geom_col=admin_geom_col,
            input_bbox_col=input_bbox_col,
            admin_bbox_col=admin_bbox_col,
            boundary_columns=step_columns,
            admin_where_sql=_admin_where_clause(
                dataset,
                step_levels,
                admin_bbox_col,
                extent,
                admin_source=source if source is not None else dataset.get_source(),
                verbose=verbose and not dry_run,
            ),
            source_crs=source_crs,
        )
        last = i == len(steps) - 1
        target = final_table if last else f"_gpio_admin_step_{i}"
        step = AdminJoinStep(i, len(steps), step_levels, source, query, target, per_level)
        if on_step is not None:
            on_step(step)
        relation = target or relation
        if not dry_run:
            settings = {}
            if isinstance(source, _BoundedAdminSource) and input_bbox_col:
                # Temp-table stats otherwise erase bbox guards and change the join operator.
                disabled = fetch_one(con.execute("SELECT current_setting('disabled_optimizers')"))[
                    0
                ]
                settings["disabled_optimizers"] = ",".join(
                    filter(None, (disabled, "statistics_propagation"))
                )
            with pin_duckdb_settings(con, settings):
                _run_admin_join_step(con, step, final_step, memory_limit, verbose)
            if not last:
                intermediates.append(relation)
    for table in intermediates:
        con.execute(f"DROP TABLE IF EXISTS {table}")


def resolve_admin_dataset(
    dataset_name: str,
    levels: list[str],
    *,
    cache: bool,
    source_path: str | None = None,
    no_cache: bool = False,
    memory_limit: str | None = None,
    verbose: bool = False,
) -> tuple["AdminDataset", list[str], str | None]:
    """The admin dataset an admin command reads, its boundary columns, and its source.
    The source is ``None`` when each level resolves its own, or when ``cache=False``.
    """
    dataset = AdminDatasetFactory.create(dataset_name, source_path, verbose)
    # Set before the cache download below, which it bounds.
    dataset.memory_limit = memory_limit
    if verbose:
        debug(f"\nUsing admin dataset: {dataset.get_dataset_name()}")
        debug(f"Admin levels: {' → '.join(levels)}")
    dataset.validate_levels(levels)
    boundary_columns = dataset.get_partition_columns(levels)
    if verbose:
        debug(f"Boundary dataset columns: {', '.join(boundary_columns)}")
    source = None
    if cache and not dataset.supports_per_level_sources():
        source = get_or_cache_dataset(dataset, no_cache=no_cache, verbose=verbose)
    if verbose and source_path is None and dataset.supports_per_level_sources():
        debug("Data source: resolved for each level")
    elif verbose:
        debug(f"Data source: {source or dataset.get_source()}")
    return dataset, boundary_columns, source
