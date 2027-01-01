"""Overture Maps release utilities."""

from __future__ import annotations

import re
from typing import cast

from geoparquet_io.core.exceptions import RemoteAccessError
from geoparquet_io.core.http_retry import make_request_with_retry
from geoparquet_io.core.logging_config import debug, warn

# Overture's STAC root names the latest release. Its older releases.json is frozen
# at a release since deleted from S3, so it must not be read.
OVERTURE_RELEASES_URL = "https://stac.overturemaps.org/catalog.json"
# Overture keeps only its newest releases, so a release written here would soon be gone.
OVERTURE_BUCKET_URL = "https://overturemaps-us-west-2.s3.us-west-2.amazonaws.com/"
OVERTURE_S3_TEMPLATE = (
    "s3://overturemaps-us-west-2/release/{release}/theme=divisions/type=division_area/*"
)

OVERTURE_RELEASE_PATTERN = r"\d{4}-\d{2}-\d{2}\.\d+"

# Seconds. A lookup needs under one, and during an outage every command waits for it.
_LOOKUP_TIMEOUT = 10

_cached_release: str | None = None
_outage: str | None = None  # kept for the process, so that only the first lookup waits


def release_order(release: str) -> tuple[str, int]:
    """The sort key of a release: its date, then its number, where .10 follows .9."""
    date, _, number = release.partition(".")
    return date, int(number)


def _release_from_catalog() -> str:
    data = make_request_with_retry("GET", OVERTURE_RELEASES_URL, timeout=_LOOKUP_TIMEOUT)
    release = data.get("latest") if isinstance(data, dict) else None
    if not re.fullmatch(OVERTURE_RELEASE_PATTERN, str(release)):
        raise ValueError(f"unexpected latest release {release!r}")
    return str(release)


def _release_from_bucket() -> str:
    """The newest release in Overture's public bucket, by plain HTTPS and so without AWS keys."""
    params = {"list-type": "2", "prefix": "release/", "delimiter": "/"}
    listing = cast(
        bytes,
        make_request_with_retry(
            "GET", OVERTURE_BUCKET_URL, params=params, parse_json=False, timeout=_LOOKUP_TIMEOUT
        ),
    )
    releases: list[str] = re.findall(
        rf"<Prefix>release/({OVERTURE_RELEASE_PATTERN})/</Prefix>", listing.decode("utf-8")
    )
    if not releases:
        raise ValueError("no releases listed")
    return max(releases, key=release_order)


def get_latest_overture_release(verbose: bool = False) -> str:
    """Get the latest Overture Maps release from its catalog, or else from its bucket.
    Raises RemoteAccessError when neither answers, and for the rest of the process.
    """
    global _cached_release, _outage
    if _cached_release is not None:
        return _cached_release
    if _outage is not None:
        raise RemoteAccessError(OVERTURE_RELEASES_URL, _outage)

    try:
        release = _release_from_catalog()
    except Exception as catalog_error:
        try:
            release = _release_from_bucket()
        except Exception as bucket_error:
            _outage = (
                "Overture Maps is not answering, so its latest release is unknown. Try again "
                f"later, in a new process. Catalog: {catalog_error} Bucket: {bucket_error}"
            )
            raise RemoteAccessError(OVERTURE_RELEASES_URL, _outage) from bucket_error
        warn(f"Could not read Overture's catalog ({catalog_error}), using release {release}")
    _cached_release = release
    if verbose:
        debug(f"Using Overture Maps release: {release}")
    return release


def get_overture_divisions_url(release: str | None = None, verbose: bool = False) -> str:
    """Get the S3 URL for Overture Maps division boundaries."""
    if release is None:
        release = get_latest_overture_release(verbose=verbose)
    return OVERTURE_S3_TEMPLATE.format(release=release)
