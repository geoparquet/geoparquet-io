"""Upload GeoParquet files to cloud object storage."""

import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import obstore as obs
from obstore.exceptions import UnknownConfigurationKeyError
from obstore.store import AzureStore, S3Store

from geoparquet_io.core.aws_credentials import (
    CREDENTIAL_CHAIN_SOURCES,
    resolve_aws_credentials,
    resolve_aws_region,
)
from geoparquet_io.core.exceptions import (
    InvalidParameterError,
    RemoteAccessError,
)
from geoparquet_io.core.logging_config import error, progress, success
from geoparquet_io.core.remote import (
    RemoteOptions,
    canonical_store_url,
    is_account_first_azure_url,
    is_azure_url,
    is_gcs_url,
    is_http_url,
    is_s3_url,
    remote_options_from_keywords,
)
from geoparquet_io.core.sizing import bytes_to_mb


def _try_infer_region_from_bucket(bucket: str) -> str | None:
    """Try to infer AWS region from a bucket name such as us-west-2.opendata.source.coop.
    Best-effort heuristic; None if not detected.
    """
    # Pattern matches AWS region format at start of bucket name
    region_pattern = r"^(us|eu|ap|sa|ca|me|af)-(north|south|east|west|central|northeast|southeast|northwest|southwest)-\d"
    match = re.match(region_pattern, bucket)
    if match:
        # Extract full region (e.g., "us-west-2" from "us-west-2.opendata.source.coop")
        region_end = bucket.find(".")
        if region_end > 0:
            return bucket[:region_end]
    return None


def _missing_profile_hint(profile: str) -> str:
    """Hint shown when ``--aws-profile`` names a profile the chain cannot use."""
    hints = [
        f"AWS profile '{profile}' not found or incomplete.",
        "",
        "Ensure your ~/.aws/credentials file has this profile:",
        f"  [{profile}]",
        "  aws_access_key_id = YOUR_ACCESS_KEY",
        "  aws_secret_access_key = YOUR_SECRET_KEY",
        "",
        "Or that ~/.aws/config configures it another way, e.g.:",
        f"  [profile {profile}]",
        f"  sso_session = my-sso        # then: aws sso login --profile {profile}",
        "  # or role_arn + source_profile, or credential_process",
        "",
        "Or use environment variables instead:",
        "  export AWS_ACCESS_KEY_ID=your_access_key",
        "  export AWS_SECRET_ACCESS_KEY=your_secret_key",
    ]
    return "\n".join(hints)


def _missing_credentials_hint() -> str:
    """Hint shown when no source in botocore's chain produced credentials."""
    hints = [
        "S3 credentials not found. To configure credentials:",
        "",
        "Option 1: Set environment variables",
        "  export AWS_ACCESS_KEY_ID=your_access_key",
        "  export AWS_SECRET_ACCESS_KEY=your_secret_key",
        "  export AWS_REGION=us-west-2  # required for most buckets",
        "",
        "Option 2: Use --aws-profile with a configured profile",
        "  gpio publish upload file.parquet s3://bucket/path --aws-profile myprofile",
        "",
        "Option 3: Configure the AWS CLI",
        "  aws configure          # static keys",
        "  aws sso login          # SSO / IAM Identity Center",
        "",
        "Credentials are resolved through the standard AWS chain:",
    ]
    hints.extend(f"  - {source}" for source in CREDENTIAL_CHAIN_SOURCES)
    return "\n".join(hints)


def _check_s3_credentials(profile: str | None = None) -> tuple[bool, str]:
    """Check if S3 credentials are available; returns (credentials_found, hint_message).
    Resolves through botocore's chain, so SSO and assume-role users pass.
    """
    if resolve_aws_credentials(profile):
        return True, ""
    return False, _missing_profile_hint(profile) if profile else _missing_credentials_hint()


def _check_gcs_credentials() -> tuple[bool, str]:
    """Check if GCS credentials are available; returns (credentials_found, hint_message)."""
    # Check for application default credentials or service account key
    gcloud_creds = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if gcloud_creds and os.path.exists(gcloud_creds):
        return True, ""

    # Check if running in GCP (metadata service available)
    # For now, we'll assume credentials might be available via metadata

    hints = []
    hints.append("GCS credentials not found. To configure credentials:")
    hints.append("")
    hints.append("Option 1: Set service account key")
    hints.append("  export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json")
    hints.append("")
    hints.append("Option 2: Use application default credentials")
    hints.append("  gcloud auth application-default login")

    return False, "\n".join(hints)


# Every credential variable obstore's AzureStore reads; any one is enough. AZURE_USE_AZURE_CLI
# is checked separately because it is a boolean opt-in, not a secret.
_AZURE_CREDENTIAL_ENV_VARS = (
    "AZURE_STORAGE_ACCOUNT_KEY",
    "AZURE_STORAGE_ACCESS_KEY",
    "AZURE_STORAGE_MASTER_KEY",
    "AZURE_STORAGE_SAS_TOKEN",
    "AZURE_STORAGE_SAS_KEY",
    "AZURE_STORAGE_TOKEN",
    "AZURE_STORAGE_CLIENT_ID",
    "AZURE_CLIENT_ID",
)


def _check_azure_credentials() -> tuple[bool, str]:
    """Check if Azure credentials are available; returns (credentials_found, hint_message).
    Must accept everything obstore authenticates with, or it blocks uploads that would succeed.
    """
    if any(os.environ.get(name) for name in _AZURE_CREDENTIAL_ENV_VARS):
        return True, ""

    # obstore only uses an `az login` session when explicitly opted in.
    if os.environ.get("AZURE_USE_AZURE_CLI", "").strip().lower() in ("1", "true", "yes", "on"):
        return True, ""

    hints = []
    hints.append("Azure credentials not found. To configure credentials:")
    hints.append("")
    hints.append("Option 1: Set storage account key")
    hints.append("  export AZURE_STORAGE_ACCOUNT_KEY=your_key")
    hints.append("")
    hints.append("Option 2: Set SAS token")
    hints.append("  export AZURE_STORAGE_SAS_TOKEN=your_token")
    hints.append("")
    hints.append("Option 3: Use Azure CLI (the opt-in is required; az login alone is not used)")
    hints.append("  az login")
    hints.append("  export AZURE_USE_AZURE_CLI=true")

    return False, "\n".join(hints)


def check_credentials(destination: str, profile: str | None = None) -> tuple[bool, str]:
    """Check credentials for an s3://, gs:// or az:// URL; returns (credentials_ok, hint)."""
    if is_s3_url(destination):
        return _check_s3_credentials(profile)
    elif is_gcs_url(destination):
        return _check_gcs_credentials()
    elif is_account_first_azure_url(destination):
        return _check_azure_credentials()
    else:
        # HTTP or other - assume ok
        return True, ""


def _print_single_file_dry_run(
    source: Path, destination: str, target_key: str, size_mb: float, profile: str | None
) -> None:
    """Print dry-run information for single file upload."""
    print("\n=== DRY RUN MODE - No files will be uploaded ===\n")
    print("Would upload:")
    print(f"  Source:      {source}")
    print(f"  Size:        {size_mb:.2f} MB")
    print(f"  Destination: {destination}")
    print(f"  Target key:  {target_key}")
    if profile:
        print(f"  AWS Profile: {profile}")
    print()


def _print_directory_dry_run(
    files: list[Path],
    source: Path,
    destination: str,
    prefix: str,
    total_size_mb: float,
    pattern: str | None,
    profile: str | None,
) -> None:
    """Print dry-run information for directory upload."""
    print("\n=== DRY RUN MODE - No files will be uploaded ===\n")
    print(f"Would upload {len(files)} file(s) ({total_size_mb:.2f} MB total)")
    print(f"  Source:      {source}")
    print(f"  Destination: {destination}")
    if pattern:
        print(f"  Pattern:     {pattern}")
    if profile:
        print(f"  AWS Profile: {profile}")
    print("\nFiles that would be uploaded:")
    for f in files[:10]:  # Show first 10 files
        rel_path = f.relative_to(source)
        target_key = f"{prefix.rstrip('/')}/{rel_path}" if prefix else str(rel_path)
        size_mb = bytes_to_mb(f.stat().st_size)
        print(f"  • {f.name} ({size_mb:.2f} MB) → {target_key}")
    if len(files) > 10:
        print(f"  ... and {len(files) - 10} more file(s)")
    print()


AZURE_URL_FORM = "az://<account>/<container>/<path>"


def _split_azure_url(url: str) -> tuple[str, str, str]:
    """Split ``az://<account>/<container>[/<path>]`` into (account, container, path).
    Never hand a gpio Azure URL to ``obs.store.from_url``: obstore reads it container-first.
    """
    parts = url.partition("://")[2].split("/", 2)
    account = parts[0]
    container = parts[1] if len(parts) > 1 else ""
    if not account or not container:
        raise InvalidParameterError("url", f"invalid Azure URL '{url}'. Expected {AZURE_URL_FORM}")
    return account, container, parts[2] if len(parts) > 2 else ""


def _build_azure_store(url: str) -> AzureStore:
    """Build an AzureStore for an ``az://<account>/<container>[/<path>]`` URL.
    The URL's account overrides the environment's; credentials still come from the environment.
    """
    account, container, prefix = _split_azure_url(url)
    prefix_kwarg = {"prefix": prefix} if prefix else {}
    return AzureStore(container_name=container, account_name=account, **prefix_kwarg)


def _setup_store_and_kwargs(
    bucket_url: str,
    profile: str | None,
    chunk_concurrency: int,
    chunk_size: int | None,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool = True,
):
    """Set up the object store and upload kwargs; ``chunk_size`` is in bytes.
    A named profile wins over env keys. With no S3 credentials found, obstore resolves its own.
    """
    if is_s3_url(bucket_url):
        bucket = bucket_url.partition("://")[2].split("/")[0]

        credentials = resolve_aws_credentials(profile)

        # Determine region: explicit flag > env var > profile config > bucket heuristic
        region = s3_region
        if not region:
            region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        if not region:
            region = resolve_aws_region(profile)
        if not region:
            region = _try_infer_region_from_bucket(bucket)

        # Build S3Store with appropriate configuration
        store_kwargs = {"region": region} if region else {}

        if credentials and "session_token" in credentials:
            store_kwargs.update(credentials)
        elif credentials:
            # A provider, because S3Store would fill a missing token from the environment.
            provided = {**credentials, "token": None, "expires_at": None}
            store_kwargs["credential_provider"] = lambda: provided

        endpoint = {}
        if s3_endpoint:
            protocol = "https" if s3_use_ssl else "http"
            # Not ``endpoint``: an exported AWS_ENDPOINT_URL_S3 would beat that key.
            endpoint = {"aws_endpoint_url_s3": f"{protocol}://{s3_endpoint}"}
            if not s3_use_ssl:
                # obstore refuses a plain-HTTP endpoint unless told to allow it.
                store_kwargs["client_options"] = {"allow_http": True}
            if not region:
                store_kwargs["region"] = "us-east-1"  # Default for custom endpoints

        try:
            store = S3Store(bucket, **endpoint, **store_kwargs)
        except UnknownConfigurationKeyError:  # obstore before 0.11 has neither key nor variable
            store = S3Store(bucket, endpoint=endpoint["aws_endpoint_url_s3"], **store_kwargs)
    elif is_account_first_azure_url(bucket_url):
        # obstore reads az:// as container-first, so from_url() cannot serve account-first URLs.
        store = _build_azure_store(bucket_url)
    else:
        # Other stores (GCS, HTTP)
        store = obs.store.from_url(bucket_url)

    kwargs = {"max_concurrency": chunk_concurrency}
    if chunk_size:
        kwargs["chunk_size"] = chunk_size
    return store, kwargs


def _upload_file_sync(store, source: Path, target_key: str, **kwargs) -> None:
    """Upload a single file synchronously and report progress."""
    file_size = source.stat().st_size
    size_mb = bytes_to_mb(file_size)

    progress(f"Uploading {source.name} ({size_mb:.2f} MB) → {target_key}")

    start_time = time.time()
    obs.put(store, target_key, source, max_concurrency=kwargs.get("max_concurrency", 12))
    elapsed = time.time() - start_time

    speed_mbps = size_mb / elapsed if elapsed > 0 else 0
    success(f"Upload complete ({speed_mbps:.2f} MB/s)")


class _UploadNotAttempted(Exception):
    """Marker for a file ``--fail-fast`` stopped before it was tried: not success, not failure."""


def _upload_one_file(
    store,
    file_path: Path,
    source: Path,
    prefix: str,
    stop_requested: threading.Event | None = None,
    stop_on_error: bool = True,
    **kwargs,
) -> tuple[Path, Exception | None]:
    """Upload a single file and return result tuple for parallel processing.
    Checks ``stop_requested`` here because cancelling queued futures races the workers.
    """
    if stop_requested is not None and stop_requested.is_set():
        return file_path, _UploadNotAttempted()

    try:
        target_key = _build_target_key(file_path, source, prefix)
        file_size = file_path.stat().st_size
        size_mb = bytes_to_mb(file_size)
        start_time = time.time()

        progress(f"Uploading {file_path.name} ({size_mb:.2f} MB) → {target_key}")

        obs.put(store, target_key, file_path, max_concurrency=kwargs.get("max_concurrency", 12))

        elapsed = time.time() - start_time
        speed_mbps = size_mb / elapsed if elapsed > 0 else 0

        success(f"{file_path.name} ({speed_mbps:.2f} MB/s)")
        return file_path, None
    except Exception as e:
        # Signal before logging: a worker could pick up the next file while this thread is still
        # inside error().
        if stop_requested is not None and stop_on_error:
            stop_requested.set()
        error(f"{file_path.name}: {e}")
        return file_path, e


def _upload_directory_sync(
    store,
    source: Path,
    destination: str,
    prefix: str,
    files: list[Path],
    max_files: int,
    fail_fast: bool,
    **kwargs,
) -> None:
    """Upload all files in a directory in parallel threads.
    Raises RemoteAccessError if any file failed or was never attempted.
    """
    # Ensure max_files is at least 1 to avoid ThreadPoolExecutor ValueError
    max_files = max(1, max_files)

    total_size = sum(f.stat().st_size for f in files)
    total_size_mb = bytes_to_mb(total_size)
    progress(f"Found {len(files)} file(s) to upload ({total_size_mb:.2f} MB total)")

    # Always present: a fail-fast error sets it, and so does Ctrl-C.
    stop_requested = threading.Event()
    results: list[tuple[Path, Exception | None]] = []
    cancelled: list[Path] = []
    interrupted = False
    with ThreadPoolExecutor(max_workers=max_files) as executor:
        futures = {
            executor.submit(
                _upload_one_file,
                store,
                f,
                source,
                prefix,
                stop_requested=stop_requested,
                stop_on_error=fail_fast,
                **kwargs,
            ): f
            for f in files
        }
        pending = set(futures)

        try:
            for future in as_completed(futures):
                pending.discard(future)
                result = future.result()
                results.append(result)
                if fail_fast and result[1] is not None:
                    cancelled = _drain_remaining_uploads(futures, pending, results)
                    break
        except KeyboardInterrupt:
            # `with ThreadPoolExecutor` would otherwise wait for every queued file. In-flight
            # uploads finish, nothing new starts, the summary prints, then Ctrl-C goes on.
            stop_requested.set()
            cancelled = _drain_remaining_uploads(futures, pending, results)
            interrupted = True

    counts = _classify_upload_results(results, cancelled)
    _print_upload_summary(counts, len(files))
    if interrupted:
        raise KeyboardInterrupt
    _raise_if_upload_incomplete(destination, counts, len(files))


def _drain_remaining_uploads(
    futures: dict,
    pending: set,
    results: list[tuple[Path, Exception | None]],
) -> list[Path]:
    """End a ``--fail-fast`` run and return the files no worker ever saw.
    An upload in flight cannot be cancelled, so it is waited on and appended to ``results``.
    """
    for future in pending:
        future.cancel()

    in_flight = [future for future in pending if not future.cancelled()]
    results.extend(future.result() for future in in_flight)
    return [futures[future] for future in pending if future.cancelled()]


def _classify_upload_results(
    results: list[tuple[Path, Exception | None]],
    cancelled: list[Path],
) -> tuple[int, int, int]:
    """Split what happened into (uploaded, failed, not attempted).
    Files stopped by ``--fail-fast`` are neither uploaded nor failed.
    """
    uploaded = failed = 0
    not_attempted = len(cancelled)
    for _path, err in results:
        if err is None:
            uploaded += 1
        elif isinstance(err, _UploadNotAttempted):
            not_attempted += 1
        else:
            failed += 1
    return uploaded, failed, not_attempted


def _upload_single_file(
    source: Path,
    destination: str,
    bucket_url: str,
    prefix: str,
    profile: str | None,
    chunk_concurrency: int,
    chunk_size: int | None,
    dry_run: bool,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool = True,
) -> None:
    """Upload a single file."""
    target_key = _get_target_key(source, prefix, destination.endswith("/"))
    file_size = source.stat().st_size
    size_mb = bytes_to_mb(file_size)

    if dry_run:
        _print_single_file_dry_run(source, destination, target_key, size_mb, profile)
        return

    store, kwargs = _setup_store_and_kwargs(
        bucket_url, profile, chunk_concurrency, chunk_size, s3_endpoint, s3_region, s3_use_ssl
    )
    try:
        _upload_file_sync(store, source, target_key, **kwargs)
    except Exception as e:
        # Report as the directory path does; a bare obstore RuntimeError would escape.
        raise RemoteAccessError(destination, f"upload of {source.name} failed: {e}") from e


def _upload_directory(
    source: Path,
    destination: str,
    bucket_url: str,
    prefix: str,
    profile: str | None,
    pattern: str | None,
    max_files: int,
    chunk_concurrency: int,
    chunk_size: int | None,
    fail_fast: bool,
    dry_run: bool,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool = True,
) -> None:
    """Upload a directory; raises RemoteAccessError if any file failed or was never attempted."""
    if pattern == "*.parquet":
        from geoparquet_io.core.file_utils import get_all_parquet_files

        files = [Path(p) for p in get_all_parquet_files(str(source))]
    else:
        files = list(source.rglob(pattern) if pattern else source.rglob("*"))
    files = [f for f in files if f.is_file()]

    if not files:
        print(f"No files found in {source}")
        return

    total_size = sum(f.stat().st_size for f in files)
    total_size_mb = bytes_to_mb(total_size)

    if dry_run:
        _print_directory_dry_run(
            files, source, destination, prefix, total_size_mb, pattern, profile
        )
        return

    store, kwargs = _setup_store_and_kwargs(
        bucket_url, profile, chunk_concurrency, chunk_size, s3_endpoint, s3_region, s3_use_ssl
    )
    _upload_directory_sync(
        store=store,
        source=source,
        destination=destination,
        prefix=prefix,
        files=files,
        max_files=max_files,
        fail_fast=fail_fast,
        **kwargs,
    )


def _with_active_s3_config(
    profile: str | None, s3_region: str | None, s3_use_ssl: bool | None
) -> tuple[str | None, str | None, str | None, bool]:
    """The upload's S3 settings: what the caller passes wins, the rest from the active config."""
    from geoparquet_io.core.duckdb_utils import get_active_s3_config

    active = get_active_s3_config()
    endpoint = active.get("s3_endpoint")
    if endpoint is not None:
        s3_region = s3_region or active.get("s3_region")
        s3_use_ssl = active.get("s3_use_ssl") if s3_use_ssl is None else s3_use_ssl
    return profile or active.get("profile"), endpoint, s3_region, s3_use_ssl is not False


def upload(
    source: Path,
    destination: str,
    profile: str | None = None,
    pattern: str | None = None,
    max_files: int = 4,
    chunk_concurrency: int = 12,
    chunk_size: int | None = None,
    fail_fast: bool = False,
    dry_run: bool = False,
    s3_endpoint: str | None = None,
    s3_region: str | None = None,
    s3_use_ssl: bool = True,
    remote: RemoteOptions | None = None,
) -> None:
    """Upload file(s) to remote object storage using obstore.
    Raises RemoteAccessError if any file is left out. The loose S3 keywords are deprecated.
    """
    asked = remote_options_from_keywords(
        "upload",
        remote,
        profile=profile,
        s3_endpoint=s3_endpoint,
        s3_region=s3_region,
        s3_use_ssl=s3_use_ssl,
    )
    profile, s3_region = asked.profile, asked.s3_region
    if asked.s3_endpoint is None:
        profile, s3_endpoint, s3_region, s3_use_ssl = _with_active_s3_config(
            profile, s3_region, asked.s3_use_ssl
        )
    else:
        config = asked.resolved()  # takes ``http://`` off the endpoint
        s3_endpoint, s3_use_ssl = config["s3_endpoint"], config["s3_use_ssl"]
    bucket_url, prefix = parse_object_store_url(destination)

    if source.is_file():
        _upload_single_file(
            source,
            destination,
            bucket_url,
            prefix,
            profile,
            chunk_concurrency,
            chunk_size,
            dry_run,
            s3_endpoint,
            s3_region,
            s3_use_ssl,
        )
    else:
        _upload_directory(
            source,
            destination,
            bucket_url,
            prefix,
            profile,
            pattern,
            max_files,
            chunk_concurrency,
            chunk_size,
            fail_fast,
            dry_run,
            s3_endpoint,
            s3_region,
            s3_use_ssl,
        )


def _build_target_key(file_path: Path, source: Path, prefix: str) -> str:
    """Build target key preserving directory structure."""
    rel_path = file_path.relative_to(source)
    if prefix:
        return f"{prefix.rstrip('/')}/{rel_path}"
    return str(rel_path)


def _print_upload_summary(counts: tuple[int, int, int], total_files: int) -> None:
    """Print summary of upload results.
    Never derive the uploaded count as ``total_files - errors``: that counts unattempted files.
    """
    uploaded, failed, not_attempted = counts

    print(f"\n{'=' * 50}")
    print(f"✓ {uploaded}/{total_files} file(s) uploaded successfully")
    if failed:
        print(f"✗ {failed} file(s) failed")
    if not_attempted:
        print(f"⊘ {not_attempted} file(s) not attempted (stopped on first error)")
    # Flush: errors go to stderr, and with stdout redirected to a log the block-buffered summary
    # would land after them.
    sys.stdout.flush()


def _raise_if_upload_incomplete(
    destination: str,
    counts: tuple[int, int, int],
    total_files: int,
) -> None:
    """Fail the run when any file did not reach the store; partial and total failure raise alike."""
    _uploaded, failed, not_attempted = counts
    if not failed and not not_attempted:
        return

    reason = f"{failed} of {total_files} file(s) failed to upload"
    if not_attempted:
        reason += f"; {not_attempted} not attempted (stopped on first error)"
    raise RemoteAccessError(destination, f"{reason}. See the errors above.")


def _get_target_key(source: Path, prefix: str, is_dir_destination: bool) -> str:
    """Determine the target key for a single file upload."""
    if is_dir_destination:
        # Destination is a directory, append filename
        return f"{prefix.rstrip('/')}/{source.name}".strip("/")
    else:
        # Destination is the exact key
        return prefix.strip("/")


def parse_object_store_url(url: str) -> tuple[str, str]:
    """Parse ``s3://bucket/prefix`` or ``az://account/container/path`` into (bucket_url, prefix).
    Raises InvalidParameterError for other schemes, ``abfs[s]://`` and ``azure://`` included.
    """
    if is_s3_url(url) or is_gcs_url(url):
        # s3a:// and gcs:// are the same stores under their one spelling
        store = canonical_store_url(url)
        scheme, _, rest = store.partition("://")
        bucket, _, prefix = rest.partition("/")
        return f"{scheme}://{bucket}", prefix

    elif is_account_first_azure_url(url):
        account, container, prefix = _split_azure_url(url)
        return f"az://{account}/{container}", prefix

    elif is_http_url(url):
        # HTTP stores - may need different handling
        # For now, return as-is
        return url, ""

    elif is_azure_url(url):
        # These spellings order the account and container differently, so parsing them account-first
        # would target the wrong place.
        raise InvalidParameterError(
            "url",
            f"cannot parse '{url}': gpio addresses Azure Blob Storage as "
            f"{AZURE_URL_FORM}. Rewrite the URL in that form.",
        )

    else:
        raise InvalidParameterError("url", f"unsupported URL scheme: {url}")
