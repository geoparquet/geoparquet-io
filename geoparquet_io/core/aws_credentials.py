"""Resolve AWS credentials through botocore's standard credential chain."""

from __future__ import annotations

import botocore.session
from botocore.exceptions import BotoCoreError, ClientError

from geoparquet_io.core.logging_config import debug

#: Human-readable list of what the chain now covers, for credential hints.
CREDENTIAL_CHAIN_SOURCES = (
    "AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY (plus AWS_SESSION_TOKEN)",
    "~/.aws/credentials, the profile named by --aws-profile or 'default'",
    "an SSO session (aws sso login)",
    "an assume-role profile (role_arn with source_profile or web identity)",
    "credential_process",
    "EC2 instance / ECS task / EKS pod identity metadata",
)


def resolve_aws_credentials(profile: str | None = None) -> dict[str, str] | None:
    """AWS credentials as obstore ``S3Store`` kwargs, or None; a named profile beats env keys.

    They are a frozen snapshot: temporary credentials expire and are not refreshed.
    """
    try:
        credentials = botocore.session.Session(profile=profile).get_credentials()
    except (BotoCoreError, ClientError) as exc:
        debug(f"botocore could not resolve AWS credentials: {exc}")
        return None

    if credentials is None:
        return None

    frozen = credentials.get_frozen_credentials()
    if not (frozen.access_key and frozen.secret_key):
        return None

    resolved = {
        "access_key_id": frozen.access_key,
        "secret_access_key": frozen.secret_key,
    }
    if frozen.token:
        resolved["session_token"] = frozen.token
    return resolved


def resolve_aws_region(profile: str | None = None) -> str | None:
    """The region botocore would use for ``profile``, or None when it sets none.

    Callers must check ``AWS_REGION`` themselves: botocore's ``region`` variable does not.
    """
    try:
        region = botocore.session.Session(profile=profile).get_config_variable("region")
    except (BotoCoreError, ClientError) as exc:
        debug(f"botocore could not resolve an AWS region: {exc}")
        return None
    return str(region) if region else None


def aws_profile_env(profile: str | None, env: dict[str, str]) -> dict[str, str]:
    """Child environment with the same explicit-profile precedence as botocore's Session."""
    env = env.copy()
    if profile:
        env["AWS_PROFILE"] = profile
        for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
            env.pop(key, None)
    return env
