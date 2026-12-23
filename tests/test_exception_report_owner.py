"""Caught-exception text reaches the user only through the sanitizing owners.

httpx, OWSLib and DuckDB messages embed the request URL, credentials included.
"""

from __future__ import annotations

import pathlib

PACKAGE = pathlib.Path(__file__).resolve().parent.parent / "geoparquet_io"


def test_logging_redacts_credentials_once(caplog):
    """The CLI formatter is the single point for logged exception text."""
    import logging

    from geoparquet_io.core.logging_config import CLIFormatter, error, warn

    with caplog.at_level(logging.WARNING, logger="geoparquet_io"):
        warn("could not read s3://k:secret@bucket/x.parquet https://h/x?api_key=SECRETKEY")
        error("failed with s3://bucket/y.parquet?token=SECRETTOKEN")
    output = "\n".join(CLIFormatter(use_colors=False).format(r) for r in caplog.records)
    assert "secret@" not in output and "SECRETKEY" not in output
    assert "SECRETTOKEN" not in output
    # A fixed userinfo marker leaves the destination visible.
    assert "s3://[redacted]@bucket/x.parquet" in output
    assert "k:" not in output
    assert "s3://bucket/y.parquet" in output


def test_logging_applies_the_one_error_policy(caplog):
    """An Azure SAS ``sig=`` and an ANSI escape do not survive ``warn()``."""
    import logging

    from geoparquet_io.core.logging_config import CLIFormatter, warn

    with caplog.at_level(logging.WARNING, logger="geoparquet_io"):
        warn(
            "could not read https://acct.blob.core.windows.net/c/x.parquet?sv=2020&sig=SASSECRET \x1b[2Kdone"
        )
    output = "\n".join(CLIFormatter(use_colors=False).format(r) for r in caplog.records)
    assert "SASSECRET" not in output
    assert "\x1b" not in output
    assert "https://acct.blob.core.windows.net/c/x.parquet" in output
