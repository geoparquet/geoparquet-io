"""Tests for Overture Maps latest release fetching."""

from unittest.mock import patch

import pytest

import geoparquet_io.core.overture as overture_mod
from geoparquet_io.core import admin_datasets
from geoparquet_io.core.admin_datasets import OvertureAdminDataset
from geoparquet_io.core.exceptions import RemoteAccessError
from geoparquet_io.core.overture import get_latest_overture_release, get_overture_divisions_url
from tests.http_transport import FakeTransport, json_reply, reply


@pytest.fixture(autouse=True)
def _clear_overture_cache():
    """Clear the module-level release cache between tests."""
    overture_mod._cached_release = None
    yield
    overture_mod._cached_release = None


class TestGetLatestOvertureRelease:
    """Test fetching the latest Overture Maps release."""

    def test_returns_version_string(self):
        with patch("geoparquet_io.core.overture.make_request_with_retry") as mock:
            mock.return_value = {"latest": "2026-05-20.0"}
            version = get_latest_overture_release()
            assert version == "2026-05-20.0"


class TestGetOvertureDivisionsUrl:
    """Test building the Overture divisions URL."""

    def test_url_contains_release(self):
        url = get_overture_divisions_url(release="2026-05-20.0")
        assert "2026-05-20.0" in url
        assert "theme=divisions" in url
        assert "type=division_area" in url

    def test_url_uses_latest_by_default(self):
        with patch("geoparquet_io.core.overture.make_request_with_retry") as mock:
            mock.return_value = {"latest": "2099-01-01.0"}
            url = get_overture_divisions_url()
            assert "2099-01-01.0" in url


class TestFetchLatestRelease:
    """The latest release comes from Overture's STAC catalog; ``releases.json`` is stale."""

    def test_reads_latest_from_stac_catalog(self, monkeypatch):
        transport = FakeTransport.install(monkeypatch)
        transport.respond(
            "/catalog.json",
            reply(status=503),
            json_reply({"type": "Catalog", "latest": "2026-08-19.0"}),
        )
        assert get_latest_overture_release() == "2026-08-19.0"
        assert get_latest_overture_release() == "2026-08-19.0"
        assert len(transport.requests) == 2  # the second call asked nobody
        assert transport.requests[-1].url == overture_mod.OVERTURE_RELEASES_URL


LISTING = b"""<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
<Prefix>release/</Prefix><IsTruncated>false</IsTruncated>
<CommonPrefixes><Prefix>release/2026-11-18.0/</Prefix></CommonPrefixes>
<CommonPrefixes><Prefix>release/2026-12-16.10/</Prefix></CommonPrefixes>
<CommonPrefixes><Prefix>release/2026-12-16.9/</Prefix></CommonPrefixes>
<CommonPrefixes><Prefix>release/test/</Prefix></CommonPrefixes>
</ListBucketResult>"""


class TestCatalogOutage:
    """Overture deletes old releases, so the substitute must come from its bucket."""

    @pytest.mark.parametrize(
        "catalog",
        [
            reply(status=429),
            json_reply({"type": "Catalog"}),
            json_reply({"latest": "malicious-input; DROP TABLE"}),
        ],
        ids=["rate-limited", "no-latest", "malformed"],
    )
    def test_takes_the_newest_release_in_the_bucket(self, monkeypatch, catalog):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "users-own-key")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "users-own-secret")
        transport = FakeTransport.install(monkeypatch)
        transport.respond("/catalog.json", catalog)
        transport.respond("overturemaps-us-west-2", reply(content=LISTING))
        assert OvertureAdminDataset().get_version() == "2026-12-16.10"
        listing = transport.requests[-1]
        assert listing.params == {"list-type": "2", "prefix": "release/", "delimiter": "/"}
        assert "authorization" not in {name.lower() for name in listing.headers}

    @pytest.mark.parametrize(
        "bucket",
        [reply(status=503), reply(content=b"<ListBucketResult/>")],
        ids=["down", "no-releases"],
    )
    def test_names_the_outage_when_the_bucket_fails_too(self, monkeypatch, bucket):
        transport = FakeTransport.install(monkeypatch)
        transport.respond("/catalog.json", reply(status=503))
        transport.respond("overturemaps-us-west-2", bucket)
        with pytest.raises(RemoteAccessError, match="Overture Maps is not answering") as error:
            get_overture_divisions_url()
        assert overture_mod.OVERTURE_RELEASES_URL in str(error.value)

    def test_uses_the_newest_cached_boundaries_during_an_outage(self, monkeypatch, tmp_path):
        """The guide offers complete caches for offline use, and their names hold the release."""
        monkeypatch.setattr(admin_datasets, "get_cache_dir", lambda: tmp_path)
        transport = FakeTransport.install(monkeypatch)
        transport.respond("/catalog.json", reply(status=503))
        transport.respond("overturemaps-us-west-2", reply(status=503))
        for release in ("2026-11-18.0", "2026-12-16.9", "2026-12-16.10"):
            (tmp_path / f"overture-{release}-region-land.parquet").write_bytes(b"PAR1")
        (tmp_path / "overture-2099-01-01.0-region-land.parquet").touch()  # an empty download

        dataset, _, _ = admin_datasets.resolve_admin_dataset(
            "overture", ["region"], cache=True, verbose=True
        )
        assert transport.requests == []  # --verbose must not need the release just to print it
        expected = str(tmp_path / "overture-2026-12-16.10-region-land.parquet")
        assert dataset.get_source_for_level("region") == expected
        for uncached in (("country", False), ("region", True)):
            with pytest.raises(RemoteAccessError, match="Overture Maps is not answering"):
                OvertureAdminDataset().get_source_for_level(uncached[0], no_cache=uncached[1])
        # Three short tries for each host, once for the process: not per level or dataset.
        assert [request.timeout for request in transport.requests] == [10] * 6
