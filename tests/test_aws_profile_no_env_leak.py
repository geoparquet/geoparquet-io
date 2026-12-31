"""A ``profile=`` / ``aws_profile=`` argument must not leak into ``os.environ``.
It travels in :func:`~geoparquet_io.core.duckdb_utils.s3_config_scope` instead.
"""

import http.server
import os
import sys
import threading
from contextlib import contextmanager

import duckdb
import pytest
from click.testing import CliRunner
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from geoparquet_io.cli.main import cli
from geoparquet_io.core import duckdb_utils
from geoparquet_io.core.duckdb_utils import (
    _s3_secret_sql,
    get_active_s3_config,
    s3_config_scope,
    uses_aws_profile,
)


class _Stop(Exception):
    """Raised by a stub to end the call once it has recorded what it saw."""


@pytest.fixture(params=["outer", None], ids=["env-set", "env-unset"])
def previous_profile(request, monkeypatch):
    if request.param is None:
        monkeypatch.delenv("AWS_PROFILE", raising=False)
    else:
        monkeypatch.setenv("AWS_PROFILE", request.param)
    return request.param


def _recorder(seen):
    def _record(*args, **kwargs):
        seen.append(
            {
                "env": os.environ.get("AWS_PROFILE"),
                "profile": get_active_s3_config().get("profile"),
            }
        )
        raise _Stop

    return _record


def test_core_fix_keeps_aws_profile_env_and_passes_profile(previous_profile, monkeypatch):
    """A core function called with profile= neither changes nor leaks AWS_PROFILE."""
    from geoparquet_io.core import check_fixes

    seen: list = []
    monkeypatch.setattr(check_fixes, "resolve_file_url", _recorder(seen))

    with pytest.raises(_Stop):
        check_fixes.fix_compression(
            "s3://bucket/in.parquet", "s3://bucket/out.parquet", profile="prod"
        )

    assert seen == [{"env": previous_profile, "profile": "prod"}]
    assert os.environ.get("AWS_PROFILE") == previous_profile
    assert get_active_s3_config().get("profile") is None


def test_api_read_partition_keeps_aws_profile_env(previous_profile, monkeypatch):
    """The Python API's aws_profile= reaches DuckDB without touching the environment."""
    import geoparquet_io as gpio

    read_partition = gpio.read_partition  # resolve lazy imports before patching their dependency
    seen: list = []
    monkeypatch.setattr(duckdb_utils, "get_duckdb_connection", _recorder(seen))

    with pytest.raises(_Stop):
        read_partition("s3://bucket/data.parquet", aws_profile="prod")

    assert seen == [{"env": previous_profile, "profile": "prod"}]
    assert os.environ.get("AWS_PROFILE") == previous_profile


def test_uses_aws_profile_scopes_keyword_and_positional_profile():
    @uses_aws_profile
    def probe(path, profile=None):
        return get_active_s3_config().get("profile")

    assert probe("s3://b/k", profile="kw") == "kw"
    assert probe("s3://b/k", "pos") == "pos"
    assert get_active_s3_config().get("profile") is None


def test_uses_aws_profile_without_profile_keeps_outer_scope():
    @uses_aws_profile
    def probe(path, profile=None):
        return get_active_s3_config()

    with s3_config_scope({"profile": "outer", "s3_region": "eu-west-1"}):
        assert probe("s3://b/k") == {"profile": "outer", "s3_region": "eu-west-1"}
        inner = probe("s3://b/k", profile="inner")
        assert inner == {"profile": "inner", "profile_from_env": False, "s3_region": "eu-west-1"}


def test_uses_aws_profile_reads_the_profile_off_the_write_options():
    """A driver that takes ``write: WriteOptions`` is scoped by ``write.profile``."""
    from geoparquet_io.core.parquet_writer import WriteOptions

    @uses_aws_profile
    def probe(path, write):
        return get_active_s3_config().get("profile")

    assert probe("s3://b/k", WriteOptions(profile="opts")) == "opts"
    assert probe("s3://b/k", write=WriteOptions(profile="kw")) == "kw"
    assert probe("s3://b/k", WriteOptions()) is None
    assert get_active_s3_config().get("profile") is None


def test_uses_aws_profile_rejects_function_without_profile_parameter():
    with pytest.raises(TypeError, match="profile"):

        @uses_aws_profile
        def probe(path):
            return path


def _settings_recorder(seen):
    def _fake_sql(settings):
        seen.append(dict(settings))
        return "SELECT 1"

    return _fake_sql


def test_connection_secret_uses_ambient_profile(monkeypatch):
    """get_duckdb_connection(use_s3_auth=True) builds the secret from the scoped profile."""
    seen: list = []
    monkeypatch.setattr(duckdb_utils, "_install_and_load_extension", lambda con, name: None)
    monkeypatch.setattr(duckdb_utils, "_s3_secret_sql", _settings_recorder(seen))

    with s3_config_scope({"profile": "prod"}):
        con = duckdb_utils.get_duckdb_connection(
            load_spatial=False, load_httpfs=True, use_s3_auth=True
        )
    con.close()

    assert [s["profile"] for s in seen] == ["prod"]


@pytest.mark.parametrize(("profile", "expected"), [("prod", ["prod"]), (None, [])])
def test_connection_secret_follows_scoped_profile_without_use_s3_auth(
    monkeypatch, profile, expected
):
    """A scoped profile alone builds the secret. No profile and no use_s3_auth builds none."""
    seen: list = []
    monkeypatch.setattr(duckdb_utils, "_install_and_load_extension", lambda con, name: None)
    monkeypatch.setattr(duckdb_utils, "_s3_secret_sql", _settings_recorder(seen))

    with s3_config_scope({"profile": profile}):
        con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
    con.close()

    assert [s["profile"] for s in seen] == expected


def test_connection_secret_gets_the_resolved_settings(monkeypatch):
    """Explicit kwargs beat the ambient scope, and the secret sees the result."""
    seen: list = []
    monkeypatch.setattr(duckdb_utils, "_install_and_load_extension", lambda con, name: None)
    monkeypatch.setattr(duckdb_utils, "_s3_secret_sql", _settings_recorder(seen))

    scope = {"profile": "prod", "s3_endpoint": "ambient:1", "s3_region": "eu-west-1"}
    with s3_config_scope(scope):
        con = duckdb_utils.get_duckdb_connection(
            load_spatial=False, load_httpfs=True, s3_endpoint="minio:9000", s3_use_ssl=False
        )
    con.close()

    assert seen == [
        {"profile": "prod", "endpoint": "minio:9000", "region": "eu-west-1", "use_ssl": False}
    ]


# DuckDB reads a ``credential_chain`` secret's endpoint and region over ``SET s3_endpoint`` /
# ``SET s3_region``, so the secret must be built from the same resolved values.

_FAKE_STATIC_KEY = "AKIAFAKESTATIC000001"
_FAKE_ENV_KEY = "AKIAFAKEENVKEY000001"


def _aws_extension_available() -> bool:
    con = duckdb.connect()
    try:
        duckdb_utils._install_and_load_extension(con, "aws")
        return True
    except Exception:
        return False
    finally:
        con.close()


needs_aws_extension = pytest.mark.skipif(
    not _aws_extension_available(), reason="DuckDB aws extension is not installable here"
)

# On Windows the aws extension's C runtime keeps the env it saw when the DLL loaded, so a
# variable set later with monkeypatch.setenv never reaches the SDK. Only the tests hit this.
needs_runtime_env_in_aws_sdk = pytest.mark.skipif(
    sys.platform == "win32",
    reason="the aws extension does not see env vars set after it loads on Windows",
)


@pytest.fixture
def fake_aws_files(tmp_path, monkeypatch):
    """Point the AWS SDK at temp files holding one fake static profile."""
    config = tmp_path / "config"
    config.write_text("[profile fakep]\nregion = eu-west-3\n", encoding="utf-8")
    credentials = tmp_path / "credentials"
    credentials.write_text(
        f"[fakep]\naws_access_key_id = {_FAKE_STATIC_KEY}\naws_secret_access_key = fakesecret\n",
        encoding="utf-8",
    )
    for name in (
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_ENDPOINT_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    return tmp_path


class _S3Recorder(http.server.BaseHTTPRequestHandler):
    """A loopback S3 that records each request, serves ``files``, and answers 404 for the rest."""

    seen: list[dict] = []
    files: dict[str, bytes] = {}

    def _record(self):
        type(self).seen.append(
            {
                "path": self.path,
                "method": self.command,
                "authorization": self.headers.get("Authorization", ""),
                "token": self.headers.get("x-amz-security-token"),
            }
        )
        body = self.files.get(self.path.split("?")[0], b"")
        self.send_response(206 if self.headers.get("Range") and body else 200 if body else 404)
        if self.headers.get("Range") and body:
            first, _, last = self.headers["Range"].removeprefix("bytes=").partition("-")
            start, stop = int(first), int(last or len(body) - 1) + 1
            self.send_header("Content-Range", f"bytes {start}-{stop - 1}/{len(body)}")
            body = body[start:stop]
        self.send_header("ETag", '"x"')
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(body)

    do_GET = _record  # noqa: N815 - http.server API
    do_HEAD = _record  # noqa: N815 - http.server API

    def do_PUT(self):  # noqa: N802 - http.server API
        self.files[self.path.split("?")[0]] = self.rfile.read(int(self.headers["Content-Length"]))
        self._record()

    def log_message(self, *args):  # pragma: no cover - silence stderr noise
        pass


@contextmanager
def _s3_recorder(files=None):
    """Yield ``(host:port, seen)`` for a loopback S3 stand-in."""
    handler = type("_Handler", (_S3Recorder,), {"seen": [], "files": dict(files or {})})
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"127.0.0.1:{httpd.server_address[1]}", handler.seen
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


@pytest.fixture
def fake_s3_endpoint():
    with _s3_recorder() as recorder:
        yield recorder


def _credential_secrets(con) -> list:
    """The secrets on ``con`` that hold AWS credentials, as DuckDB prints them (key redacted).
    DuckDB 2.0's aws extension registers its own ``lazy`` default secrets, which are left out.
    """
    return con.execute(
        "SELECT secret_string FROM duckdb_secrets() "
        "WHERE provider <> 'lazy' AND name NOT LIKE 'gpio_%'"
    ).fetchall()


def _secret_string(con) -> str:
    """The one credential secret gpio made on ``con``."""
    rows = _credential_secrets(con)
    assert len(rows) == 1, f"expected one secret, found {len(rows)}"
    return rows[0][0]


def _read_s3(con, url="s3://fakebucket/x.parquet"):
    con.execute("SET http_retries = 0")
    with pytest.raises(duckdb.Error):
        con.execute(f"SELECT 1 FROM read_parquet('{url}')").fetchall()


class TestS3SecretSql:
    def test_no_profile_uses_the_default_chain(self):
        sql = _s3_secret_sql({})
        assert "PROVIDER credential_chain" in sql
        assert "PROFILE" not in sql
        assert "CHAIN '" not in sql

    def test_profile_keeps_sso_and_credential_process_in_the_chain(self):
        sql = _s3_secret_sql({"profile": "o'brien"})
        assert "PROFILE 'o''brien'" in sql
        assert "CHAIN 'config;process;sso'" in sql

    def test_endpoint_region_and_ssl_go_into_the_secret(self):
        sql = _s3_secret_sql(
            {"endpoint": "minio.local:9000", "region": "us-west-2", "use_ssl": False}
        )
        assert "ENDPOINT 'minio.local:9000'" in sql
        assert "URL_STYLE 'path'" in sql
        assert "USE_SSL false" in sql
        assert "REGION 'us-west-2'" in sql

    def test_ssl_defaults_on_for_a_custom_endpoint(self):
        assert "USE_SSL true" in _s3_secret_sql({"endpoint": "r2.example.com"})

    def test_values_are_escaped(self):
        sql = _s3_secret_sql({"endpoint": "a'b", "region": "r'x"})
        assert "ENDPOINT 'a''b'" in sql
        assert "REGION 'r''x'" in sql


@needs_aws_extension
@pytest.mark.usefixtures("fake_aws_files")
class TestProfileSecretKeepsResolvedSettings:
    def test_profile_with_custom_endpoint_keeps_the_endpoint(self, fake_s3_endpoint):
        endpoint, seen = fake_s3_endpoint
        scope = {"profile": "fakep", "s3_endpoint": endpoint, "s3_use_ssl": False}
        with s3_config_scope(scope):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            secret = _secret_string(con)
            assert f"endpoint={endpoint}" in secret
            assert "url_style=path" in secret
            assert "use_ssl=false" in secret
            _read_s3(con)
        finally:
            con.close()

        assert seen, "the read never reached the custom endpoint"
        assert seen[0]["path"].startswith("/fakebucket/x.parquet")

    @needs_runtime_env_in_aws_sdk
    def test_profile_signs_the_custom_endpoint_read(self, fake_s3_endpoint):
        endpoint, seen = fake_s3_endpoint
        scope = {"profile": "fakep", "s3_endpoint": endpoint, "s3_use_ssl": False}
        with s3_config_scope(scope):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            _read_s3(con)
        finally:
            con.close()
        assert seen
        assert f"Credential={_FAKE_STATIC_KEY}/" in seen[0]["authorization"]

    def test_explicit_region_beats_the_profile_region(self):
        with s3_config_scope({"profile": "fakep", "s3_region": "us-west-2"}):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            secret = _secret_string(con)
        finally:
            con.close()
        assert "region=us-west-2" in secret
        assert "eu-west-3" not in secret

    def test_env_region_resolved_by_the_cli_beats_the_profile_region(self, monkeypatch):
        from geoparquet_io.core.remote import resolve_s3_config

        monkeypatch.setenv("AWS_REGION", "ap-southeast-2")
        with s3_config_scope(resolve_s3_config(aws_profile="fakep")):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            assert "region=ap-southeast-2" in _secret_string(con)
        finally:
            con.close()

    @needs_runtime_env_in_aws_sdk
    def test_profile_region_is_used_when_nothing_else_is_set(self):
        with s3_config_scope({"profile": "fakep"}):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            assert "region=eu-west-3" in _secret_string(con)
        finally:
            con.close()

    def test_auth_retry_secret_keeps_the_custom_endpoint(self, fake_s3_endpoint):
        """The use_s3_auth path (the 403 retry) builds the same secret as the profile path."""
        endpoint, _seen = fake_s3_endpoint
        with s3_config_scope({"s3_endpoint": endpoint, "s3_use_ssl": False}):
            con = duckdb_utils.get_duckdb_connection(
                load_spatial=False, load_httpfs=True, use_s3_auth=True
            )
        try:
            assert f"endpoint={endpoint}" in _secret_string(con)
        finally:
            con.close()

    @needs_runtime_env_in_aws_sdk
    def test_explicit_env_keys_still_sign_requests(self, fake_s3_endpoint, monkeypatch):
        endpoint, seen = fake_s3_endpoint
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", _FAKE_ENV_KEY)
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fakesecret")
        with s3_config_scope({"s3_endpoint": endpoint, "s3_use_ssl": False}):
            con = duckdb_utils.get_duckdb_connection(
                load_spatial=False, load_httpfs=True, use_s3_auth=True
            )
        try:
            _read_s3(con)
        finally:
            con.close()
        assert seen
        assert f"Credential={_FAKE_ENV_KEY}/" in seen[0]["authorization"]


@pytest.mark.usefixtures("fake_aws_files")
def test_anonymous_read_builds_no_secret_and_sends_no_signature(fake_s3_endpoint):
    endpoint, seen = fake_s3_endpoint
    with s3_config_scope({"s3_endpoint": endpoint, "s3_use_ssl": False}):
        con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
    try:
        assert _credential_secrets(con) == []
        _read_s3(con)
    finally:
        con.close()
    assert seen
    assert seen[0]["authorization"] == ""


def _set_aws_env(identity):
    """Export ``(key, token, region)``, or none of the ``AWS_*`` values for ``None``."""
    key, token, region = identity or (None, None, None)
    for name, value in {
        "AWS_ACCESS_KEY_ID": key,
        "AWS_SECRET_ACCESS_KEY": key and f"it's the secret of {key}",
        "AWS_SESSION_TOKEN": token,
        "AWS_DEFAULT_REGION": region,
    }.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


def _signer(request):
    """The ``(key, token, region)`` a recorded request was signed with, or ``None``."""
    if not request["authorization"]:
        assert request["token"] is None
        return None
    key, _date, region, *_ = request["authorization"].split("Credential=")[1].split("/")
    return key, request["token"], region or None


@pytest.fixture
def fresh_shared_database(fake_aws_files):
    """Start each use with no httpfs loaded, and leave no test keys behind."""
    duckdb_utils._reset_shared_database_for_tests()
    yield duckdb_utils._reset_shared_database_for_tests
    duckdb_utils._reset_shared_database_for_tests()
    _set_aws_env(None)


_IDENTITIES = st.sampled_from(
    [None, ("KEY-A", "it's token A", "eu-west-1"), ("KEY-B", None, None), ("KEY-C", "tokC", None)]
)
#: How a connection comes by httpfs: asked for, through its endpoint, privately, or not at all.
_OPENINGS = {
    "loaded": {"load_httpfs": True},
    "endpoint": {},
    "isolated": {"load_httpfs": True, "isolated": True},
    "local": {"load_httpfs": False, "s3_endpoint": None, "s3_use_ssl": None},
}


@settings(
    max_examples=40,
    deadline=None,
    suppress_health_check=[HealthCheck.function_scoped_fixture],
)
@given(
    steps=st.lists(
        st.one_of(
            st.tuples(st.just("env"), _IDENTITIES),
            st.tuples(st.just("open"), st.sampled_from(sorted(_OPENINGS))),
            st.tuples(st.just("read"), st.integers(0, 5)),
        ),
        max_size=12,
    )
)
def test_each_connection_signs_with_the_keys_it_was_opened_under(
    steps, fresh_shared_database, fake_s3_endpoint
):
    """httpfs copies AWS_* into the shared database once, at LOAD."""
    endpoint, seen = fake_s3_endpoint
    fresh_shared_database()
    current = ("KEY-0", "tok0", "us-west-2")
    _set_aws_env(current)
    opened = []
    for step, value in [("open", "local"), *steps, *(("read", i) for i in range(6))]:
        if step == "env":
            current = value
            _set_aws_env(value)
        elif step == "open":
            if value == "local" and current is None:
                continue  # its own first read may load httpfs, and only then has an identity
            how = {"s3_endpoint": endpoint, "s3_use_ssl": False, **_OPENINGS[value]}
            opened.append(
                (duckdb_utils.get_duckdb_connection(load_spatial=False, **how), current, value)
            )
        elif value < len(opened):
            con, identity, how = opened[value]
            if how == "local":
                con.execute(f"SET s3_endpoint='{endpoint}'; SET s3_use_ssl=false")
                con.execute("SET s3_url_style='path'")
            seen.clear()
            _read_s3(con)
            assert {_signer(request) for request in seen} == {identity}, how
            secret = con.execute("SELECT current_setting('s3_secret_access_key')").fetchall()
            assert secret == [(identity and f"it's the secret of {identity[0]}",)]
    for con, *_ in opened:
        con.close()


def test_a_local_connection_loads_no_httpfs_and_later_borrows_no_keys(
    fresh_shared_database, fake_s3_endpoint
):
    """Setting an s3_* option autoloads httpfs, so a local connection must not touch one."""
    local = duckdb_utils.get_duckdb_connection(load_spatial=False)
    assert "httpfs" not in {
        name
        for (name,) in local.execute(
            "SELECT extension_name FROM duckdb_extensions() WHERE loaded"
        ).fetchall()
    }
    endpoint, seen = fake_s3_endpoint
    _set_aws_env(("KEY-A", "tokA", None))
    duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True).close()
    local.execute(f"SET s3_endpoint='{endpoint}'; SET s3_use_ssl=false; SET s3_url_style='path'")
    _read_s3(local)
    local.close()
    assert {_signer(request) for request in seen} == {None}


def test_keys_that_duckdb_copied_when_it_autoloaded_httpfs_are_cleared(
    fresh_shared_database, fake_s3_endpoint
):
    first, second = (duckdb_utils.get_duckdb_connection(load_spatial=False) for _ in range(2))
    endpoint, seen = fake_s3_endpoint
    _set_aws_env(("KEY-A", "tokA", None))
    first.execute("SET s3_use_ssl=false")  # autoloads httpfs
    duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True).close()
    second.execute(f"SET s3_endpoint='{endpoint}'; SET s3_use_ssl=false; SET s3_url_style='path'")
    _read_s3(second)
    first.close()
    second.close()
    assert {_signer(request) for request in seen} == {None}


def test_a_local_connection_with_keys_works_without_an_installed_httpfs(
    fresh_shared_database, monkeypatch, tmp_path
):
    """The keys alone load httpfs to pin them, but never download it."""
    for home in ("HOME", "USERPROFILE"):
        monkeypatch.setenv(home, str(tmp_path))
    _set_aws_env(("KEY-A", None, None))
    with duckdb_utils.get_duckdb_connection(load_spatial=False) as con:
        assert con.execute("SELECT 42").fetchall() == [(42,)]
    assert not list(tmp_path.rglob("*.duckdb_extension"))


def test_an_upload_with_a_profile_leaves_the_environments_token_out(
    fake_aws_files, fake_s3_endpoint, monkeypatch
):
    endpoint, seen = fake_s3_endpoint
    monkeypatch.setenv("AWS_SESSION_TOKEN", "tokA")
    source = fake_aws_files / "a.parquet"
    source.write_bytes(b"x")
    root = ["--aws-profile", "fakep", "--s3-endpoint", endpoint, "--s3-no-ssl"]
    result = CliRunner().invoke(cli, [*root, "publish", "upload", str(source), "s3://mine/a"])
    assert result.exit_code == 0, result.output
    assert {_signer(request)[:2] for request in seen} == {(_FAKE_STATIC_KEY, None)}


def _serve_public_data_from(endpoint, monkeypatch):
    monkeypatch.setattr(
        duckdb_utils,
        "_PUBLIC_DATA_SECRETS",
        [
            sql.replace("'data.source.coop'", f"'{endpoint}'")
            .replace("'s3.amazonaws.com'", f"'{endpoint}'")
            .replace("USE_SSL true", "USE_SSL false")
            for sql in duckdb_utils._PUBLIC_DATA_SECRETS
        ],
    )


@needs_aws_extension
@needs_runtime_env_in_aws_sdk
@pytest.mark.parametrize(
    ("dataset_name", "url", "auth"),
    [
        ("gaul", "s3://nlebovits/gaul-l2-admin/by_country/*.parquet", {}),
        ("gaul", "s3://nlebovits/gaul-l2-admin/by_country/*.parquet", {"use_s3_auth": True}),
        ("overture", "s3://overturemaps-us-west-2/release/x.parquet", {}),
    ],
    ids=["gaul", "gaul-credential-secret", "overture"],
)
def test_boundary_reads_are_unsigned_and_leave_the_users_own_s3_alone(
    dataset_name, url, auth, fresh_shared_database, monkeypatch
):
    """The user's input and output share the scope and connection of the boundaries."""
    from geoparquet_io.core.admin_datasets import AdminDatasetFactory

    with _s3_recorder() as (public_endpoint, public), _s3_recorder() as (own_endpoint, own):
        _serve_public_data_from(public_endpoint, monkeypatch)
        identity = ("KEY-A", "tokA", "eu-west-1")
        _set_aws_env(identity)
        boundaries = AdminDatasetFactory.create(dataset_name)
        with (
            s3_config_scope({"s3_endpoint": own_endpoint, "s3_use_ssl": False}),
            s3_config_scope(boundaries.get_s3_config()),
        ):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True, **auth)
            assert get_active_s3_config()["s3_endpoint"] == own_endpoint  # an upload reads this
        _read_s3(con, url)
        _read_s3(con, "s3://mine/input.parquet")
        con.close()
    assert {_signer(request) for request in public} == {None}
    assert {(_signer(request), request["path"]) for request in own} == {
        (identity, "/mine/input.parquet")
    }


_BOUNDARIES_SQL = """
    COPY (SELECT 'AF' AS continent, 'X' AS gaul0_name, 'Y' AS gaul2_name, 'FR' AS country,
                 'FR-A' AS region, unnest(['country', 'region']) AS subtype, true AS is_land,
                 'land' AS class, ST_MakeEnvelope(-1, -1, 9, 9) AS geometry,
                 {'xmin': -1.0, 'ymin': -1.0, 'xmax': 9.0, 'ymax': 9.0} AS bbox,
                 bbox AS geometry_bbox)
    TO '%s' (FORMAT parquet)
"""


@needs_aws_extension
@needs_runtime_env_in_aws_sdk
@pytest.mark.parametrize(
    "command",
    [
        "add admin-divisions s3://mine/in.parquet s3://mine/out.parquet --dataset gaul",
        "add admin-divisions s3://mine/in.parquet s3://mine/out.parquet --dataset overture",
        "add admin-divisions s3://mine/in.parquet s3://mine/out.parquet --dataset overture --vecorel",
        "partition admin s3://mine/in.parquet {tmp}/parts --levels country --force",
        "partition admin s3://mine/in.parquet s3://mine/out --vecorel --force",
        "process aggregate admin s3://mine/in.parquet s3://mine/out.parquet",
    ],
)
def test_admin_commands_use_the_named_profile_for_all_of_the_users_files(
    command, fresh_shared_database, monkeypatch, tmp_path
):
    """Its keys beat the environment's for input, join and output. The boundaries stay unsigned."""
    from geoparquet_io.core import admin_datasets, overture

    boundaries, points = tmp_path / "boundaries.parquet", tmp_path / "in.parquet"
    with duckdb_utils.get_duckdb_connection() as con:
        con.execute(_BOUNDARIES_SQL % boundaries.as_posix())
        con.execute(
            f"COPY (SELECT ST_Point(i % 8, 1) AS geometry FROM range(200) t(i)) "
            f"TO '{points.as_posix()}' (FORMAT parquet)"
        )
    gaul, divisions = "nlebovits/gaul-l2-admin/a.parquet", "overturemaps-us-west-2/a.parquet"
    monkeypatch.setattr(admin_datasets, "get_cache_dir", lambda: tmp_path / "cache")
    monkeypatch.setattr(
        admin_datasets.GAULAdminDataset, "get_default_source", lambda self: f"s3://{gaul}"
    )
    monkeypatch.setattr(overture, "get_overture_divisions_url", lambda **_: f"s3://{divisions}")

    served = {f"/{path}": boundaries.read_bytes() for path in (gaul, divisions)}
    with (
        _s3_recorder(served) as (public_endpoint, public),
        _s3_recorder({"/mine/in.parquet": points.read_bytes()}) as (own_endpoint, own),
    ):
        fresh_shared_database()
        _serve_public_data_from(public_endpoint, monkeypatch)
        _set_aws_env(("KEY-A", "tokA", "us-east-1"))
        monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://{own_endpoint}")  # pyarrow obeys only this
        root = ["--aws-profile", "fakep", "--s3-endpoint", own_endpoint, "--s3-no-ssl"]
        result = CliRunner().invoke(cli, [*root, *command.format(tmp=tmp_path).split()])
    assert result.exit_code == 0, result.output
    assert {_signer(request) for request in public} == {None}
    assert {_signer(request)[:2] for request in own} == {(_FAKE_STATIC_KEY, None)}
    uploads = [request for request in own if request["method"] == "PUT"]
    assert len(uploads) == ("s3://mine/out" in command)


def test_add_admin_divisions_reads_its_input_from_the_root_s3_endpoint(
    fresh_shared_database, fake_s3_endpoint, tmp_path
):
    endpoint, seen = fake_s3_endpoint
    root = ["--s3-endpoint", endpoint, "--s3-no-ssl"]
    command = ["add", "admin-divisions", "s3://mine/in.parquet", str(tmp_path / "out.parquet")]
    CliRunner().invoke(cli, [*root, *command, "--no-cache", "--dry-run"])
    assert "/mine/in.parquet" in {request["path"] for request in seen}


@pytest.mark.parametrize("profiled", [False, True])
def test_the_curved_geometry_read_keeps_its_connections_endpoint_and_keys(
    profiled, fresh_shared_database, fake_s3_endpoint, tmp_path
):
    """It streams from a second cursor, and DuckDB gives a new cursor no session settings."""
    from geoparquet_io.core.convert import _LinearizedRead

    fresh_shared_database()
    endpoint, seen = fake_s3_endpoint
    key, token, region = identity = ("KEY-A", "it's token A", "eu-west-1")
    _set_aws_env(("KEY-B", None, None))
    con = duckdb_utils.get_duckdb_connection(
        load_httpfs=True, s3_endpoint=endpoint, s3_use_ssl=False
    )
    # Set on the session: on Windows, httpfs sees only the variables from before its first load.
    for setting, value in {
        "s3_access_key_id": key,
        "s3_secret_access_key": "secret of KEY-A",
        "s3_session_token": token,
        "s3_region": region,
    }.items():
        con.execute(f"SET SESSION {setting} = {duckdb_utils.sql_literal(value)}")
    if profiled:
        con = duckdb_utils.ProfiledConnection(con, tmp_path / "profiles")
    with pytest.raises(duckdb.Error):
        _LinearizedRead(con, "s3://fakebucket/curved.gpkg", None, "geom")
    con.close()
    assert {_signer(request) for request in seen} == {identity}
    profiles = "".join(file.read_text() for file in tmp_path.rglob("*.json"))
    assert "secret of KEY-A" not in profiles and "token A" not in profiles


class TestProfileOnlyAppliesToS3:
    @pytest.mark.parametrize(
        "path", ["gs://b/k.parquet", "https://example.com/k.parquet", "az://c/k.parquet"]
    )
    def test_non_s3_paths_do_not_scope_the_profile(self, path):
        @uses_aws_profile
        def probe(path, profile=None):
            return get_active_s3_config().get("profile")

        assert probe(path, profile="prod") is None

    def test_an_s3_path_in_a_list_scopes_the_profile(self):
        @uses_aws_profile
        def probe(paths, profile=None):
            return get_active_s3_config().get("profile")

        assert probe(["local.parquet", "s3://b/k.parquet"], profile="prod") == "prod"

    def test_scoped_profile_tolerates_a_missing_aws_extension(self, monkeypatch):
        """A gs/az read under an exported AWS_PROFILE must not fail on INSTALL aws."""
        real = duckdb_utils._install_and_load_extension

        def _no_aws(con, name):
            if name == "aws":
                raise duckdb.IOException("offline")
            return real(con, name)

        monkeypatch.setattr(duckdb_utils, "_install_and_load_extension", _no_aws)
        with s3_config_scope({"profile": "prod"}):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            assert _credential_secrets(con) == []
        finally:
            con.close()

    def test_use_s3_auth_still_fails_without_the_aws_extension(self, monkeypatch):
        def _no_aws(con, name):
            if name == "aws":
                raise duckdb.IOException("offline")

        monkeypatch.setattr(duckdb_utils, "_install_and_load_extension", _no_aws)
        with pytest.raises(duckdb.IOException, match="offline"):
            duckdb_utils.get_duckdb_connection(
                load_spatial=False, load_httpfs=True, use_s3_auth=True
            )


@needs_aws_extension
@needs_runtime_env_in_aws_sdk
@pytest.mark.usefixtures("fake_aws_files")
class TestExportedProfileFollowsSdkPrecedence:
    """Env keys beat an exported ``AWS_PROFILE``. Only an explicit profile beats env keys.
    That is the AWS CLI and SDK order.
    """

    @staticmethod
    def _signer(endpoint, seen, *, aws_profile=None):
        from geoparquet_io.core.remote import resolve_s3_config

        config = resolve_s3_config(s3_endpoint=f"http://{endpoint}", aws_profile=aws_profile)
        with s3_config_scope(config):
            con = duckdb_utils.get_duckdb_connection(
                load_spatial=False, load_httpfs=True, use_s3_auth=True
            )
        try:
            _read_s3(con)
        finally:
            con.close()
        assert seen, "the read never reached the fake endpoint"
        return seen[0]["authorization"]

    @staticmethod
    def _env_keys(monkeypatch):
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", _FAKE_ENV_KEY)
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fakesecret")

    def test_env_keys_beat_an_exported_profile(self, fake_s3_endpoint, monkeypatch):
        endpoint, seen = fake_s3_endpoint
        self._env_keys(monkeypatch)
        monkeypatch.setenv("AWS_PROFILE", "fakep")
        assert f"Credential={_FAKE_ENV_KEY}/" in self._signer(endpoint, seen)

    def test_explicit_profile_beats_env_keys(self, fake_s3_endpoint, monkeypatch):
        endpoint, seen = fake_s3_endpoint
        self._env_keys(monkeypatch)
        auth = self._signer(endpoint, seen, aws_profile="fakep")
        assert f"Credential={_FAKE_STATIC_KEY}/" in auth

    def test_explicit_profile_beats_env_keys_and_an_exported_profile(
        self, fake_s3_endpoint, monkeypatch
    ):
        endpoint, seen = fake_s3_endpoint
        self._env_keys(monkeypatch)
        monkeypatch.setenv("AWS_PROFILE", "missing")
        auth = self._signer(endpoint, seen, aws_profile="fakep")
        assert f"Credential={_FAKE_STATIC_KEY}/" in auth

    def test_exported_profile_alone_still_signs(self, fake_s3_endpoint, monkeypatch):
        endpoint, seen = fake_s3_endpoint
        monkeypatch.setenv("AWS_PROFILE", "fakep")
        assert f"Credential={_FAKE_STATIC_KEY}/" in self._signer(endpoint, seen)

    def test_exported_profile_alone_builds_no_secret_like_main(self, monkeypatch):
        """Without use_s3_auth an exported AWS_PROFILE is left to the SDK, as on main."""
        from geoparquet_io.core.remote import resolve_s3_config

        monkeypatch.setenv("AWS_PROFILE", "fakep")
        with s3_config_scope(resolve_s3_config()):
            con = duckdb_utils.get_duckdb_connection(load_spatial=False, load_httpfs=True)
        try:
            assert _credential_secrets(con) == []
        finally:
            con.close()


def test_resolve_s3_config_marks_an_exported_profile(monkeypatch):
    from geoparquet_io.core.remote import resolve_s3_config

    monkeypatch.setenv("AWS_PROFILE", "outer")
    assert resolve_s3_config()["profile_from_env"] is True
    assert resolve_s3_config(aws_profile="p")["profile_from_env"] is False


def test_decorator_profile_counts_as_explicit_inside_an_exported_profile_scope(monkeypatch):
    """``profile=`` on a decorated call is explicit even inside a scope built from env."""
    from geoparquet_io.core.remote import resolve_s3_config

    monkeypatch.setenv("AWS_PROFILE", "outer")

    @uses_aws_profile
    def probe(path, profile=None):
        return duckdb_utils._resolve_s3_settings(None, None, None)["profile"]

    with s3_config_scope(resolve_s3_config()):
        assert duckdb_utils._resolve_s3_settings(None, None, None)["profile"] is None
        assert probe("s3://b/k.parquet", profile="inner") == "inner"


def test_staging_callers_keep_profile_scope_through_publication(monkeypatch):
    """Every profile-bearing staging owner keeps credentials until final upload."""
    import ast
    from pathlib import Path

    read_text = Path.read_text

    def windows_read_text(path, encoding=None, **kwargs):
        return read_text(path, encoding=encoding or "cp1252", **kwargs)

    monkeypatch.setattr(Path, "read_text", windows_read_text)
    missing = []
    for path in (Path(__file__).parents[1] / "geoparquet_io").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.FunctionDef):
                continue
            if not {"profile", "write", "remote"} & {
                arg.arg for arg in node.args.args + node.args.kwonlyargs
            }:
                continue
            staged = any(
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Name)
                and call.func.id == "atomic_write"
                for call in ast.walk(node)
            )
            scoped = any(
                isinstance(d, ast.Name) and d.id == "uses_aws_profile" for d in node.decorator_list
            )
            if staged and not scoped:
                missing.append(f"{path.name}:{node.name}")
            if path.name == "write_funnels.py" and node.name in (
                "rewrite_file_through_funnel",
                "_rewrite_parquet",
            ):
                assert not any(
                    isinstance(call, ast.Call)
                    and isinstance(call.func, ast.Name)
                    and call.func.id == "upload_if_remote"
                    for call in ast.walk(node)
                ), f"{node.name}: repair staging must own final upload"
    assert not missing, missing
