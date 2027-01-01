"""Unit tests for ``KernelDatabricksClient`` — the error mapping,
state-mapping, async-handle bookkeeping, and method-level guards
that don't require a live kernel session.

The connector's ``databricks.sql.backend.kernel.client`` module
imports the ``databricks_sql_kernel`` extension at import time, so
this test installs a fake module into ``sys.modules`` *before*
importing the client. The fake exposes the minimum surface the
client touches (``Session``, ``KernelError``, ``Statement``,
``ExecutedStatement``, ``ExecutedAsyncStatement``, ``ResultStream``,
``metadata``).
"""

from __future__ import annotations

import errno
import io
import sys
import threading
import types
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Optional
from unittest.mock import call, MagicMock

import pytest

# pyarrow is an optional dep; the kernel client's result_set imports
# it eagerly, so the whole module must skip when pyarrow is missing.
pa = pytest.importorskip("pyarrow")


# ---------------------------------------------------------------------------
# Fake databricks_sql_kernel module — installed before client.py imports.
# ---------------------------------------------------------------------------


class _FakeKernelError(Exception):
    """Stand-in for ``databricks_sql_kernel.KernelError``. Carries
    the structured attrs the connector forwards onto the re-raised
    PEP 249 exception."""

    def __init__(
        self,
        code: str = "Unknown",
        message: str = "boom",
        sql_state: Optional[str] = None,
        query_id: Optional[str] = None,
        diagnostic_info: Optional[str] = None,
        display_message: Optional[str] = None,
        error_details_json: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.sql_state = sql_state
        self.error_code = None
        self.vendor_code = None
        self.http_status = None
        self.retryable = False
        self.query_id = query_id
        # Extended server status forwarded across the PyO3 boundary
        # (kernel #121). Defaults None so existing tests are unaffected.
        self.diagnostic_info = diagnostic_info
        self.display_message = display_message
        self.error_details_json = error_details_json


# These unit tests exercise the connector's error-mapping / wiring logic
# and need a *controllable* fake ``KernelError`` (to simulate arbitrary
# kernel error codes), so they install a fake ``databricks_sql_kernel``
# into ``sys.modules`` unconditionally.
#
# IMPORTANT: this fake is session-global and shadows a real wheel if one
# is installed. Tests that need the REAL wheel (the use_kernel routing
# test in test_session.py, and the e2e suite in
# tests/e2e/test_kernel_backend.py) MUST be run in a SEPARATE pytest
# invocation from this file — never `pytest tests/unit tests/e2e` in one
# session when the real wheel is installed. Both of those real-wheel
# tests detect the shadowing (real wheel present but sys.modules holds a
# stub) and FAIL LOUDLY rather than silently skipping, so a CI job that
# accidentally mixes them will go red instead of falsely green. The
# kernel CI matrix runs the real-wheel tests as their own step.
_fake_kernel_module = types.ModuleType("databricks_sql_kernel")
_fake_kernel_module.KernelError = _FakeKernelError  # type: ignore[attr-defined]
_fake_kernel_module.Session = MagicMock()  # type: ignore[attr-defined]
sys.modules.setdefault("databricks_sql_kernel", _fake_kernel_module)


# Importing the client now picks up the fake module via
# ``import databricks_sql_kernel as _kernel`` at the top of client.py.
from databricks.sql.auth.authenticators import AccessTokenAuthProvider
from databricks.sql.backend.kernel import client as kernel_client
from databricks.sql.backend.types import CommandId, CommandState
from databricks.sql.exc import (
    DatabaseError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    ServerOperationError,
)


@pytest.fixture(autouse=True)
def reset_kernel_session_parameter_support(monkeypatch):
    monkeypatch.setattr(kernel_client, "_KERNEL_SESSION_PARAMETER_SUPPORT", None)
    monkeypatch.setattr(kernel_client, "_FRACTIONAL_RETRY_SECS_SUPPORT", None)


# ---------------------------------------------------------------------------
# Error mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "code, expected_cls",
    [
        ("InvalidArgument", ProgrammingError),
        ("Unauthenticated", OperationalError),
        ("PermissionDenied", OperationalError),
        ("NotFound", ProgrammingError),
        ("ResourceExhausted", OperationalError),
        ("Unavailable", OperationalError),
        ("Timeout", OperationalError),
        ("Cancelled", OperationalError),
        ("DataLoss", DatabaseError),
        ("Internal", DatabaseError),
        ("InvalidStatementHandle", ProgrammingError),
        ("NetworkError", OperationalError),
        # `SqlError` is the kernel's slug for server-side query
        # failures (syntax error, missing object, etc.) — exactly the
        # case Thrift's backend surfaces as ``ServerOperationError``.
        # Match Thrift so user code that catches the specific class
        # works equivalently. ``ServerOperationError`` is itself a
        # ``DatabaseError`` subclass, so existing catches of the base
        # class are unaffected.
        ("SqlError", ServerOperationError),
        ("Unknown", DatabaseError),
    ],
)
def test_code_to_exception_mapping(code, expected_cls):
    """Every entry in ``_CODE_TO_EXCEPTION`` maps to the documented
    PEP 249 class. Cause chaining happens at the ``raise ... from exc``
    call site, not inside ``_reraise_kernel_error`` — verified
    separately by ``test_kernel_error_chains_through_wrap``."""
    err = _FakeKernelError(code=code, message=f"{code} boom")
    out = kernel_client._reraise_kernel_error(err)
    assert isinstance(out, expected_cls)
    assert "boom" in str(out)


def test_unknown_code_falls_back_to_database_error():
    err = _FakeKernelError(code="SomethingNew", message="…")
    out = kernel_client._reraise_kernel_error(err)
    assert isinstance(out, DatabaseError)


def test_reraise_forwards_structured_attributes():
    err = _FakeKernelError(
        code="SqlError",
        message="table not found",
        sql_state="42P01",
        query_id="q-123",
    )
    out = kernel_client._reraise_kernel_error(err)
    assert out.code == "SqlError"
    assert out.sql_state == "42P01"
    assert out.query_id == "q-123"
    # Optional fields default to None on the source exception and
    # come through verbatim on the re-raised side.
    for attr in ("error_code", "vendor_code", "http_status"):
        assert getattr(out, attr) is None
    assert out.retryable is False


def test_reraise_forwards_extended_status_attributes():
    """display_message / diagnostic_info / error_details_json now cross
    the PyO3 boundary (kernel #121) and must be forwarded onto the
    re-raised exception so callers can read them."""
    err = _FakeKernelError(
        code="SqlError",
        message="boom",
        diagnostic_info="org.apache.spark...stack",
        display_message="user-facing msg",
        error_details_json='{"k":1}',
    )
    out = kernel_client._reraise_kernel_error(err)
    assert out.diagnostic_info == "org.apache.spark...stack"
    assert out.display_message == "user-facing msg"
    assert out.error_details_json == '{"k":1}'


def test_local_file_error_becomes_os_error():
    err = _FakeKernelError(code="NotFound", message="No such file or directory")
    err.local_os_error = errno.ENOENT
    err.local_path = "/data/missing.csv"
    out = kernel_client._reraise_kernel_error(err)
    assert isinstance(out, FileNotFoundError)
    assert out.errno == errno.ENOENT
    assert out.filename == "/data/missing.csv"


def test_volume_storage_http_error_is_operational_error():
    err = _FakeKernelError(
        code="NotFound", message="Volume storage request failed: HTTP 404"
    )
    err.error_code = "VOLUME_STORAGE_HTTP_ERROR"
    out = kernel_client._reraise_kernel_error(err)
    assert isinstance(out, OperationalError)
    assert "HTTP 404" in str(out)


def test_server_operation_error_populates_context_like_thrift():
    """A SqlError maps to ServerOperationError; its ``context`` must
    carry ``diagnostic-info`` (the Spark stack trace) and
    ``operation-id``, matching the Thrift backend so callers reading
    ``err.context["diagnostic-info"]`` work identically on use_kernel."""
    err = _FakeKernelError(
        code="SqlError",
        message="table not found",
        query_id="q-123",
        diagnostic_info="org.apache.spark...stack",
    )
    out = kernel_client._reraise_kernel_error(err)
    assert isinstance(out, ServerOperationError)
    assert out.context["diagnostic-info"] == "org.apache.spark...stack"
    assert out.context["operation-id"] == "q-123"


def test_kernel_error_chains_through_wrap():
    """``raise wrap_kernel_exception(...) from exc`` is the call-site
    pattern; ``__cause__`` must be set to the original ``KernelError``
    so users can dig out the structured fields via ``e.__cause__``."""
    src = _FakeKernelError(code="SqlError", message="boom", sql_state="42P01")
    try:
        try:
            raise src
        except Exception as exc:
            from databricks.sql.backend.kernel._errors import wrap_kernel_exception

            raise wrap_kernel_exception("test_site", exc) from exc
    except DatabaseError as out:
        assert out.__cause__ is src
        assert getattr(out, "sql_state", None) == "42P01"
    else:
        raise AssertionError("expected DatabaseError")


# ---------------------------------------------------------------------------
# State mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "kernel_state, expected",
    [
        ("Pending", CommandState.PENDING),
        ("Running", CommandState.RUNNING),
        ("Succeeded", CommandState.SUCCEEDED),
        ("Failed", CommandState.FAILED),
        ("Cancelled", CommandState.CANCELLED),
        ("Closed", CommandState.CLOSED),
    ],
)
def test_state_to_command_state_mapping(kernel_state, expected):
    assert kernel_client._STATE_TO_COMMAND_STATE[kernel_state] == expected


# ---------------------------------------------------------------------------
# Client lifecycle / guards (no live session)
# ---------------------------------------------------------------------------


def _make_client() -> kernel_client.KernelDatabricksClient:
    """Build a client with a PAT auth provider; the kernel ``Session``
    isn't opened until ``open_session`` runs."""
    return kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
    )


def test_no_open_session_guards_raise_interface_error():
    """Every method that depends on an open kernel session must
    raise ``InterfaceError`` before any kernel call."""
    c = _make_client()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    with pytest.raises(InterfaceError, match="open session"):
        c.execute_command(
            operation="SELECT 1",
            session_id=MagicMock(),
            max_rows=1,
            max_bytes=1,
            lz4_compression=False,
            cursor=cursor,
            use_cloud_fetch=False,
            parameters=[],
            async_op=False,
            enforce_embedded_schema_correctness=False,
        )

    for method, kwargs in [
        ("get_catalogs", {}),
        ("get_schemas", {}),
        ("get_tables", {}),
        ("get_columns", {"catalog_name": "main"}),
    ]:
        with pytest.raises(InterfaceError):
            getattr(c, method)(
                session_id=MagicMock(),
                max_rows=1,
                max_bytes=1,
                cursor=cursor,
                **kwargs,
            )

    # The async-state methods attach to the kernel session by id; they
    # must also guard a closed/absent session before the kernel call.
    cid = CommandId.from_sea_statement_id("any-id")
    with pytest.raises(InterfaceError):
        c.get_query_state(cid)
    with pytest.raises(InterfaceError):
        c.get_execution_result(cid, cursor=cursor)


def test_open_session_rejects_double_open(monkeypatch):
    """Two ``open_session`` calls on the same client must fail —
    the kernel session is bound to a single open call."""
    c = _make_client()
    c._kernel_session = MagicMock()  # pretend already open
    with pytest.raises(InterfaceError, match="already has an open session"):
        c.open_session(session_configuration=None, catalog=None, schema=None)


@pytest.mark.parametrize(
    "kwargs, expected_flag",
    [
        ({}, False),  # default → arrow-native → kernel JSON off
        ({"_use_arrow_native_complex_types": True}, False),
        ({"_use_arrow_native_complex_types": False}, True),
    ],
)
def test_open_session_passes_complex_types_as_json_to_kernel(
    monkeypatch, kwargs, expected_flag
):
    """``_use_arrow_native_complex_types=False`` flips the kernel's
    ``complex_types_as_json`` post-processor on; the default and
    explicit ``True`` both leave it off. The flag is inverted at the
    boundary because the connector's option is "native Arrow"-shaped
    and the kernel's is "rewrite to JSON strings"-shaped."""
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)

    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        **kwargs,
    )
    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured.get("complex_types_as_json") is expected_flag


@pytest.mark.parametrize(
    "kwargs, configuration, expected",
    [
        ({}, {"TIMEZONE": "UTC"}, {"TIMEZONE": "UTC"}),
        (
            {"use_cloud_fetch": True},
            {"can_cloud_download": "false"},
            {"can_cloud_download": "false"},
        ),
        ({"use_cloud_fetch": False}, None, {"cloudfetch_enabled": "false"}),
        (
            {"use_cloud_fetch": False},
            {"TIMEZONE": "UTC"},
            {"TIMEZONE": "UTC", "cloudfetch_enabled": "false"},
        ),
        (
            {"use_cloud_fetch": False},
            {"can_cloud_download": "true"},
            {"can_cloud_download": "true", "cloudfetch_enabled": "false"},
        ),
        (
            {"use_cloud_fetch": False},
            {"CLOUDFETCH_ENABLED": "true", "cloudfetch_enabled": "true"},
            {"CLOUDFETCH_ENABLED": "true", "cloudfetch_enabled": "false"},
        ),
    ],
)
def test_open_session_honors_cloudfetch_option(
    monkeypatch, kwargs, configuration, expected
):
    captured = {}

    def fake_session(**options):
        captured.update(options)
        session = MagicMock()
        session.session_id = "sess-id"
        return session

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    client = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        **kwargs,
    )
    original = dict(configuration) if configuration is not None else None
    client.open_session(configuration, catalog=None, schema=None)
    assert captured["session_conf"] == {
        "cloudfetch_max_chunks_in_memory": "16",
        **expected,
    }
    assert configuration == original


@pytest.mark.parametrize("timeout", [None, 0, 12.5])
def test_open_session_passes_request_timeout_to_kernel(monkeypatch, timeout):
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        request_timeout_secs=timeout,
    )

    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["request_timeout_secs"] == timeout


@pytest.mark.parametrize("max_connections", [None, 41])
def test_open_session_passes_max_connections_to_kernel(monkeypatch, max_connections):
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        max_connections=max_connections,
    )

    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["max_connections"] == max_connections


@pytest.mark.parametrize("enabled", [True, False])
def test_open_session_passes_geospatial_representation_to_kernel(monkeypatch, enabled):
    captured = {}

    def fake_session(*, enable_geospatial_support=True, **kw):
        captured["enable_geospatial_support"] = enable_geospatial_support
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        enable_geospatial_support=enabled,
    )

    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["enable_geospatial_support"] is enabled


def test_open_session_disables_native_geospatial_support_by_default(monkeypatch):
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
    )

    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["enable_geospatial_support"] is False


def test_open_session_rejects_explicit_geospatial_option_with_old_kernel(
    monkeypatch,
):
    def fake_session_without_geospatial(
        host,
        http_path,
        *,
        catalog=None,
        schema=None,
        session_conf=None,
        complex_types_as_json=False,
        intervals_as_string=False,
        request_timeout_secs=None,
        auth_type=None,
        access_token=None,
    ):
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(
        kernel_client._kernel, "Session", fake_session_without_geospatial
    )
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        enable_geospatial_support=False,
    )

    with pytest.raises(NotSupportedError, match="newer databricks-sql-kernel"):
        c.open_session(session_configuration=None, catalog=None, schema=None)


def test_geospatial_option_rejects_non_bool():
    with pytest.raises(ValueError, match="must be a bool"):
        kernel_client._kernel_geospatial_kwargs("false")


@pytest.mark.parametrize("port", [8443, 443, 0])
def test_open_session_passes_port_to_kernel_as_port_kwarg(monkeypatch, port):
    """A set ``_port`` reaches the binding as ``port=`` as is. The host is passed
    unchanged: the kernel validates the port and applies it, not the driver."""
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        return MagicMock(session_id="sess-id")

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        port=port,
    )
    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["host"] == "example.cloud.databricks.com"
    assert captured["port"] == port


def test_open_session_sends_no_port_kwarg_without_a_port(monkeypatch):
    """An unset ``_port`` sends no ``port`` kwarg, so the default path is unchanged."""
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        return MagicMock(session_id="sess-id")

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
    )
    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert "port" not in captured
    assert captured["host"] == "example.cloud.databricks.com"


def test_open_session_port_on_a_kernel_without_port_raises_not_supported(
    monkeypatch,
):
    def fake_session_without_port(host, http_path, *, enable_geospatial_support=False):
        raise AssertionError("must not construct a session")

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session_without_port)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        port=8443,
    )

    with pytest.raises(NotSupportedError, match="newer databricks-sql-kernel"):
        c.open_session(session_configuration=None, catalog=None, schema=None)


class _CountingProvider(AccessTokenAuthProvider):
    def __init__(self):
        super().__init__("unused")
        self.calls = 0

    def add_headers(self, request_headers):
        self.calls += 1
        request_headers["Authorization"] = f"Bearer prov#{self.calls}"


def _provider_client(provider):
    return kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=provider,
        ssl_options=None,
        auth_options={"credentials_provider": object(), "access_token": "pat#1"},
    )


def test_open_session_passes_credentials_provider_as_header_provider(monkeypatch):
    """The kernel gets the connector's provider as a callable, not a token snapshot."""
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        return MagicMock(session_id="sess-id")

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    provider = _CountingProvider()
    _provider_client(provider).open_session(
        session_configuration=None, catalog=None, schema=None
    )

    assert captured["auth_type"] == "external"
    assert "access_token" not in captured
    assert provider.calls == 0
    assert captured["header_provider"]() == {"Authorization": "Bearer prov#1"}
    assert captured["header_provider"]() == {"Authorization": "Bearer prov#2"}


def test_open_session_credentials_provider_on_an_old_kernel_raises_not_supported(
    monkeypatch,
):
    def fake_session_without_header_provider(
        host,
        http_path,
        *,
        auth_type=None,
        access_token=None,
        enable_geospatial_support=False,
    ):
        raise AssertionError("must not construct a session")

    monkeypatch.setattr(
        kernel_client._kernel, "Session", fake_session_without_header_provider
    )
    with pytest.raises(
        NotSupportedError,
        match="credentials_provider requires a newer databricks-sql-kernel",
    ):
        _provider_client(_CountingProvider()).open_session(
            session_configuration=None, catalog=None, schema=None
        )


_HOST = "example.cloud.databricks.com"


@pytest.mark.parametrize(
    "method, env, expected",
    [
        pytest.param(None, {"HTTPS_PROXY": "http://p:3128"}, {}, id="unset"),
        pytest.param("", {"HTTPS_PROXY": "http://p:3128"}, {}, id="empty-is-unset"),
        pytest.param("basic", {"HTTPS_PROXY": "http://u:pw@p:3128"}, {}, id="basic"),
        pytest.param("negotiate", {}, {}, id="no-proxy"),
        pytest.param(
            "negotiate",
            {"HTTPS_PROXY": "http://p.corp:3128", "NO_PROXY": ".databricks.com"},
            {
                "proxy_url": "http://p.corp:3128",
                "token_host": "p.corp",
                "proxy_bypass_hosts": ".databricks.com," + _HOST,
            },
            id="host-in-no-proxy-still-gets-proxy-and-bypass-list",
        ),
        pytest.param(
            "negotiate",
            {"ALL_PROXY": "http://a.corp:3128"},
            {"proxy_url": "http://a.corp:3128", "token_host": "a.corp"},
            id="all-proxy-fallback",
        ),
        pytest.param(
            "negotiate",
            {"HTTPS_PROXY": "http://p.corp:3128", "ALL_PROXY": "http://a.corp:3128"},
            {"proxy_url": "http://p.corp:3128", "token_host": "p.corp"},
            id="scheme-proxy-beats-all-proxy",
        ),
        pytest.param(
            "negotiate",
            {"HTTPS_PROXY": "http://p.corp:3128"},
            {"proxy_url": "http://p.corp:3128", "token_host": "p.corp"},
            id="proxy",
        ),
        pytest.param(
            "negotiate",
            {"HTTPS_PROXY": "http://u:pw@p.corp:3128"},
            {"proxy_url": "http://p.corp:3128", "token_host": "p.corp"},
            id="userinfo-dropped",
        ),
        pytest.param(
            "negotiate",
            {"HTTPS_PROXY": "http://p.corp:3128", "NO_PROXY": "localhost,.internal"},
            {
                "proxy_url": "http://p.corp:3128",
                "token_host": "p.corp",
                "proxy_bypass_hosts": "localhost,.internal",
            },
            id="bypass-list-forwarded",
        ),
        pytest.param("unknown", {}, {}, id="unknown-without-proxy-unchanged"),
    ],
)
def test_open_session_proxy_kwargs(monkeypatch, method, env, expected):
    """Only ``negotiate`` with an applicable proxy reaches the kernel."""
    for name in (
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
    ):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    tokens = []
    monkeypatch.setattr(
        kernel_client,
        "negotiate_proxy_token",
        lambda host: tokens.append(host) or b"tok",
    )
    captured = {}

    def fake_session(*, proxy_negotiate_token=None, **kw):
        captured.update(kw)
        if proxy_negotiate_token is not None:
            assert proxy_negotiate_token() == b"tok"
            captured["token_host"] = tokens[-1]
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname=_HOST,
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        proxy_auth_method=method,
    )
    c.open_session(session_configuration=None, catalog=None, schema=None)

    proxy = {k: v for k, v in captured.items() if k.startswith(("proxy", "token"))}
    assert proxy == expected


@pytest.mark.parametrize("method", ["Negotiate", "NEGOTIATE", "kerberos"])
def test_unsupported_proxy_auth_method_raises_once_proxy_found(monkeypatch, method):
    """Like Thrift, the value is case-sensitive and an unsupported one raises
    only when a proxy applies."""
    for name in ("ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy", "https_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTPS_PROXY", "http://p.corp:3128")
    with pytest.raises(ValueError, match="Unsupported proxy_auth_method"):
        kernel_client._kernel_proxy_kwargs(_HOST, method)
    monkeypatch.delenv("HTTPS_PROXY")
    assert kernel_client._kernel_proxy_kwargs(_HOST, method) == {}


def test_open_session_unsupported_proxy_auth_method_raises_plain_value_error(
    monkeypatch,
):
    """open_session lets the ValueError through unwrapped, as on Thrift."""
    for name in ("ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy", "https_proxy"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HTTPS_PROXY", "http://p.corp:3128")

    def fake_session(**kw):
        raise AssertionError("must not construct a session")

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname=_HOST,
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        proxy_auth_method="kerberos",
    )
    with pytest.raises(ValueError, match="Unsupported proxy_auth_method") as info:
        c.open_session(session_configuration=None, catalog=None, schema=None)
    assert type(info.value) is ValueError


@pytest.mark.parametrize("bypassed", [True, False])
def test_negotiate_system_bypass_list_covers_workspace_host(monkeypatch, bypassed):
    """A macOS or Windows system proxy has no "no" entry; the workspace host is
    added to the kernel bypass list when ``proxy_bypass()`` matches it."""
    monkeypatch.setattr(
        urllib.request, "getproxies", lambda: {"https": "http://p.corp:3128"}
    )
    checked = []
    monkeypatch.setattr(
        urllib.request,
        "proxy_bypass",
        lambda host: checked.append(host) or bypassed,
    )
    monkeypatch.setattr(
        kernel_client, "_kernel_session_accepts_kwarg", lambda name: True
    )

    kwargs = kernel_client._kernel_proxy_kwargs(f"https://{_HOST}:8443", "negotiate")

    assert kwargs["proxy_url"] == "http://p.corp:3128"
    assert checked == [_HOST]
    if bypassed:
        assert kwargs["proxy_bypass_hosts"] == _HOST
    else:
        assert "proxy_bypass_hosts" not in kwargs


@pytest.mark.parametrize(
    "uri_host, env, expected_url",
    [
        pytest.param(
            "https://example.cloud.databricks.com:8443",
            {"HTTPS_PROXY": "http://p.corp:3128"},
            "http://p.corp:3128",
            id="uri-proxied",
        ),
        pytest.param(
            "https://example.cloud.databricks.com:8443",
            {
                "HTTPS_PROXY": "http://p.corp:3128",
                "NO_PROXY": "example.cloud.databricks.com",
            },
            "http://p.corp:3128",
            id="uri-host-in-no-proxy-keeps-proxy",
        ),
        pytest.param(
            "http://example.cloud.databricks.com",
            {"HTTP_PROXY": "http://h.corp:3128", "HTTPS_PROXY": "http://p.corp:3128"},
            "http://h.corp:3128",
            id="uri-http-scheme",
        ),
    ],
)
def test_negotiate_proxy_kwargs_for_connection_uri_host(
    monkeypatch, uri_host, env, expected_url
):
    """A ``_connection_uri`` host (``scheme://host:port``) is matched by its scheme
    and bare hostname, like Thrift."""
    for name in (
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
        "ALL_PROXY",
        "all_proxy",
    ):
        monkeypatch.delenv(name, raising=False)
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(
        kernel_client, "_kernel_session_accepts_kwarg", lambda name: True
    )

    kwargs = kernel_client._kernel_proxy_kwargs(uri_host, "negotiate")

    assert kwargs.get("proxy_url") == expected_url


def test_negotiate_proxy_with_old_kernel_fails_closed(monkeypatch):
    monkeypatch.setenv("HTTPS_PROXY", "http://p.corp:3128")
    monkeypatch.delenv("ALL_PROXY", raising=False)
    monkeypatch.delenv("all_proxy", raising=False)
    monkeypatch.delenv("NO_PROXY", raising=False)
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.setattr(
        kernel_client, "_kernel_session_accepts_kwarg", lambda name: False
    )
    with pytest.raises(NotSupportedError, match="newer databricks-sql-kernel"):
        kernel_client._kernel_proxy_kwargs(_HOST, "negotiate")


@pytest.mark.parametrize(
    "header, expected",
    [
        pytest.param("Negotiate dG9r", b"tok", id="token"),
        pytest.param(None, ValueError, id="no-header"),
        pytest.param("Basic dG9r", ValueError, id="wrong-scheme"),
        pytest.param(RuntimeError("No Kerberos credentials"), RuntimeError, id="gss"),
    ],
)
def test_negotiate_proxy_token(monkeypatch, header, expected):
    from databricks.sql.common import http_utils

    calls = []

    class FakeAuth:
        def generate_request_header(self, response, host, is_preemptive=False):
            calls.append((response, host, is_preemptive))
            if isinstance(header, Exception):
                raise header
            return header

    fake = types.ModuleType("requests_kerberos")
    fake.HTTPKerberosAuth = FakeAuth  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "requests_kerberos", fake)
    if isinstance(expected, bytes):
        assert http_utils.negotiate_proxy_token("p.corp") == expected
    else:
        with pytest.raises(expected):
            http_utils.negotiate_proxy_token("p.corp")
    assert calls == [(None, "p.corp", True)]


def test_negotiate_proxy_token_hides_spnego_token_logs(monkeypatch, caplog):
    import logging

    from databricks.sql.common import http_utils

    fake = types.ModuleType("requests_kerberos")

    class FakeAuth:
        def generate_request_header(self, response, host, is_preemptive=False):
            spnego_log = logging.getLogger("spnego._gss")
            spnego_log.debug("GSSAPI step output: %s", "c2VjcmV0LXRva2Vu")
            spnego_log.debug("other spnego detail")
            return "Negotiate c2VjcmV0LXRva2Vu"

    fake.HTTPKerberosAuth = FakeAuth  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "requests_kerberos", fake)
    with caplog.at_level(logging.DEBUG):
        assert http_utils.negotiate_proxy_token("p.corp") == b"secret-token"
    assert "c2VjcmV0LXRva2Vu" not in caplog.text
    assert "other spnego detail" in caplog.text


def test_negotiate_proxy_token_requires_requests_kerberos(monkeypatch):
    from databricks.sql.common import http_utils

    monkeypatch.setitem(sys.modules, "requests_kerberos", None)
    with pytest.raises(ImportError, match="requires the requests-kerberos package"):
        http_utils.negotiate_proxy_token("p.corp")


def test_open_session_passes_phase_7_telemetry_kwargs_to_kernel(monkeypatch):
    """Kernel telemetry phase 7 added binding/runtime identity and
    telemetry config kwargs to ``databricks_sql_kernel.Session``."""
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    monkeypatch.setattr(
        kernel_client.TelemetryHelper,
        "get_driver_system_configuration",
        lambda: types.SimpleNamespace(
            driver_name="Databricks SQL Python Connector",
            driver_version="1.2.3",
            runtime_name="Python 3.12.0",
            runtime_version="3.12.0",
            runtime_vendor="CPython",
            os_name="Linux",
            os_version="6.1",
            os_arch="x86_64",
            client_app_name=None,
            locale_name="en_US",
            char_set_encoding="utf-8",
        ),
    )

    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        telemetry_options={
            "enable_telemetry": True,
            "telemetry_batch_size": 17,
            "telemetry_flush_interval_ms": 300_000,
            "telemetry_circuit_breaker_enabled": False,
        },
    )
    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["driver_name"] == "Databricks SQL Python Connector"
    assert captured["driver_version"] == "1.2.3"
    assert captured["runtime_name"] == "Python 3.12.0"
    assert captured["runtime_version"] == "3.12.0"
    assert captured["runtime_vendor"] == "CPython"
    assert captured["os_name"] == "Linux"
    assert captured["os_version"] == "6.1"
    assert captured["os_arch"] == "x86_64"
    assert captured["client_app_name"] is None
    assert captured["locale_name"] == "en_US"
    assert captured["char_set_encoding"] == "utf-8"
    assert captured["process_name"] is None
    assert captured["telemetry_enabled"] is True
    assert captured["telemetry_batch_size"] == 17
    assert captured["telemetry_flush_interval_ms"] == 300_000
    assert captured["telemetry_circuit_breaker_enabled"] is False


@pytest.mark.parametrize("value", [0, -1, "300000", 1.5, True])
def test_invalid_telemetry_flush_interval_is_rejected(value):
    with pytest.raises(ValueError, match="telemetry_flush_interval_ms"):
        kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            telemetry_options={"telemetry_flush_interval_ms": value},
        )


def test_unset_telemetry_flush_interval_is_not_forwarded(monkeypatch):
    monkeypatch.setattr(kernel_client, "_kernel_session_accepts_kwarg", lambda _: True)
    kwargs = kernel_client._kernel_telemetry_kwargs(
        {"enable_telemetry": True, "telemetry_flush_interval_ms": None}
    )
    assert "telemetry_flush_interval_ms" not in kwargs


def test_open_session_omits_optional_kwargs_kernel_does_not_accept(monkeypatch):
    """Optional kwargs must NOT be forwarded to a kernel ``Session`` whose
    fixed constructor doesn't declare them.

    The real ``databricks_sql_kernel.Session`` is a PyO3 class with a fixed
    signature. The other tests here use a ``**kwargs`` MagicMock that silently
    swallows unsupported kwargs; this fixed-signature fake proves the client
    filters optional kwargs.
    """
    captured = {}

    # Accept baseline connection/tls/retry kwargs but no max-connections,
    # phase-7 identity, or telemetry kwargs, and no **kwargs catch-all.
    def fake_session_without_optional_kwargs(
        host,
        http_path,
        *,
        auth_type=None,
        access_token=None,
        client_id=None,
        client_secret=None,
        oauth_scopes=None,
        token_url=None,
        redirect_port=None,
        oauth_callback_timeout_secs=None,
        tls_ca_cert=None,
        tls_skip_verify=False,
        tls_skip_hostname_verify=False,
        tls_client_cert=None,
        tls_client_key=None,
        retry_min_wait_secs=None,
        retry_max_wait_secs=None,
        retry_max_attempts=None,
        retry_overall_timeout_secs=None,
        http_headers=None,
        catalog=None,
        schema=None,
        session_conf=None,
        enable_geospatial_support=True,
        complex_types_as_json=False,
        intervals_as_string=False,
        request_timeout_secs=None,
    ):
        captured["host"] = host
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(
        kernel_client._kernel, "Session", fake_session_without_optional_kwargs
    )
    monkeypatch.setattr(
        kernel_client.TelemetryHelper,
        "get_driver_system_configuration",
        lambda: types.SimpleNamespace(
            driver_name="Databricks SQL Python Connector",
            driver_version="1.2.3",
            runtime_name="Python 3.12.0",
            runtime_version="3.12.0",
            runtime_vendor="CPython",
            os_name="Linux",
            os_version="6.1",
            os_arch="x86_64",
            client_app_name=None,
            locale_name="en_US",
            char_set_encoding="utf-8",
        ),
    )

    # The kwargs the client builds must be filtered to what fake_session
    # accepts, so open_session succeeds instead of raising TypeError.
    kwargs = kernel_client._kernel_telemetry_kwargs(
        {
            "enable_telemetry": True,
            "telemetry_batch_size": 17,
            "telemetry_flush_interval_ms": 300_000,
        }
    )
    assert kwargs == {}, f"expected no unsupported phase-7 kwargs, got {kwargs}"

    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        max_connections=41,
        telemetry_options={"enable_telemetry": True, "telemetry_batch_size": 17},
    )
    # Would raise TypeError if the client forwarded max-connections or
    # phase-7 kwargs the fixed-signature Session doesn't declare.
    c.open_session(session_configuration=None, catalog=None, schema=None)
    assert captured["host"] == "example.cloud.databricks.com"


def test_kernel_session_signature_is_reused(monkeypatch):
    class Session:
        def __init__(self, *, driver_name=None, max_connections=None):
            pass

    signature = MagicMock(wraps=kernel_client.inspect.signature)
    monkeypatch.setattr(kernel_client._kernel, "Session", Session)
    monkeypatch.setattr(kernel_client.inspect, "signature", signature)

    assert kernel_client._kernel_session_accepts_kwarg("driver_name") is True
    assert kernel_client._kernel_session_accepts_kwarg("max_connections") is True
    assert kernel_client._kernel_session_accepts_kwarg("unsupported") is False
    signature.assert_called_once_with(Session)


@pytest.mark.parametrize("signature_error", [None, TypeError, ValueError])
def test_kernel_session_signature_is_shared_across_threads(
    monkeypatch, signature_error
):
    class Session:
        def __init__(self, *, driver_name=None):
            pass

    inspect_signature = kernel_client.inspect.signature
    lock = threading.Lock()
    lock_attempted = threading.Event()
    signature_started = threading.Event()
    release_signature = threading.Event()

    class NotifyingLock:
        def __enter__(self):
            lock_attempted.set()
            return lock.__enter__()

        def __exit__(self, *args):
            return lock.__exit__(*args)

    def inspect_session(session_type):
        signature_started.set()
        assert release_signature.wait(timeout=10)
        if signature_error is not None:
            raise signature_error("no signature found for builtin type")
        return inspect_signature(session_type)

    signature = MagicMock(side_effect=inspect_session)
    monkeypatch.setattr(kernel_client._kernel, "Session", Session)
    monkeypatch.setattr(kernel_client.inspect, "signature", signature)
    monkeypatch.setattr(
        kernel_client, "_KERNEL_SESSION_PARAMETER_SUPPORT_LOCK", NotifyingLock()
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(
            kernel_client._kernel_session_accepts_kwarg, "driver_name"
        )
        try:
            assert signature_started.wait(timeout=10)
            lock_attempted.clear()
            second = executor.submit(
                kernel_client._kernel_session_accepts_kwarg, "unsupported"
            )
            assert lock_attempted.wait(timeout=10)
        finally:
            release_signature.set()
        assert first.result(timeout=10) is (signature_error is None)
        assert second.result(timeout=10) is False

    signature.assert_called_once_with(Session)


@pytest.mark.parametrize("signature_error", [None, TypeError, ValueError])
def test_kernel_session_signature_refreshes_when_class_changes(
    monkeypatch, signature_error
):
    class OriginalSession:
        def __init__(self, *, driver_name=None, **kwargs):
            pass

    class ReplacementSession:
        def __init__(self, *, max_connections=None):
            pass

    inspect_signature = kernel_client.inspect.signature

    def inspect_session(session_type):
        if session_type is OriginalSession and signature_error is not None:
            raise signature_error("no signature found for builtin type")
        return inspect_signature(session_type)

    signature = MagicMock(side_effect=inspect_session)
    monkeypatch.setattr(kernel_client.inspect, "signature", signature)
    monkeypatch.setattr(kernel_client._kernel, "Session", OriginalSession)

    assert kernel_client._kernel_session_accepts_kwarg("driver_name") is (
        signature_error is None
    )
    assert kernel_client._kernel_session_accepts_kwarg("arbitrary_option") is (
        signature_error is None
    )
    signature.assert_called_once_with(OriginalSession)

    monkeypatch.setattr(kernel_client._kernel, "Session", ReplacementSession)

    assert kernel_client._kernel_session_accepts_kwarg("max_connections") is True
    assert kernel_client._kernel_session_accepts_kwarg("driver_name") is False
    assert kernel_client._kernel_session_accepts_kwarg("arbitrary_option") is False
    assert signature.call_count == 2
    signature.assert_called_with(ReplacementSession)


@pytest.mark.parametrize("signature_error", [TypeError, ValueError])
def test_kernel_session_accepts_kwarg_falls_closed_when_not_introspectable(
    monkeypatch, signature_error
):
    """When ``inspect.signature(_kernel.Session)`` raises (a PyO3 class built
    without ``#[pyo3(signature=...)]`` exposes no ``__text_signature__``, so
    ``inspect.signature`` raises ``ValueError``), the gate must fall
    **closed** and omit every phase-7 kwarg.

    Forwarding a kwarg the installed ``Session`` doesn't declare is a hard
    ``TypeError`` at construction that breaks every ``use_kernel=True``
    connection; omitting one it would have accepted only loses telemetry
    richness. The fixed-signature fake in the sibling test always introspects,
    so this test uses a stand-in whose signature genuinely can't be read to
    cover the real non-introspectable PyO3 binding.
    """

    class NonIntrospectableSession:
        # Mirrors a PyO3 class with no exposed __text_signature__:
        # inspect.signature() raises ValueError on it.
        def __init__(self, *args, **kwargs):  # pragma: no cover - never called
            pass

    signature = MagicMock(
        side_effect=signature_error("no signature found for builtin type")
    )

    monkeypatch.setattr(kernel_client._kernel, "Session", NonIntrospectableSession)
    monkeypatch.setattr(kernel_client.inspect, "signature", signature)

    assert kernel_client._kernel_session_accepts_kwarg("driver_name") is False

    monkeypatch.setattr(
        kernel_client.TelemetryHelper,
        "get_driver_system_configuration",
        lambda: types.SimpleNamespace(
            driver_name="Databricks SQL Python Connector",
            driver_version="1.2.3",
            runtime_name="Python 3.12.0",
            runtime_version="3.12.0",
            runtime_vendor="CPython",
            os_name="Linux",
            os_version="6.1",
            os_arch="x86_64",
            client_app_name=None,
            locale_name="en_US",
            char_set_encoding="utf-8",
        ),
    )
    kwargs = kernel_client._kernel_telemetry_kwargs(
        {"enable_telemetry": True, "telemetry_batch_size": 17}
    )
    assert (
        kwargs == {}
    ), f"expected no phase-7 kwargs when signature unreadable, got {kwargs}"
    signature.assert_called_once_with(NonIntrospectableSession)


def test_execute_command_forwards_parameters_to_bind_param():
    """``execute_command(parameters=[...])`` routes each parameter
    through ``bind_tspark_params`` onto the kernel statement before
    ``execute()`` is called. Replaces the prior ``NotSupportedError``
    rejection now that the kernel-side ``Statement.bind_param`` is
    live (kernel PR #18)."""
    from databricks.sql.thrift_api.TCLIService import ttypes

    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    # Stub the statement chain so we can observe bind_param calls
    # without exercising the full ExecutedStatement → arrow_schema()
    # path (that's covered elsewhere).
    stmt = MagicMock()
    stmt.bind_param = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    p1 = ttypes.TSparkParameter(ordinal=True, name=None, type="INT")
    p1.value = ttypes.TSparkParameterValue(stringValue="42")
    p2 = ttypes.TSparkParameter(ordinal=True, name=None, type="STRING")
    p2.value = ttypes.TSparkParameterValue(stringValue="hello")

    c.execute_command(
        operation="SELECT ?, ?",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[p1, p2],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )

    # bind_param was called once per TSparkParameter, in order, with
    # 1-based ordinals.
    assert stmt.bind_param.call_args_list == [
        ((1, "42", "INT"), {}),
        ((2, "hello", "STRING"), {}),
    ]
    # …and execute fired after binding.
    assert stmt.execute.called


def test_execute_command_forwards_query_tags():
    """Statement-level query_tags are forwarded to the kernel statement
    via set_query_tags (the kernel serialises them into the SEA
    query_tags conf). Previously rejected with NotSupportedError; now
    wired (kernel PR adding Statement.set_query_tags)."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    stmt = MagicMock()
    stmt.set_sql = MagicMock()
    stmt.set_query_tags = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    tags = {"team": "platform", "production": None}
    c.execute_command(
        operation="SELECT 1",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
        query_tags=tags,
    )

    stmt.set_query_tags.assert_called_once_with(tags)
    assert stmt.execute.called


@pytest.mark.parametrize("row_limit", [None, 0, 1, 5])
def test_execute_command_forwards_row_limit(row_limit):
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    stmt = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    c.execute_command(
        operation="SELECT * FROM range(10)",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
        row_limit=row_limit,
    )

    stmt.set_row_limit.assert_called_once_with(row_limit)


@pytest.mark.parametrize("async_op", [False, True])
def test_execute_command_forwards_lz4_compression_before_dispatch(async_op):
    client = _make_client()
    client._kernel_session = MagicMock()
    cursor = MagicMock(arraysize=100, buffer_size_bytes=1024)
    cases = [(True, True), (False, False), (0, False)]
    statements = [MagicMock() for _ in cases]
    client._kernel_session.statement.side_effect = statements

    for stmt, (value, expected) in zip(statements, cases):
        stmt.execute.return_value = MagicMock(
            statement_id="stmt-id",
            arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
        )
        stmt.submit.return_value.statement_id = "stmt-id"
        client.execute_command(
            operation="SELECT 1",
            session_id=MagicMock(),
            max_rows=1,
            max_bytes=1,
            lz4_compression=value,
            cursor=cursor,
            use_cloud_fetch=True,
            parameters=[],
            async_op=async_op,
            enforce_embedded_schema_correctness=False,
        )

        dispatch = call.submit() if async_op else call.execute()
        stmt.set_lz4_compression.assert_called_once_with(expected)
        assert stmt.set_lz4_compression.call_args.args[0] is expected
        assert stmt.method_calls.index(call.set_lz4_compression(expected)) < (
            stmt.method_calls.index(dispatch)
        )


# ---------------------------------------------------------------------------
# Volume operations
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "staging_allowed_local_path, paths",
    [(None, []), ("/data", ["/data"]), (["/a", "/b"], ["/a", "/b"])],
)
def test_open_session_passes_volume_allowed_paths_to_kernel(
    monkeypatch, staging_allowed_local_path, paths
):
    captured = {}

    def fake_session(**kw):
        captured.update(kw)
        sess = MagicMock()
        sess.session_id = "sess-id"
        return sess

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    c = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        staging_allowed_local_path=staging_allowed_local_path,
    )

    c.open_session(session_configuration=None, catalog=None, schema=None)

    assert captured["volume_allowed_paths"] == paths


@pytest.mark.parametrize("async_op", [False, True])
@pytest.mark.parametrize(
    "make_input_stream, input_bytes",
    [
        (lambda: None, None),
        (lambda: io.BytesIO(b"\x00bytes"), b"\x00bytes"),
        (lambda: io.StringIO("text"), b"text"),
    ],
)
def test_execute_command_sets_volume_input_before_dispatch(
    make_input_stream, input_bytes, async_op
):
    client = _make_client()
    client._kernel_session = MagicMock()
    stmt = client._kernel_session.statement.return_value
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    stmt.submit.return_value.statement_id = "stmt-id"

    client.execute_command(
        operation="PUT '__input_stream__' INTO '/Volumes/c/s/v/f'",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=MagicMock(arraysize=100, buffer_size_bytes=1024),
        use_cloud_fetch=True,
        parameters=[],
        async_op=async_op,
        enforce_embedded_schema_correctness=False,
        input_stream=make_input_stream(),
    )

    dispatch = call.submit() if async_op else call.execute()
    if input_bytes is None:
        stmt.set_volume_input.assert_not_called()
    else:
        upload = call.set_volume_input(input_bytes)
        assert stmt.method_calls.index(upload) < stmt.method_calls.index(dispatch)


def _execute_sync(client, operation, cursor=None, input_stream=None):
    return client.execute_command(
        operation=operation,
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor or MagicMock(arraysize=100, buffer_size_bytes=1024),
        use_cloud_fetch=True,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
        input_stream=input_stream,
    )


def test_execute_command_reads_input_stream_only_for_a_stream_put():
    client = _make_client()
    client._kernel_session = MagicMock()
    stmt = client._kernel_session.statement.return_value
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    stream = io.BytesIO(b"bytes")

    _execute_sync(client, "SELECT 1", input_stream=stream)

    stmt.set_volume_input.assert_not_called()
    assert stream.tell() == 0


def test_execute_command_rewinds_input_stream_when_execute_fails():
    client = _make_client()
    client._kernel_session = MagicMock()
    stmt = client._kernel_session.statement.return_value
    stmt.execute.side_effect = RuntimeError("volume not found")
    stream = io.BytesIO(b"xbytes")
    stream.seek(1)

    with pytest.raises(OperationalError):
        _execute_sync(
            client,
            "PUT '__input_stream__' INTO '/Volumes/c/s/v/f'",
            input_stream=stream,
        )

    stmt.set_volume_input.assert_called_once_with(b"bytes")
    assert stream.tell() == 1


# ---------------------------------------------------------------------------
# Sync cancel wiring (cursor.cancel() during a blocking execute())
# ---------------------------------------------------------------------------


def test_cancel_running_cursor_fires_registered_canceller():
    """A canceller registered for a cursor (as execute_command does
    before the blocking call) is fired by cancel_running_cursor, which
    returns True."""
    c = _make_client()
    cursor = MagicMock()
    canceller = MagicMock()
    with c._sync_cancellers_lock:
        c._sync_cancellers[id(cursor)] = canceller

    assert c.cancel_running_cursor(cursor) is True
    canceller.cancel.assert_called_once_with()


def test_cancel_running_cursor_returns_false_when_none_registered():
    """No in-flight sync statement for this cursor -> False so the
    Cursor can emit its 'no executing command' warning."""
    c = _make_client()
    assert c.cancel_running_cursor(MagicMock()) is False


def test_cancel_running_cursor_swallows_cancel_errors():
    """cursor.cancel() is best-effort (PEP-249); a failing canceller
    (e.g. an early cancel before the statement id is observed, or a
    transport hiccup on the cancel RPC) must NOT propagate out of
    cancel(). It's swallowed+logged, and we still return True so the
    Cursor doesn't emit the misleading 'no executing command' warning
    (regression: review #2 on PR #825)."""
    c = _make_client()
    cursor = MagicMock()
    canceller = MagicMock()
    canceller.cancel.side_effect = RuntimeError("cancel RPC failed")
    with c._sync_cancellers_lock:
        c._sync_cancellers[id(cursor)] = canceller

    # Does not raise, returns True (a canceller was present + attempted).
    assert c.cancel_running_cursor(cursor) is True
    canceller.cancel.assert_called_once_with()


def test_execute_command_registers_and_clears_sync_canceller():
    """The sync execute() path registers a StatementCanceller keyed by
    the cursor before blocking, and clears it in the finally — so a
    concurrent cancel can reach it mid-flight, and it doesn't leak."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    canceller = MagicMock()
    stmt = MagicMock()
    stmt.canceller.return_value = canceller
    seen_during_execute = {}

    def fake_execute():
        # The canceller is registered *during* the blocking execute.
        with c._sync_cancellers_lock:
            seen_during_execute["registered"] = (
                c._sync_cancellers.get(id(cursor)) is canceller
            )
        return MagicMock(
            statement_id="stmt-id",
            arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
        )

    stmt.execute.side_effect = fake_execute
    c._kernel_session.statement.return_value = stmt

    c.execute_command(
        operation="SELECT 1",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )

    assert seen_during_execute["registered"] is True
    # Cleared after execute returns — no leak.
    with c._sync_cancellers_lock:
        assert id(cursor) not in c._sync_cancellers


def test_sync_execute_does_not_close_statement_on_success():
    """On a successful sync execute(), the connector must NOT close the
    parent kernel Statement — the kernel now auto-closes the server
    statement when the result stream drains (with the executed handle's
    Drop as backstop). A premature close() here broke lazy CloudFetch
    chunk-link fetches for large paginated-link results."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    stmt = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    c.execute_command(
        operation="SELECT 1",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )

    # The kernel owns the statement lifecycle post-execute; connector
    # leaves it alone (kernel auto-close-on-drain + Drop backstop).
    stmt.close.assert_not_called()


def test_sync_execute_closes_statement_on_failure():
    """On the error path (execute raised, no executed handle / result
    set produced), the connector still closes the parent Statement so
    it isn't leaked."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    stmt = MagicMock()
    stmt.execute.side_effect = RuntimeError("boom")
    c._kernel_session.statement.return_value = stmt

    with pytest.raises(Exception):
        c.execute_command(
            operation="SELECT 1",
            session_id=MagicMock(),
            max_rows=1,
            max_bytes=1,
            lz4_compression=False,
            cursor=cursor,
            use_cloud_fetch=False,
            parameters=[],
            async_op=False,
            enforce_embedded_schema_correctness=False,
        )

    stmt.close.assert_called_once_with()


def test_get_columns_accepts_none_catalog():
    """The kernel's `list_columns` honours `catalog=None` by issuing
    `SHOW COLUMNS IN ALL CATALOGS` server-side. The connector should
    pass `None` through rather than rejecting it, matching the Thrift
    backend's `getColumns(null, …)` behaviour."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.connection = MagicMock()
    # `list_columns` returns a stream the result-set wrapper will try
    # to call `arrow_schema()` on; give it a minimal fake.
    fake_stream = MagicMock()
    fake_stream.arrow_schema.return_value = MagicMock(__iter__=lambda self: iter([]))
    c._kernel_session.metadata.return_value.list_columns.return_value = fake_stream

    c.get_columns(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name=None,
    )
    # `list_columns` should be called with catalog=None, not rejected.
    c._kernel_session.metadata.return_value.list_columns.assert_called_once_with(
        catalog=None,
        schema_pattern=None,
        table_pattern=None,
        column_pattern=None,
    )


# ---------------------------------------------------------------------------
# Async handle bookkeeping
# ---------------------------------------------------------------------------


def test_cancel_command_tolerant_when_handle_missing():
    """``cancel_command`` is documented to be a no-op when there's
    no tracked async handle (matches Thrift's tolerance)."""
    c = _make_client()
    fake_command_id = CommandId.from_sea_statement_id("not-tracked")
    c.cancel_command(fake_command_id)  # must not raise


def test_close_command_tolerant_when_handle_missing():
    c = _make_client()
    fake_command_id = CommandId.from_sea_statement_id("not-tracked")
    c.close_command(fake_command_id)  # must not raise


def _attach_returns(c, *, status=None, status_error=None, await_result=None):
    """Wire ``_kernel_session.attach_async_statement`` to return a fake
    handle. ``status`` is a ``(state, failure)`` tuple for ``handle.status()``;
    ``status_error`` makes ``attach`` itself raise (e.g. NotFound);
    ``await_result`` sets ``handle.await_result()`` return value."""
    c._kernel_session = MagicMock()
    if status_error is not None:
        c._kernel_session.attach_async_statement.side_effect = status_error
        return None
    handle = MagicMock()
    if status is not None:
        handle.status.return_value = status
    if await_result is not None:
        handle.await_result.return_value = await_result
    c._kernel_session.attach_async_statement.return_value = handle
    return handle


def test_get_query_state_returns_succeeded_when_server_404s():
    """An id the server doesn't recognise (sync command whose id was
    never a standalone server statement, or an async command closed and
    aged out of the result TTL) surfaces as a NotFound KernelError from
    ``attach``; the client maps that to SUCCEEDED so the cursor's
    polling loop terminates cleanly."""
    c = _make_client()
    _attach_returns(c, status_error=_FakeKernelError(code="NotFound"))
    cid = CommandId.from_sea_statement_id("sync-only")
    assert c.get_query_state(cid) == CommandState.SUCCEEDED


@pytest.mark.parametrize("read_result", [False, True], ids=["status", "result"])
def test_independent_async_read_requires_reader_api(read_result):
    c = _make_client()
    c._kernel_session = MagicMock()
    owner = MagicMock(spec=["status", "await_result"])
    cid = CommandId.from_sea_statement_id("tracked-async")
    c._async_handles[cid.guid] = owner
    c._async_result_stream_started.add(cid.guid)

    with pytest.raises(NotSupportedError, match="newer databricks-sql-kernel"):
        if read_result:
            c.get_execution_result(cid, cursor=MagicMock())
        else:
            c.get_query_state(cid)

    c._kernel_session.attach_async_statement.assert_not_called()
    assert c._async_handles[cid.guid] is owner


def test_get_query_state_returns_closed_from_server():
    """A closed-but-not-yet-GC'd async command: the server still answers
    GetStatementStatus with state=CLOSED (200), which flows through the
    state map to ``CommandState.CLOSED`` — no connector-side
    closed-state bookkeeping."""
    c = _make_client()
    _attach_returns(c, status=("Closed", None))
    cid = CommandId.from_sea_statement_id("closed-async")
    assert c.get_query_state(cid) == CommandState.CLOSED


def test_get_query_state_propagates_non_not_found_error():
    """A transient/other error from ``attach`` (NOT NotFound) must not be
    silently swallowed as a terminal state — it propagates as a mapped
    PEP 249 exception so the caller can retry / surface it."""
    c = _make_client()
    _attach_returns(c, status_error=_FakeKernelError(code="Unavailable"))
    cid = CommandId.from_sea_statement_id("flaky")
    with pytest.raises(DatabaseError):
        c.get_query_state(cid)


def test_get_query_state_uses_retained_owning_handle_before_result_stream():
    """In-process status polling uses the retained submitting handle so
    kernel async statement telemetry stays attached to the original
    ExecuteStatementAsync telemetry object."""
    c = _make_client()
    c._kernel_session = MagicMock()
    handle = MagicMock()
    handle.status.return_value = ("Running", None)
    cid = CommandId.from_sea_statement_id("async-status-owning")
    c._async_handles[cid.guid] = handle

    assert c.get_query_state(cid) == CommandState.RUNNING

    c._kernel_session.attach_async_statement.assert_not_called()
    handle.status.assert_called_once_with()


def test_get_query_state_concurrent_poll_uses_reader():
    """A second concurrent poll of the same async id (while the first
    poll's owning-handle status() is in flight, before result streaming
    is claimed) derives a reader rather than racing status()
    on the shared owning handle. The owning-handle reservation is
    released once the first poll returns, so a later serial poll takes
    the owning-handle path again."""
    c = _make_client()
    c._kernel_session = MagicMock()
    owning_handle = MagicMock()
    reader = MagicMock()
    reader.status.return_value = ("Running", None)
    owning_handle.reader.return_value = reader
    cid = CommandId.from_sea_statement_id("async-status-concurrent")
    c._async_handles[cid.guid] = owning_handle

    # Simulate the first poll being mid-flight: its reservation is set.
    reentrant_state = {}

    def owning_status():
        # A concurrent poll arriving while this one holds the reservation
        # must not touch the owning handle.
        reentrant_state["state"] = c.get_query_state(cid)
        assert cid.guid in c._async_status_in_flight
        return ("Running", None)

    owning_handle.status.side_effect = owning_status

    assert c.get_query_state(cid) == CommandState.RUNNING
    # The re-entrant (concurrent) poll uses a reader derived from the owner.
    assert reentrant_state["state"] == CommandState.RUNNING
    owning_handle.reader.assert_called_once_with()
    c._kernel_session.attach_async_statement.assert_not_called()
    owning_handle.status.assert_called_once_with()
    # Reservation released after the first poll returns.
    assert cid.guid not in c._async_status_in_flight


def test_get_query_state_uses_reader_after_result_stream_started():
    """Once get_execution_result has claimed the owning handle for result
    streaming, status polling derives a reader."""
    c = _make_client()
    c._kernel_session = MagicMock()
    owning_handle = MagicMock()
    reader = MagicMock()
    reader.status.return_value = ("Succeeded", None)
    owning_handle.reader.return_value = reader
    cid = CommandId.from_sea_statement_id("async-status-attached")
    c._async_handles[cid.guid] = owning_handle
    c._async_result_stream_started.add(cid.guid)

    assert c.get_query_state(cid) == CommandState.SUCCEEDED

    owning_handle.status.assert_not_called()
    owning_handle.reader.assert_called_once_with()
    c._kernel_session.attach_async_statement.assert_not_called()
    reader.status.assert_called_once_with()


@pytest.mark.parametrize("count", [7, 0, None])
def test_get_execution_result_uses_retained_owning_handle_first(count):
    """The first in-process result fetch uses the retained submitting
    handle so the kernel finalizes the original async statement telemetry."""
    c = _make_client()
    c._kernel_session = MagicMock()
    fake_stream = MagicMock()
    fake_stream.arrow_schema.return_value = pa.schema([("n", pa.int64())])
    handle = MagicMock()
    del handle.num_modified_rows

    def await_result():
        handle.num_modified_rows = count
        return fake_stream

    handle.await_result.side_effect = await_result
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.row_limit = 5
    cid = CommandId.from_sea_statement_id("async-1")
    c._async_handles[cid.guid] = handle

    rs = c.get_execution_result(cid, cursor=cursor)

    assert rs is not None
    assert rs.num_modified_rows == count
    fake_stream.fetch_next_batch.assert_not_called()
    c._kernel_session.attach_async_statement.assert_not_called()
    handle.await_result.assert_called_once_with()
    assert cid.guid in c._async_result_stream_started


def test_get_execution_result_attaches_by_id_when_no_retained_handle():
    """Fallback by statement id keeps cross-process / fresh-cursor
    result retrieval working when this connector lacks the owning handle."""
    c = _make_client()
    fake_stream = MagicMock()
    fake_stream.arrow_schema.return_value = pa.schema([("n", pa.int64())])
    handle = _attach_returns(c, await_result=fake_stream)
    handle.num_modified_rows = 7
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cid = CommandId.from_sea_statement_id("async-1")

    rs = c.get_execution_result(cid, cursor=cursor)

    assert rs is not None
    assert rs.num_modified_rows == 7
    c._kernel_session.attach_async_statement.assert_called_once_with("async-1")
    handle.await_result.assert_called_once_with()


def test_get_execution_result_owning_handle_failure_can_retry_owning_handle():
    """If the owning handle's await fails before producing a result
    stream, clear the claimed marker so a retry can still use the
    telemetry-bearing owning handle."""
    c = _make_client()
    c._kernel_session = MagicMock()
    handle = MagicMock()
    handle.await_result.side_effect = _FakeKernelError(code="Unavailable")
    cid = CommandId.from_sea_statement_id("async-retry-owning")
    c._async_handles[cid.guid] = handle

    with pytest.raises(OperationalError):
        c.get_execution_result(cid, cursor=MagicMock())

    assert cid.guid not in c._async_result_stream_started
    c._kernel_session.attach_async_statement.assert_not_called()


def test_get_execution_result_construction_failure_retains_marker_and_uses_reader():
    """If the owning handle's ``await_result()`` succeeds but result-set
    construction then raises, the ``_async_result_stream_started`` marker
    is deliberately left set (the owning stream may be partially
    consumed, so re-awaiting it is unsafe). A subsequent call must route
    through the derived reader fallback rather than re-awaiting the owning
    handle."""
    c = _make_client()
    c._kernel_session = MagicMock()
    owning_stream = MagicMock()
    # ``KernelResultSet.__init__`` calls ``arrow_schema()``; make that
    # raise so ``_make_result_set`` fails after a successful await.
    owning_stream.arrow_schema.side_effect = _FakeKernelError(code="Internal")
    owning_handle = MagicMock()
    owning_handle.await_result.return_value = owning_stream
    cid = CommandId.from_sea_statement_id("async-construct-fail")
    c._async_handles[cid.guid] = owning_handle

    with pytest.raises(DatabaseError):
        c.get_execution_result(cid, cursor=MagicMock())

    # Marker stays set even though construction failed.
    assert cid.guid in c._async_result_stream_started
    owning_handle.await_result.assert_called_once_with()
    c._kernel_session.attach_async_statement.assert_not_called()

    # A retry derives a reader (fresh stream) instead of re-awaiting
    # the partially-consumed owning handle.
    retry_stream = MagicMock()
    retry_stream.arrow_schema.return_value = pa.schema([("n", pa.int64())])
    reader = MagicMock()
    reader.await_result.return_value = retry_stream
    reader.num_modified_rows = 0
    owning_handle.reader.return_value = reader
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    rs = c.get_execution_result(cid, cursor=cursor)

    assert rs is not None
    assert rs.num_modified_rows == 0
    owning_handle.reader.assert_called_once_with()
    c._kernel_session.attach_async_statement.assert_not_called()
    reader.await_result.assert_called_once_with()
    # The owning handle was not re-awaited on the retry.
    owning_handle.await_result.assert_called_once_with()


def test_get_execution_result_maps_not_found_to_programming_error():
    """An unknown / aged-out id surfaces the kernel's NotFound as a
    mapped PEP 249 exception rather than a raw error."""
    c = _make_client()
    _attach_returns(c, status_error=_FakeKernelError(code="NotFound"))
    cid = CommandId.from_sea_statement_id("gone")
    with pytest.raises(DatabaseError):
        c.get_execution_result(cid, cursor=MagicMock())


def test_cancel_command_reraises_kernel_error():
    c = _make_client()
    fake_handle = MagicMock()
    fake_handle.cancel.side_effect = _FakeKernelError(code="Unavailable")
    cid = CommandId.from_sea_statement_id("abc")
    c._async_handles[cid.guid] = fake_handle
    with pytest.raises(OperationalError):
        c.cancel_command(cid)


def test_close_command_reraises_kernel_error():
    c = _make_client()
    fake_handle = MagicMock()
    fake_handle.close.side_effect = _FakeKernelError(code="Internal")
    cid = CommandId.from_sea_statement_id("abc")
    c._async_handles[cid.guid] = fake_handle
    with pytest.raises(DatabaseError):
        c.close_command(cid)
    # The handle is popped before the kernel call, so a subsequent
    # close_command is tolerantly a no-op.
    c.close_command(cid)


def test_get_query_state_raises_on_failed_state_with_failure():
    c = _make_client()
    _attach_returns(
        c, status=("Failed", _FakeKernelError(code="SqlError", message="bad"))
    )
    cid = CommandId.from_sea_statement_id("abc")
    with pytest.raises(DatabaseError, match="bad"):
        c.get_query_state(cid)


def test_get_query_state_handles_non_baseexception_failure():
    """If the kernel's status() ever returns a ``failure`` that isn't
    a real ``KernelError`` (struct, dict, custom type — kernel API
    drift), ``get_query_state`` must still surface a mapped PEP 249
    exception. The naive ``raise ... from failure`` would raise
    ``TypeError: exception causes must derive from BaseException``;
    the wrap helper deals with it."""
    c = _make_client()
    # ``failure`` is a plain dict (not BaseException) — simulates a
    # kernel binding that exposes the failure as a structured value.
    _attach_returns(c, status=("Failed", {"code": "Internal", "msg": "weird"}))
    cid = CommandId.from_sea_statement_id("xyz")
    # Must surface as a PEP 249 exception (OperationalError via the
    # wrap helper's fallback path), not TypeError.
    with pytest.raises(OperationalError):
        c.get_query_state(cid)


def test_get_query_state_returns_state_when_no_failure():
    c = _make_client()
    _attach_returns(c, status=("Running", None))
    cid = CommandId.from_sea_statement_id("abc")
    assert c.get_query_state(cid) == CommandState.RUNNING


# ---------------------------------------------------------------------------
# Misc
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "threads, override",
    [
        (1, None),
        (4, None),
        (10, None),
        (1000, None),
        (10**100, None),
        (4, "cloudfetch_max_chunks_in_memory"),
        (4, "CLOUDFETCH_MAX_CHUNKS_IN_MEMORY"),
    ],
)
def test_max_download_threads_configures_kernel(monkeypatch, threads, override):
    captured = {}

    def fake_session(**options):
        captured.update(options)
        return MagicMock(session_id="sess-id")

    monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
    client = kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
        max_download_threads=threads,
    )
    configuration = {"TIMEZONE": "UTC"}
    if override:
        configuration[override] = "2"
    original = dict(configuration)
    client.open_session(configuration, catalog=None, schema=None)
    expected = (
        original
        if override
        else {**original, "cloudfetch_max_chunks_in_memory": str(min(threads, 256))}
    )
    assert captured["session_conf"] == expected
    assert configuration == original
    assert client.max_download_threads == threads


@pytest.mark.parametrize("threads", [0, -1, None, "4", 1.5, True])
def test_max_download_threads_rejects_invalid_values(threads):
    with pytest.raises(
        ValueError, match="max_download_threads must be a positive integer"
    ):
        kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            max_download_threads=threads,
        )


def test_synthetic_command_id_is_uuid_shaped():
    """Synthetic metadata command IDs are plain hex UUIDs (no
    ``metadata-`` prefix) so anything reading ``cursor.query_id``
    downstream sees a parseable shape."""
    c = _make_client()
    cid = c._synthetic_command_id()
    # 32-char lowercase hex
    assert len(cid.guid) == 32
    int(cid.guid, 16)  # raises if non-hex


def test_close_session_clears_async_handles_even_if_close_fails():
    """Per-handle close errors are logged but don't prevent the
    rest of the close-session sweep from completing, and the dict
    is cleared either way."""
    c = _make_client()
    good = MagicMock()
    bad = MagicMock()
    bad.close.side_effect = _FakeKernelError(code="Unavailable")
    c._async_handles["a"] = good
    c._async_handles["b"] = bad
    c._kernel_session = MagicMock()
    c.close_session(MagicMock())
    assert c._async_handles == {}
    assert good.close.called
    assert bad.close.called


def test_close_session_closes_and_drops_swept_handles():
    """Close-session closes every tracked async handle (firing its
    server-side CloseStatement) and drops it from the keep-alive map.
    There is no connector-side closed-state bookkeeping — a subsequent
    ``get_query_state`` re-attaches by id and reads CLOSED from the
    server."""
    c = _make_client()
    handle = MagicMock()
    cid = CommandId.from_sea_statement_id("xyz")
    c._async_handles[cid.guid] = handle
    c._kernel_session = MagicMock()
    c.close_session(MagicMock())
    assert handle.close.called
    assert c._async_handles == {}


# ---------------------------------------------------------------------------
# CLOSED command-state comes from the server (re-attach by id)
# ---------------------------------------------------------------------------


def test_get_query_state_returns_closed_after_close_command():
    """After ``close_command`` fires the server-side CloseStatement, a
    subsequent ``get_query_state`` re-attaches by id and the server
    reports CLOSED (200 state=CLOSED until the result TTL elapses). No
    connector-side closed-state tracking — the server is the source of
    truth."""
    c = _make_client()
    c._kernel_session = MagicMock()
    handle = MagicMock()
    cid = CommandId.from_sea_statement_id("async-1")
    c._async_handles[cid.guid] = handle
    c.close_command(cid)
    assert handle.close.called

    # Re-attach now reports CLOSED from the server.
    attached = MagicMock()
    attached.status.return_value = ("Closed", None)
    c._kernel_session.attach_async_statement.return_value = attached
    assert c.get_query_state(cid) == CommandState.CLOSED


# ---------------------------------------------------------------------------
# PyO3 native exceptions (M2) — non-KernelError wrapping
# ---------------------------------------------------------------------------


def test_pyo3_native_exception_wrapped_as_operational_error():
    """A PyO3 boundary error that is *not* a ``KernelError`` (e.g.
    ``TypeError`` from argument conversion) must surface as a PEP
    249 exception, not propagate raw to connector callers."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    # Statement chain succeeds, but ``execute`` raises a raw
    # ``TypeError`` (simulating PyO3 argument-conversion failure).
    stmt = MagicMock()
    stmt.execute.side_effect = TypeError("argument 'foo' must be str, not int")
    c._kernel_session.statement.return_value = stmt
    with pytest.raises(
        OperationalError, match="Unexpected error from databricks_sql_kernel"
    ):
        c.execute_command(
            operation="SELECT 1",
            session_id=MagicMock(),
            max_rows=1,
            max_bytes=1,
            lz4_compression=False,
            cursor=cursor,
            use_cloud_fetch=False,
            parameters=[],
            async_op=False,
            enforce_embedded_schema_correctness=False,
        )


def test_pyo3_native_exception_wrapped_for_metadata_calls():
    """Same wrapping for every metadata method."""
    c = _make_client()
    c._kernel_session = MagicMock()
    md = c._kernel_session.metadata.return_value
    md.list_catalogs.side_effect = ValueError("bad PyO3 arg")
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    with pytest.raises(OperationalError):
        c.get_catalogs(session_id=MagicMock(), max_rows=1, max_bytes=1, cursor=cursor)


# ---------------------------------------------------------------------------
# Schema-on-construct race (M3) — KernelError during arrow_schema()
# ---------------------------------------------------------------------------


def test_kernel_error_during_result_set_construction_is_mapped():
    """``KernelResultSet.__init__`` calls
    ``kernel_handle.arrow_schema()`` which can itself raise a
    ``KernelError``. The connector must catch that and surface a
    mapped PEP 249 exception, not let the raw ``KernelError``
    escape."""
    c = _make_client()
    c._kernel_session = MagicMock()
    md = c._kernel_session.metadata.return_value
    bad_stream = MagicMock()
    bad_stream.arrow_schema.side_effect = _FakeKernelError(
        code="SqlError", message="schema unavailable"
    )
    md.list_catalogs.return_value = bad_stream
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    with pytest.raises(DatabaseError, match="schema unavailable"):
        c.get_catalogs(session_id=MagicMock(), max_rows=1, max_bytes=1, cursor=cursor)


# ---------------------------------------------------------------------------
# get_execution_result uses the owning handle once, then derived readers
# ---------------------------------------------------------------------------


def test_get_execution_result_is_re_callable():
    """The first result fetch uses the owning handle for telemetry; a
    second fetch for the same async command derives a reader so
    Thrift-parity re-fetch still works."""
    c = _make_client()
    c._kernel_session = MagicMock()
    fake_stream = MagicMock()
    fake_stream.arrow_schema.return_value = pa.schema([("n", pa.int64())])
    owning_handle = MagicMock()
    owning_handle.await_result.return_value = fake_stream
    reader = MagicMock()
    reader.await_result.return_value = fake_stream
    owning_handle.reader.return_value = reader
    cid = CommandId.from_sea_statement_id("async-recall-twice")
    c._async_handles[cid.guid] = owning_handle
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    rs1 = c.get_execution_result(cid, cursor=cursor)
    rs2 = c.get_execution_result(cid, cursor=cursor)

    assert rs1 is not None and rs2 is not None
    owning_handle.await_result.assert_called_once_with()
    owning_handle.reader.assert_called_once_with()
    c._kernel_session.attach_async_statement.assert_not_called()
    reader.await_result.assert_called_once_with()


# ---------------------------------------------------------------------------
# get_tables — table_types is filtered kernel-side (no connector drain)
# ---------------------------------------------------------------------------


def _make_tables_stream() -> MagicMock:
    """Build a fake stream that mimics the kernel's ``list_tables``
    output shape. The kernel applies the ``table_types`` filter
    itself, so the connector now forwards ``table_types`` and returns
    this stream unchanged — these tests mock the kernel filter away
    and only assert the forwarded args + pass-through behaviour."""
    schema = pa.schema(
        [
            ("TABLE_CAT", pa.string()),
            ("TABLE_SCHEM", pa.string()),
            ("TABLE_NAME", pa.string()),
            ("EXTRA_1", pa.string()),
            ("EXTRA_2", pa.string()),
            ("TABLE_TYPE", pa.string()),
        ]
    )
    table = pa.table(
        {
            "TABLE_CAT": ["main", "main", "main"],
            "TABLE_SCHEM": ["s", "s", "s"],
            "TABLE_NAME": ["t1", "t2", "v1"],
            "EXTRA_1": ["", "", ""],
            "EXTRA_2": ["", "", ""],
            "TABLE_TYPE": ["TABLE", "TABLE", "VIEW"],
        },
        schema=schema,
    )
    batches = table.to_batches()
    stream = MagicMock()
    stream.arrow_schema.return_value = schema
    # First call returns the batch; second returns None (exhausted).
    stream.fetch_next_batch.side_effect = batches + [None]
    return stream


def test_get_tables_forwards_table_types_to_kernel():
    """``table_types`` is forwarded verbatim to the kernel's
    ``list_tables`` (which filters case-sensitively) — the
    connector no longer drains + refilters client-side. The stream
    flows back through the normal ``KernelResultSet`` path unchanged."""
    c = _make_client()
    c._kernel_session = MagicMock()
    list_tables = c._kernel_session.metadata.return_value.list_tables
    list_tables.return_value = _make_tables_stream()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    rs = c.get_tables(
        session_id=MagicMock(),
        max_rows=10,
        max_bytes=1,
        cursor=cursor,
        table_types=["view"],
    )

    list_tables.assert_called_once_with(
        catalog=None,
        schema_pattern=None,
        table_pattern=None,
        table_types=["view"],
    )
    # Stream is returned as-is — no connector-side row filtering. The
    # mock kernel doesn't filter, so all three rows pass through.
    table = rs.fetchall_arrow()
    assert table.num_rows == 3


def test_get_tables_without_table_types_passes_none():
    """No filter → ``table_types=None`` forwarded; stream flows
    through unchanged via the normal ``KernelResultSet`` path."""
    c = _make_client()
    c._kernel_session = MagicMock()
    list_tables = c._kernel_session.metadata.return_value.list_tables
    list_tables.return_value = _make_tables_stream()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    rs = c.get_tables(
        session_id=MagicMock(),
        max_rows=10,
        max_bytes=1,
        cursor=cursor,
        table_types=None,
    )

    list_tables.assert_called_once_with(
        catalog=None,
        schema_pattern=None,
        table_pattern=None,
        table_types=None,
    )
    table = rs.fetchall_arrow()
    assert table.num_rows == 3


# ---------------------------------------------------------------------------
# Cursor-state tracking (T7) — active_command_id consistency
# ---------------------------------------------------------------------------


def _stream_with_schema() -> MagicMock:
    """A minimal fake kernel handle whose ``arrow_schema()`` returns a
    real schema so ``KernelResultSet.__init__`` succeeds."""
    stream = MagicMock()
    stream.arrow_schema.return_value = pa.schema([("x", pa.int64())])
    return stream


def test_metadata_call_sets_active_command_id():
    """Metadata methods mint a synthetic command id and must publish
    it on the cursor (Thrift sets ``active_command_id`` unconditionally
    in ``_handle_execute_response``). Without this, ``cursor.query_id``
    would stay pinned to a prior query after a metadata browse."""
    c = _make_client()
    c._kernel_session = MagicMock()
    c._kernel_session.metadata.return_value.list_catalogs.return_value = (
        _stream_with_schema()
    )
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.active_command_id = None

    c.get_catalogs(session_id=MagicMock(), max_rows=1, max_bytes=1, cursor=cursor)

    assert cursor.active_command_id is not None
    # The synthetic id is a UUID-shaped guid the cursor can attribute
    # logs to (rather than a stale prior-query id).
    assert cursor.active_command_id.guid


def test_sync_execute_sets_active_command_id():
    """A successful sync execute publishes the server statement id on
    the cursor."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.active_command_id = None

    stmt = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-abc",
        num_modified_rows=None,
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    c.execute_command(
        operation="SELECT 1",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )

    assert cursor.active_command_id is not None
    assert cursor.active_command_id.guid == "stmt-abc"


def test_failed_sync_execute_sets_active_command_id_from_canceller():
    """When execute() fails *after* the server assigned a statement id,
    the canceller's inflight slot holds that id. The connector reads it
    and publishes ``active_command_id`` before re-raising, so the cursor
    can correlate the failed query (telemetry / log lookup)."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.active_command_id = None

    canceller = MagicMock()
    canceller.statement_id.return_value = "failed-stmt-id"
    stmt = MagicMock()
    stmt.canceller.return_value = canceller
    stmt.execute.side_effect = RuntimeError("boom after id assigned")
    c._kernel_session.statement.return_value = stmt

    with pytest.raises(Exception):
        c.execute_command(
            operation="SELECT 1",
            session_id=MagicMock(),
            max_rows=1,
            max_bytes=1,
            lz4_compression=False,
            cursor=cursor,
            use_cloud_fetch=False,
            parameters=[],
            async_op=False,
            enforce_embedded_schema_correctness=False,
        )

    assert cursor.active_command_id is not None
    assert cursor.active_command_id.guid == "failed-stmt-id"


def test_failed_sync_execute_leaves_active_command_id_untouched_when_no_id():
    """A pre-id transport failure (canceller has no statement id yet)
    must leave ``active_command_id`` untouched — there's nothing to
    correlate, and clobbering it would lie about cursor state."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    sentinel = object()
    cursor.active_command_id = sentinel

    canceller = MagicMock()
    canceller.statement_id.return_value = None  # no id observed yet
    stmt = MagicMock()
    stmt.canceller.return_value = canceller
    stmt.execute.side_effect = RuntimeError("connect refused")
    c._kernel_session.statement.return_value = stmt

    with pytest.raises(Exception):
        c.execute_command(
            operation="SELECT 1",
            session_id=MagicMock(),
            max_rows=1,
            max_bytes=1,
            lz4_compression=False,
            cursor=cursor,
            use_cloud_fetch=False,
            parameters=[],
            async_op=False,
            enforce_embedded_schema_correctness=False,
        )

    assert cursor.active_command_id is sentinel


def test_sync_execute_forwards_num_modified_rows_to_rowcount():
    """DML reports a real ``cursor.rowcount`` from the kernel's
    ``num_modified_rows`` instead of the hardcoded ``-1``."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.rowcount = -1

    stmt = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="dml-1",
        num_modified_rows=42,
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    c.execute_command(
        operation="INSERT INTO t VALUES (1)",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )

    assert cursor.rowcount == 42


def test_sync_execute_leaves_rowcount_default_when_num_modified_rows_none():
    """SELECT (and warehouses that don't report it) → ``None`` leaves
    ``rowcount`` at its ``-1`` default."""
    c = _make_client()
    c._kernel_session = MagicMock()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024
    cursor.rowcount = -1

    stmt = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="select-1",
        num_modified_rows=None,
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    c._kernel_session.statement.return_value = stmt

    c.execute_command(
        operation="SELECT 1",
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )

    assert cursor.rowcount == -1


# ---------------------------------------------------------------------------
# Metadata filter semantics
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "options",
    [{}, {"escape_catalog_name": False}, {"escape_catalog_name": True}],
    ids=["default", "disabled", "enabled"],
)
@pytest.mark.parametrize(
    "method, filters, kernel_filters",
    [
        ("schemas", {"schema_name": "schema_%"}, {"schema_pattern": "schema_%"}),
        (
            "tables",
            {
                "schema_name": "schema_%",
                "table_name": "table_%",
                "table_types": ["TABLE"],
            },
            {
                "schema_pattern": "schema_%",
                "table_pattern": "table_%",
                "table_types": ["TABLE"],
            },
        ),
        (
            "columns",
            {
                "schema_name": "schema_%",
                "table_name": "table_%",
                "column_name": "column_%",
            },
            {
                "schema_pattern": "schema_%",
                "table_pattern": "table_%",
                "column_pattern": "column_%",
            },
        ),
    ],
)
@pytest.mark.parametrize(
    "catalog_name, escaped",
    [
        (None, None),
        ("", ""),
        ("%", "%"),
        ("*", "*"),
        ("simple", "simple"),
        ("my_catalog", r"my\_catalog"),
        ("a_b_c", r"a\_b\_c"),
        (r"my\_catalog", r"my\_catalog"),
        (r"a\_b_c%", r"a\_b\_c%"),
        # Match JDBC: preserve the final \_ pair regardless of backslash parity.
        pytest.param(
            r"my\\_cat_tail",
            r"my\\_cat\_tail",
            id="jdbc-even-backslash-run",
        ),
        pytest.param(
            r"my\\\_cat_tail",
            r"my\\\_cat\_tail",
            id="jdbc-odd-backslash-run",
        ),
    ],
)
def test_metadata_catalog_escaping(
    monkeypatch, options, method, filters, kernel_filters, catalog_name, escaped
):
    from databricks import sql

    kernel_session = MagicMock()
    kernel_session.session_id = "session-id"
    rpc = getattr(kernel_session.metadata.return_value, f"list_{method}")
    rpc.return_value = _stream_with_schema()
    monkeypatch.setattr(
        kernel_client._kernel, "Session", lambda **kwargs: kernel_session
    )

    with sql.connect(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        access_token="test-token",
        use_kernel=True,
        enable_telemetry=False,
        **options,
    ) as connection:
        cursor = connection.cursor()
        assert getattr(cursor, method)(catalog_name=catalog_name, **filters) is cursor

    expected = (
        escaped
        if method == "tables" and options.get("escape_catalog_name", False)
        else catalog_name
    )
    if expected in ("%", "*"):
        expected = None
    rpc.assert_called_once_with(catalog=expected, **kernel_filters)


@pytest.mark.parametrize("catalog_wildcard", ["%", "*"])
def test_get_columns_normalizes_all_catalog_wildcard(catalog_wildcard):
    c = _make_client()
    c._kernel_session = MagicMock()
    list_columns = c._kernel_session.metadata.return_value.list_columns
    list_columns.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_columns(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name=catalog_wildcard,
        schema_name="s",
        table_name="t",
        column_name="c",
    )

    list_columns.assert_called_once_with(
        catalog=None,
        schema_pattern="s",
        table_pattern="t",
        column_pattern="c",
    )


def test_get_schemas_preserves_empty_pattern():
    """An empty pattern is distinct from the absent ``None`` filter."""
    c = _make_client()
    c._kernel_session = MagicMock()
    list_schemas = c._kernel_session.metadata.return_value.list_schemas
    list_schemas.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_schemas(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="main",
        schema_name="",
    )

    list_schemas.assert_called_once_with(catalog="main", schema_pattern="")


def test_get_schemas_preserves_empty_catalog():
    c = _make_client()
    c._kernel_session = MagicMock()
    list_schemas = c._kernel_session.metadata.return_value.list_schemas
    list_schemas.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_schemas(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="",
        schema_name="ignored",
    )

    list_schemas.assert_called_once_with(catalog="", schema_pattern="ignored")


def test_get_tables_preserves_empty_patterns():
    c = _make_client()
    c._kernel_session = MagicMock()
    list_tables = c._kernel_session.metadata.return_value.list_tables
    list_tables.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_tables(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="",
        schema_name="",
        table_name="",
    )

    list_tables.assert_called_once_with(
        catalog="",
        schema_pattern="",
        table_pattern="",
        table_types=None,
    )


def test_get_columns_preserves_empty_patterns():
    c = _make_client()
    c._kernel_session = MagicMock()
    list_columns = c._kernel_session.metadata.return_value.list_columns
    list_columns.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_columns(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="main",
        schema_name="",
        table_name="",
        column_name="",
    )

    list_columns.assert_called_once_with(
        catalog="main",
        schema_pattern="",
        table_pattern="",
        column_pattern="",
    )


def test_get_columns_preserves_empty_catalog():
    c = _make_client()
    c._kernel_session = MagicMock()
    list_columns = c._kernel_session.metadata.return_value.list_columns
    list_columns.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_columns(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="",
        schema_name="ignored",
        table_name="table",
        column_name="column",
    )

    list_columns.assert_called_once_with(
        catalog="",
        schema_pattern="ignored",
        table_pattern="table",
        column_pattern="column",
    )


def test_get_columns_preserves_whitespace_for_kernel_validation():
    c = _make_client()
    c._kernel_session = MagicMock()
    list_columns = c._kernel_session.metadata.return_value.list_columns
    list_columns.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_columns(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="   ",
        schema_name="   ",
        table_name="   ",
        column_name="   ",
    )

    list_columns.assert_called_once_with(
        catalog="   ",
        schema_pattern="   ",
        table_pattern="   ",
        column_pattern="   ",
    )


def test_get_schemas_keeps_wildcard_pattern():
    """A ``%`` schema pattern is a real LIKE wildcard — passed through,
    NOT normalized to None."""
    c = _make_client()
    c._kernel_session = MagicMock()
    list_schemas = c._kernel_session.metadata.return_value.list_schemas
    list_schemas.return_value = _stream_with_schema()
    cursor = MagicMock()
    cursor.arraysize = 100
    cursor.buffer_size_bytes = 1024

    c.get_schemas(
        session_id=MagicMock(),
        max_rows=1,
        max_bytes=1,
        cursor=cursor,
        catalog_name="main",
        schema_name="prod_%",
    )

    list_schemas.assert_called_once_with(catalog="main", schema_pattern="prod_%")


# ---------------------------------------------------------------------------
# TLS translation: SSLOptions -> kernel Session tls_* kwargs.
# ---------------------------------------------------------------------------


class TestKernelTlsKwargs:
    """``_kernel_tls_kwargs`` maps the connector's ``SSLOptions`` onto
    the kernel ``Session`` ``tls_*`` kwargs, reading cert files into
    PEM bytes and inverting the verify→skip booleans."""

    def _ssl_options(self, **overrides):
        from databricks.sql.types import SSLOptions

        return SSLOptions(**overrides)

    def test_default_ssl_options_emit_no_tls_kwargs(self):
        # Stock TLS (verify on, no custom CA) → kernel keeps its secure
        # default, so we emit nothing.
        assert kernel_client._kernel_tls_kwargs(self._ssl_options()) == {}

    def test_none_ssl_options_emit_no_tls_kwargs(self):
        assert kernel_client._kernel_tls_kwargs(None) == {}

    def test_verify_off_maps_to_skip_verify_and_hostname(self):
        # tls_verify=False disables all chain validation, which subsumes
        # hostname verification — so both skip flags are emitted, matching
        # SSLOptions.create_ssl_context (check_hostname=False when
        # tls_verify is False).
        out = kernel_client._kernel_tls_kwargs(self._ssl_options(tls_verify=False))
        assert out == {
            "tls_skip_verify": True,
            "tls_skip_hostname_verify": True,
        }

    def test_hostname_verify_off_maps_to_skip_hostname(self):
        # Only hostname verification off (chain still validated) → just
        # the hostname skip, no tls_skip_verify.
        out = kernel_client._kernel_tls_kwargs(
            self._ssl_options(tls_verify_hostname=False)
        )
        assert out == {"tls_skip_hostname_verify": True}

    def test_custom_ca_file_read_as_bytes(self, tmp_path):
        ca = tmp_path / "ca.pem"
        ca.write_bytes(b"-----BEGIN CERTIFICATE-----\nca\n-----END CERTIFICATE-----\n")
        out = kernel_client._kernel_tls_kwargs(
            self._ssl_options(tls_trusted_ca_file=str(ca))
        )
        assert out["tls_ca_cert"] == ca.read_bytes()

    def test_mtls_cert_and_key_read_as_bytes(self, tmp_path):
        cert = tmp_path / "client.crt"
        key = tmp_path / "client.key"
        cert.write_bytes(b"CERTBYTES")
        key.write_bytes(b"KEYBYTES")
        out = kernel_client._kernel_tls_kwargs(
            self._ssl_options(
                tls_client_cert_file=str(cert),
                tls_client_cert_key_file=str(key),
            )
        )
        assert out["tls_client_cert"] == b"CERTBYTES"
        assert out["tls_client_key"] == b"KEYBYTES"

    def test_mtls_cert_only_falls_back_to_cert_for_key(self, tmp_path):
        # SSLOptions allows a combined cert+key file (key_file None);
        # the kernel needs both, so we reuse the cert file for the key.
        combined = tmp_path / "combined.pem"
        combined.write_bytes(b"COMBINED")
        out = kernel_client._kernel_tls_kwargs(
            self._ssl_options(tls_client_cert_file=str(combined))
        )
        assert out["tls_client_cert"] == b"COMBINED"
        assert out["tls_client_key"] == b"COMBINED"

    def test_mtls_key_without_cert_is_rejected_before_file_access(self):
        with pytest.raises(
            ProgrammingError,
            match="tls_client_cert_key_file.*requires.*tls_client_cert_file",
        ):
            kernel_client._kernel_tls_kwargs(
                self._ssl_options(
                    tls_client_cert_key_file="/path/does/not/need/to/exist.pem"
                )
            )

    @pytest.mark.parametrize(
        "failing_input,empty,expected_option",
        [
            ("certificate", False, "tls_client_cert_file"),
            ("private key", False, "tls_client_cert_key_file"),
            ("certificate", True, "tls_client_cert_file"),
            ("private key", True, "tls_client_cert_key_file"),
        ],
        ids=[
            "missing-certificate",
            "missing-private-key",
            "empty-certificate",
            "empty-private-key",
        ],
    )
    def test_mtls_unreadable_or_empty_file_names_failing_input(
        self, tmp_path, failing_input, empty, expected_option
    ):
        readable_nonempty = tmp_path / "readable-nonempty.pem"
        readable_nonempty.write_bytes(b"NOT-NECESSARILY-VALID-PEM")
        failing_path = tmp_path / ("empty.pem" if empty else "missing.pem")
        if empty:
            failing_path.write_bytes(b"")

        cert_file, key_file = (
            (failing_path, readable_nonempty)
            if failing_input == "certificate"
            else (readable_nonempty, failing_path)
        )

        with pytest.raises(ProgrammingError) as exc_info:
            kernel_client._kernel_tls_kwargs(
                self._ssl_options(
                    tls_client_cert_file=str(cert_file),
                    tls_client_cert_key_file=str(key_file),
                )
            )

        message = str(exc_info.value)
        assert expected_option in message
        assert str(failing_path) in message
        assert ("is empty" in message) is empty

    def test_encrypted_client_key_rejected(self, tmp_path):
        cert = tmp_path / "client.crt"
        cert.write_bytes(b"CERT")
        with pytest.raises(NotSupportedError, match="password-protected"):
            kernel_client._kernel_tls_kwargs(
                self._ssl_options(
                    tls_client_cert_file=str(cert),
                    tls_client_cert_key_password="hunter2",
                )
            )

    def test_missing_ca_file_raises_programming_error(self):
        with pytest.raises(ProgrammingError, match="tls_trusted_ca_file"):
            kernel_client._kernel_tls_kwargs(
                self._ssl_options(tls_trusted_ca_file="/no/such/ca.pem")
            )


# ---------------------------------------------------------------------------
# Secret hygiene: oauth_client_secret must not be retained or leak.
# ---------------------------------------------------------------------------


class TestKernelSecretHygiene:
    """The new ``oauth_client_secret`` M2M kwarg is credential material.
    Verify it's scrubbed after ``open_session`` and never exposed via
    the connector's ``repr`` / ``vars`` or through a mapped exception."""

    _SECRET = "super-secret-m2m-value"

    def _client_with_m2m(self, monkeypatch, captured):
        def fake_session(**kw):
            captured.update(kw)
            sess = MagicMock()
            sess.session_id = "sess-id"
            return sess

        monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
        return kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            auth_options={
                "oauth_client_id": "sp-uuid",
                "oauth_client_secret": self._SECRET,
            },
        )

    def test_secret_forwarded_then_scrubbed_from_auth_options(self, monkeypatch):
        captured = {}
        c = self._client_with_m2m(monkeypatch, captured)
        c.open_session(session_configuration=None, catalog=None, schema=None)

        # Forwarded to the kernel Session as client_secret...
        assert captured.get("client_secret") == self._SECRET
        # ...but not retained on the long-lived connector.
        assert "oauth_client_secret" not in c._auth_options

    def test_secret_absent_from_repr_and_vars_after_open(self, monkeypatch):
        captured = {}
        c = self._client_with_m2m(monkeypatch, captured)
        c.open_session(session_configuration=None, catalog=None, schema=None)

        assert self._SECRET not in repr(c)
        assert self._SECRET not in str(vars(c))

    def test_secret_not_in_mapped_open_session_exception(self, monkeypatch):
        # If the kernel Session constructor raises with the secret in its
        # message/args, the mapped PEP-249 exception must still be raised
        # (we don't assert the kernel scrubs its own error — that's the
        # kernel's job — but we confirm the connector's scrub still runs
        # via the finally block even on the failure path).
        def boom_session(**kw):
            raise RuntimeError("kernel open failed")

        monkeypatch.setattr(kernel_client._kernel, "Session", boom_session)
        c = kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            auth_options={
                "oauth_client_id": "sp-uuid",
                "oauth_client_secret": self._SECRET,
            },
        )
        with pytest.raises(Exception):
            c.open_session(session_configuration=None, catalog=None, schema=None)
        # Scrubbed even though open_session raised (finally block).
        assert "oauth_client_secret" not in c._auth_options


class TestKernelTlsEmptyCaFile:
    def test_empty_ca_file_raises_programming_error(self, tmp_path):
        from databricks.sql.types import SSLOptions

        ca = tmp_path / "empty.pem"
        ca.write_bytes(b"   \n")
        with pytest.raises(ProgrammingError, match="is empty"):
            kernel_client._kernel_tls_kwargs(SSLOptions(tls_trusted_ca_file=str(ca)))


# ---------------------------------------------------------------------------
# Retry translation: connector _retry_* -> kernel Session retry kwargs.
# ---------------------------------------------------------------------------


class TestKernelRetryKwargs:
    """``_kernel_retry_kwargs`` maps the connector's ``_retry_*`` tuning
    onto the kernel ``Session``'s ``retry_*`` kwargs, applying the Thrift
    defaults and bounds, sending float seconds unrounded and the
    attempts count as retries-after-first (count + 1 total attempts)."""

    def test_defaults_send_thrift_policy(self):
        # An untuned kernel connection carries the Thrift defaults —
        # 30 retries after the first attempt, 1s/60s bounds, 900s
        # budget — rather than the kernel's own 5-retry default.
        out = kernel_client._kernel_retry_kwargs({})
        assert out == {
            "retry_min_wait_secs": 1,
            "retry_max_wait_secs": 60,
            "retry_max_attempts": 31,
            "retry_overall_timeout_secs": 900,
        }

    def test_all_options_mapped(self):
        out = kernel_client._kernel_retry_kwargs(
            {
                "retry_delay_min": 2.0,
                "retry_delay_max": 90.0,
                "retry_stop_after_attempts_count": 10,
                "retry_stop_after_attempts_duration": 600.0,
            }
        )
        # Whole-second values are narrowed to ints: published kernel
        # bindings through 1.5.0 declare the delay/duration kwargs as
        # whole-second integers, where a ``2.0`` float dies as TypeError.
        assert out == {
            "retry_min_wait_secs": 2,
            "retry_max_wait_secs": 90,
            "retry_max_attempts": 11,
            "retry_overall_timeout_secs": 600,
        }
        assert isinstance(out["retry_min_wait_secs"], int)
        assert isinstance(out["retry_overall_timeout_secs"], int)

    def test_count_is_retries_after_first(self):
        # Measured Thrift semantics: a count of n allows at most n+1
        # requests (count 2 gave 3 requests on Thrift); the kernel
        # binding takes total attempts, so send count + 1.
        out = kernel_client._kernel_retry_kwargs({"retry_stop_after_attempts_count": 2})
        assert out["retry_max_attempts"] == 3

    def test_float_seconds_keep_precision(self):
        # Fractional seconds keep their precision — a 0.5s min delay
        # must reach the kernel as 0.5, not be rounded up to 1s.
        out = kernel_client._kernel_retry_kwargs(
            {"retry_delay_min": 0.5, "retry_delay_max": 30.0}
        )
        assert out["retry_min_wait_secs"] == 0.5
        assert isinstance(out["retry_min_wait_secs"], float)
        # An integral max is narrowed to int for the whole-second
        # bindings through 1.5.0.
        assert out["retry_max_wait_secs"] == 30
        assert isinstance(out["retry_max_wait_secs"], int)

    def test_out_of_range_values_clamped_with_warning(self, caplog):
        # Same bounds and same warning message as the Thrift backend.
        with caplog.at_level("WARNING", logger="databricks.sql"):
            out = kernel_client._kernel_retry_kwargs(
                {"retry_delay_min": 0.01, "retry_delay_max": 99999.0}
            )
        assert out["retry_min_wait_secs"] == 0.1
        assert out["retry_max_wait_secs"] == 3600
        warnings_seen = [
            r.getMessage() for r in caplog.records if r.levelname == "WARNING"
        ]
        # Exact messages, so the key is named as the caller passed it.
        assert (
            "Override out of policy retry parameter: _retry_delay_min given 0.01, restricted to 0.1"
            in warnings_seen
        )
        assert (
            "Override out of policy retry parameter: _retry_delay_max given 99999.0, restricted to 3600"
            in warnings_seen
        )

    def test_count_clamped_to_thrift_bounds(self, caplog):
        with caplog.at_level("WARNING", logger="databricks.sql"):
            out = kernel_client._kernel_retry_kwargs(
                {"retry_stop_after_attempts_count": 100}
            )
        # Clamped to 60 retries after the first -> 61 total attempts.
        assert out["retry_max_attempts"] == 61
        assert (
            "Override out of policy retry parameter: "
            "_retry_stop_after_attempts_count given 100, restricted to 60"
        ) in [r.getMessage() for r in caplog.records]

    def test_in_range_values_do_not_warn(self, caplog):
        with caplog.at_level("WARNING", logger="databricks.sql"):
            kernel_client._kernel_retry_kwargs(
                {"retry_delay_min": 0.5, "retry_delay_max": 10.0}
            )
        assert not [r for r in caplog.records if r.levelname == "WARNING"]

    def test_min_greater_than_max_raises_value_error(self):
        # Same error as the Thrift backend (_initialize_retry_args).
        with pytest.raises(ValueError, match="retry delay min"):
            kernel_client._kernel_retry_kwargs(
                {"retry_delay_min": 10.0, "retry_delay_max": 5.0}
            )

    def test_dangerous_codes_forwarded(self):
        out = kernel_client._kernel_retry_kwargs({"retry_dangerous_codes": [502, 504]})
        assert out["retry_dangerous_codes"] == [502, 504]

    def test_empty_dangerous_codes_omitted(self):
        out = kernel_client._kernel_retry_kwargs({"retry_dangerous_codes": []})
        assert "retry_dangerous_codes" not in out

    def test_respect_retry_after_header_forwarded(self):
        out = kernel_client._kernel_retry_kwargs(
            {"respect_server_retry_after_header": True}
        )
        assert out["retry_require_retry_after"] is True

    def test_respect_retry_after_header_default_omitted(self):
        out = kernel_client._kernel_retry_kwargs(
            {"respect_server_retry_after_header": False}
        )
        assert "retry_require_retry_after" not in out

    def test_max_redirects_forwarded(self):
        out = kernel_client._kernel_retry_kwargs({"retry_max_redirects": 3})
        assert out["retry_max_redirects"] == 3

    def test_zero_max_redirects_omitted_like_thrift(self):
        # Thrift ignores a falsy _retry_max_redirects (if _max_redirects:).
        out = kernel_client._kernel_retry_kwargs({"retry_max_redirects": 0})
        assert "retry_max_redirects" not in out

    def test_negative_max_redirects_raises_value_error(self):
        # The kernel binding takes an unsigned count; -1 would overflow.
        with pytest.raises(ValueError, match="_retry_max_redirects must be >= 0"):
            kernel_client._kernel_retry_kwargs({"retry_max_redirects": -1})

    def test_retry_delay_default_has_no_mapping(self):
        # _retry_delay_default isn't forwarded by session.py and isn't a
        # recognised key here — it has no kernel equivalent.
        out = kernel_client._kernel_retry_kwargs({"retry_delay_default": 5.0})
        assert "retry_delay_default" not in out
        assert "retry_min_wait_secs" in out  # the rest still maps


class TestFractionalRetrySecsSupport:
    """``_kernel_session_accepts_fractional_retry_secs`` probes the
    installed kernel ``Session`` with a fractional value: a binding that
    takes whole seconds (1.5.0's ``u64``) raises ``TypeError`` at
    argument conversion, while a fractional-capable binding gets past
    conversion (e.g. to the missing-auth check)."""

    def test_whole_second_binding_reports_unsupported(self, monkeypatch):
        def whole_secs_session(**kw):
            for v in kw.values():
                if isinstance(v, float) and not v.is_integer():
                    raise TypeError(
                        "'float' object cannot be interpreted as an integer"
                    )
            raise ValueError("Session requires auth")  # past conversion

        monkeypatch.setattr(kernel_client._kernel, "Session", whole_secs_session)
        assert kernel_client._kernel_session_accepts_fractional_retry_secs() is False

    def test_fractional_capable_binding_reports_supported(self, monkeypatch):
        def float_session(**kw):
            # The float passed conversion; fail later on the missing
            # auth, exactly like the real 1.5.0+ constructor does.
            raise ValueError("Session requires auth")

        monkeypatch.setattr(kernel_client._kernel, "Session", float_session)
        assert kernel_client._kernel_session_accepts_fractional_retry_secs() is True

    def test_cache_follows_session_object(self, monkeypatch):
        monkeypatch.setattr(
            kernel_client._kernel,
            "Session",
            lambda **kw: (_ for _ in ()).throw(ValueError("Session requires auth")),
        )
        assert kernel_client._kernel_session_accepts_fractional_retry_secs() is True
        monkeypatch.setattr(
            kernel_client._kernel,
            "Session",
            lambda **kw: (_ for _ in ()).throw(TypeError("no floats")),
        )
        # A different Session object re-probes rather than reusing True.
        assert kernel_client._kernel_session_accepts_fractional_retry_secs() is False


class TestKernelRetryForwardingToSession:
    """``open_session`` threads the translated retry options through to
    the kernel ``Session`` constructor's ``retry_*`` kwargs."""

    def _open_capturing(self, monkeypatch, retry_options):
        captured = {}

        def fake_session(**kw):
            captured.update(kw)
            sess = MagicMock()
            sess.session_id = "sess-id"
            return sess

        monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
        c = kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            retry_options=retry_options,
        )
        c.open_session(session_configuration=None, catalog=None, schema=None)
        return captured

    def test_new_knobs_reach_kernel_session(self, monkeypatch):
        # AC-1/2/3: the three retry fine-tuning knobs reach the kernel
        # Session as retry_dangerous_codes / retry_require_retry_after /
        # retry_max_redirects.
        captured = self._open_capturing(
            monkeypatch,
            {
                "retry_dangerous_codes": [502],
                "respect_server_retry_after_header": True,
                "retry_max_redirects": 3,
            },
        )
        assert captured["retry_dangerous_codes"] == [502]
        assert captured["retry_require_retry_after"] is True
        assert captured["retry_max_redirects"] == 3

    def test_tuned_values_reach_kernel_session(self, monkeypatch):
        captured = self._open_capturing(
            monkeypatch,
            {
                "retry_delay_min": 0.5,
                "retry_delay_max": 90.0,
                "retry_stop_after_attempts_count": 10,
                "retry_stop_after_attempts_duration": 600.0,
            },
        )
        # AC-4: 0.5 reaches the kernel unrounded; whole-second values
        # are narrowed to ints for the whole-second bindings through
        # 1.5.0.
        assert captured["retry_min_wait_secs"] == 0.5
        assert captured["retry_max_wait_secs"] == 90
        # AC-5: count 10 means 10 retries after the first attempt.
        assert captured["retry_max_attempts"] == 11
        assert captured["retry_overall_timeout_secs"] == 600

    def test_defaults_reach_kernel_session(self, monkeypatch):
        # AC-5: an untuned kernel connection carries the Thrift defaults
        # (30 retries after the first attempt, 1s/60s, 900s).
        captured = self._open_capturing(monkeypatch, {})
        assert captured["retry_min_wait_secs"] == 1
        assert captured["retry_max_wait_secs"] == 60
        assert captured["retry_max_attempts"] == 31
        assert captured["retry_overall_timeout_secs"] == 900

    def test_new_knobs_fail_loudly_on_old_kernel(self, monkeypatch):
        # A kernel wheel that doesn't declare the new retry kwargs must
        # produce a clear error, not a silently dropped setting.
        monkeypatch.setattr(
            kernel_client,
            "_kernel_session_accepts_kwarg",
            lambda name: name
            not in (
                "retry_dangerous_codes",
                "retry_require_retry_after",
                "retry_max_redirects",
            ),
        )
        captured = {}

        def fake_session(**kw):
            captured.update(kw)
            sess = MagicMock()
            sess.session_id = "sess-id"
            return sess

        monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
        c = kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            retry_options={"retry_dangerous_codes": [502]},
        )
        with pytest.raises(
            kernel_client.NotSupportedError, match="_retry_dangerous_codes"
        ):
            c.open_session(session_configuration=None, catalog=None, schema=None)

    def test_fractional_seconds_fail_loudly_on_old_kernel(self, monkeypatch):
        # A whole-second binding (1.5.0's u64 retry kwargs) must produce
        # a clear NotSupportedError for a fractional value, not an
        # opaque kernel TypeError at Session construction.
        monkeypatch.setattr(
            kernel_client,
            "_kernel_session_accepts_fractional_retry_secs",
            lambda: False,
        )
        c = kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            retry_options={"retry_delay_min": 0.5},
        )
        with pytest.raises(
            kernel_client.NotSupportedError, match="retry_min_wait_secs=0.5"
        ):
            c.open_session(session_configuration=None, catalog=None, schema=None)

    def test_whole_second_values_pass_on_old_kernel(self, monkeypatch):
        # Integral values are narrowed to ints, so a whole-second
        # setting still works on a binding that only takes whole
        # seconds — no capability error.
        monkeypatch.setattr(
            kernel_client,
            "_kernel_session_accepts_fractional_retry_secs",
            lambda: False,
        )
        captured = self._open_capturing(
            monkeypatch,
            {"retry_delay_min": 2.0, "retry_stop_after_attempts_duration": 600.0},
        )
        assert captured["retry_min_wait_secs"] == 2
        assert isinstance(captured["retry_min_wait_secs"], int)
        assert captured["retry_overall_timeout_secs"] == 600


class TestKernelHttpHeadersForwarding:
    """http_headers (the connector's caller headers + composed
    User-Agent + SPOG org-id) are forwarded to the kernel Session as the
    ``http_headers`` kwarg. The kernel applies them per request (its own
    Authorization / org-id win; a caller User-Agent is appended to the
    kernel base UA)."""

    def _open_capturing(self, monkeypatch, http_headers):
        captured = {}

        def fake_session(**kw):
            captured.update(kw)
            sess = MagicMock()
            sess.session_id = "sess-id"
            return sess

        monkeypatch.setattr(kernel_client._kernel, "Session", fake_session)
        c = kernel_client.KernelDatabricksClient(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            auth_provider=AccessTokenAuthProvider("dapi-test"),
            ssl_options=None,
            http_headers=http_headers,
        )
        c.open_session(session_configuration=None, catalog=None, schema=None)
        return captured

    def test_http_headers_forwarded_to_kernel_session(self, monkeypatch):
        headers = [
            ("User-Agent", "PyDatabricksSqlConnector/4.0 (myentry)"),
            ("X-Custom", "v1"),
        ]
        captured = self._open_capturing(monkeypatch, headers)
        assert captured.get("http_headers") == [
            ("User-Agent", "PyDatabricksSqlConnector/4.0 (myentry)"),
            ("X-Custom", "v1"),
        ]

    def test_no_http_headers_omits_kwarg(self, monkeypatch):
        # Empty/none headers → the kwarg isn't passed at all (kernel
        # keeps its defaults).
        captured = self._open_capturing(monkeypatch, [])
        assert "http_headers" not in captured

    def test_authorization_and_org_id_dropped_before_forwarding(self, monkeypatch):
        # The connector must NOT forward Authorization / x-databricks-org-id
        # to the kernel — the kernel manages both (and warns per request
        # if it sees them). Double-walls the kernel's own skip.
        headers = [
            ("Authorization", "Bearer should-not-forward"),
            ("X-Databricks-Org-Id", "12345"),
            ("User-Agent", "PyDatabricksSqlConnector/4.0 (e)"),
            ("X-Keep", "yes"),
        ]
        captured = self._open_capturing(monkeypatch, headers)
        fwd = captured.get("http_headers")
        names = {n.lower() for n, _ in fwd}
        assert "authorization" not in names
        assert "x-databricks-org-id" not in names
        # Non-reserved headers (incl. User-Agent) still forwarded.
        assert ("User-Agent", "PyDatabricksSqlConnector/4.0 (e)") in fwd
        assert ("X-Keep", "yes") in fwd

    def test_only_reserved_headers_omits_kwarg(self, monkeypatch):
        # If the only headers are reserved ones, nothing is forwarded
        # and the kwarg is omitted entirely.
        captured = self._open_capturing(
            monkeypatch, [("Authorization", "Bearer x"), ("x-databricks-org-id", "1")]
        )
        assert "http_headers" not in captured
