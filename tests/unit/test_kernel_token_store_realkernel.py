"""U2M ``experimental_oauth_persistence`` through the real kernel.

The connector's token store adapter drives a real ``databricks_sql_kernel``
session against a loopback OIDC server and SQL API. The stored access token
is expired, so the kernel refreshes it without a browser; the refreshed token
must come back through the persistence object.
"""

import base64
import inspect
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

pytest.importorskip("pyarrow")
pytestmark = pytest.mark.realkernel


def _jwt(exp):
    def part(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()

    return f"{part({'alg': 'none'})}.{part({'exp': exp})}.sig"


EXPIRED_ACCESS = _jwt(int(time.time()) - 3600)
FRESH_ACCESS = _jwt(int(time.time()) + 3600)


@pytest.fixture
def kernel():
    # Skips, rather than fails, on a published wheel without token store support,
    # so this file can run in CI before the kernel release that adds it.
    kernel = pytest.importorskip("databricks_sql_kernel")
    assert getattr(
        kernel, "__file__", None
    ), "A fake module is shadowing the native kernel"
    if "token_store" not in inspect.signature(kernel.Session).parameters:
        pytest.skip("installed databricks-sql-kernel has no token store support")
    return kernel


@pytest.fixture
def oidc_server():
    """Discovery, a refresh-grant token endpoint, and SEA session create/delete."""
    state = SimpleNamespace(token_grants=0, auth_headers=[], host="")

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status, body):
            encoded = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self):
            if self.path == "/oidc/.well-known/oauth-authorization-server":
                self._send(
                    200,
                    {
                        "authorization_endpoint": f"{state.host}/oidc/v1/authorize",
                        "token_endpoint": f"{state.host}/oidc/v1/token",
                    },
                )
            else:
                self._send(200, {})

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length).decode()
            if self.path == "/oidc/v1/token":
                if (
                    "grant_type=refresh_token" in body
                    and "refresh_token=old-refresh" in body
                ):
                    state.token_grants += 1
                    self._send(
                        200,
                        {
                            "access_token": FRESH_ACCESS,
                            "token_type": "Bearer",
                            "expires_in": 3600,
                            "refresh_token": "new-refresh",
                        },
                    )
                else:
                    self._send(400, {"error": "invalid_grant"})
            elif self.path.endswith("/sessions"):
                state.auth_headers.append(self.headers.get("Authorization"))
                self._send(200, {"session_id": "00000000-0000-0000-0000-000000000001"})
            else:
                self._send(200, {})

        def do_DELETE(self):
            self._send(200, {})

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    state.host = f"http://127.0.0.1:{server.server_port}"
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()


def test_u2m_refreshes_expired_token_and_saves_it_through_the_connector(
    kernel, oidc_server
):
    from databricks.sql.backend.kernel.client import KernelDatabricksClient
    from databricks.sql.experimental.oauth_persistence import (
        OAuthPersistenceCache,
        OAuthToken,
    )

    from databricks.sql.auth.auth import normalize_host_name

    host = oidc_server.host
    # The connector's key: normalize_host_name of the server_hostname it was given.
    # The kernel is handed the http:// URL, and the store must still use this key.
    key = normalize_host_name("127.0.0.1")
    persistence = OAuthPersistenceCache()
    persistence.persist(key, OAuthToken(EXPIRED_ACCESS, "old-refresh"))

    client = KernelDatabricksClient(
        server_hostname=host,
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=None,
        ssl_options=None,
        auth_options={
            "auth_type": "databricks-oauth",
            "experimental_oauth_persistence": persistence,
            "oauth_persistence_hostname": key,
        },
    )
    session_id = client.open_session(
        session_configuration=None, catalog=None, schema=None
    )
    try:
        assert oidc_server.token_grants == 1, "one refresh-grant request, no browser"
        assert oidc_server.auth_headers == [f"Bearer {FRESH_ACCESS}"]
        saved = persistence.read(key)
        assert saved.access_token == FRESH_ACCESS
        assert saved.refresh_token == "new-refresh"
    finally:
        client.close_session(session_id)
