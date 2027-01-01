from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from urllib3.util import Retry

from databricks.sql.common.http import HttpMethod
from databricks.sql.common.unified_http_client import UnifiedHttpClient
from databricks.sql.exc import RequestError


@pytest.fixture
def http_client():
    context = SimpleNamespace(
        hostname="https://test.example",
        ssl_options=None,
        socket_timeout=5,
        retry_stop_after_attempts_count=3,
        retry_delay_min=0.01,
        retry_delay_max=0.01,
        retry_stop_after_attempts_duration=5.0,
        retry_delay_default=0.01,
        retry_dangerous_codes=[],
        respect_server_retry_after_header=False,
        proxy_auth_method=None,
        pool_connections=2,
        pool_maxsize=2,
        user_agent="test-agent",
    )
    with patch(
        "databricks.sql.common.unified_http_client.detect_and_parse_proxy",
        return_value=(None, None),
    ):
        with UnifiedHttpClient(context) as client:
            yield client


@pytest.mark.parametrize("explicit_default", [False, True])
@pytest.mark.parametrize("elapsed", [2, 10])
def test_concurrent_request_respects_its_own_retry_budget(http_client, explicit_default, elapsed):
    clock = [100.0]
    first_entered = Event()
    release_first = Event()
    attempts = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/slow":
                attempts.append(self.path)
                if len(attempts) == 1:
                    first_entered.set()
                    if not release_first.wait(5):
                        self.send_error(500)
                        return
                    self.send_response(503)
                else:
                    self.send_response(200)
            else:
                self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = "http://127.0.0.1:{}".format(server.server_port)
    try:
        with patch(
            "databricks.sql.auth.retry.time",
            SimpleNamespace(time=lambda: clock[0], sleep=lambda _: None),
        ):
            with ThreadPoolExecutor(max_workers=1) as executor:
                options = {"retries": None} if explicit_default else {}
                pending = executor.submit(
                    http_client.request, HttpMethod.GET, url + "/slow", **options
                )
                try:
                    assert first_entered.wait(5)
                    # Advance the controlled clock while the first response is pending.
                    clock[0] += elapsed
                    assert http_client.request(HttpMethod.GET, url + "/fast").status == 200
                finally:
                    release_first.set()
                if elapsed > 5:
                    with pytest.raises(RequestError, match="max retry duration"):
                        pending.result(timeout=5)
                    assert attempts == ["/slow"]
                else:
                    assert pending.result(timeout=5).status == 200
                    assert attempts == ["/slow", "/slow"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_explicit_retry_override_is_preserved(http_client):
    custom = Retry(total=0)
    response = MagicMock()
    with patch.object(
        http_client._direct_pool_manager, "request", return_value=response
    ) as request:
        http_client.request(HttpMethod.GET, "http://example.test", retries=custom)
        assert request.call_args.kwargs["retries"] is custom
        http_client.request(HttpMethod.GET, "http://example.test", retries=False)
        assert request.call_args.kwargs["retries"] is False


def test_per_request_retry_policy_is_not_shared(http_client):
    response = MagicMock()
    seen = []

    def request(**kwargs):
        retry = kwargs.get("retries", http_client._retry_policy)
        seen.append(retry)
        return response

    with patch.object(http_client._direct_pool_manager, "request", side_effect=request):
        http_client.request(HttpMethod.GET, "http://example.test")
        http_client.request(HttpMethod.GET, "http://example.test")
    assert seen[0] is not seen[1]
    assert all(retry is not http_client._retry_policy for retry in seen)
    assert [retry.total for retry in seen] == [3, 3]
