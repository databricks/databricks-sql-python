"""An HTTP 401/403 from the Thrift endpoint must say so in the RequestError message,
with the server's error text from the response headers (issue #883)."""

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock

import pytest
from thrift.protocol import TBinaryProtocol
from thrift.Thrift import TMessageType
from thrift.transport import TTransport

from databricks.sql.backend.thrift_backend import ThriftDatabricksClient
from databricks.sql.exc import RequestError
from databricks.sql.thrift_api.TCLIService import TCLIService, ttypes
from databricks.sql.types import SSLOptions
from databricks.sql.utils import (
    MAX_AUTH_ERROR_DETAIL_CHARS,
    NoRetryReason,
    RequestErrorInfo,
)

FAKE_TOKEN = "dapi-fake-token-must-not-appear"
REASON = "x-databricks-reason-phrase"


def _open_session_reply():
    """A valid Thrift OpenSession reply."""
    resp = ttypes.TOpenSessionResp(
        status=ttypes.TStatus(statusCode=ttypes.TStatusCode.SUCCESS_STATUS),
        serverProtocolVersion=ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V8,
        sessionHandle=ttypes.TSessionHandle(
            sessionId=ttypes.THandleIdentifier(guid=b"G" * 16, secret=b"S" * 16)
        ),
    )
    buf = TTransport.TMemoryBuffer()
    proto = TBinaryProtocol.TBinaryProtocol(buf)
    proto.writeMessageBegin("OpenSession", TMessageType.REPLY, 0)
    TCLIService.OpenSession_result(success=resp).write(proto)
    proto.writeMessageEnd()
    return buf.getvalue()


class _Server:
    """Local keep-alive HTTP server. Each POST gets the next scripted response
    (status, headers, body); the last one repeats."""

    def __init__(self, *script, keep_alive=True):
        self.script = list(script)
        self.calls = 0
        self.request_headers = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                outer.request_headers.append(dict(self.headers))
                status, headers, body = outer.script[
                    min(outer.calls, len(outer.script) - 1)
                ]
                outer.calls += 1
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                if not keep_alive:
                    self.send_header("Connection", "close")
                    self.close_connection = True
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.stopped = False

    def stop(self):
        if not self.stopped:
            self.stopped = True
            self.httpd.shutdown()
            self.httpd.server_close()
            self.thread.join(timeout=5)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop()

    @property
    def port(self):
        return self.httpd.server_port


def _backend(server, auth_provider=None, **kwargs):
    return ThriftDatabricksClient(
        server_hostname="127.0.0.1",
        port=server.port,
        http_path="/thrift",
        http_headers=[("User-Agent", "unit-test")],
        auth_provider=auth_provider or Mock(),
        ssl_options=SSLOptions(),
        http_client=Mock(),
        _connection_uri="http://127.0.0.1:{}/thrift".format(server.port),
        **kwargs
    )


def _open_session(backend):
    return backend.make_request(backend._client.OpenSession, ttypes.TOpenSessionReq())


def _get_operation_status(backend):
    handle = ttypes.TOperationHandle(
        operationId=ttypes.THandleIdentifier(guid=b"O" * 16, secret=b"s" * 16),
        operationType=ttypes.TOperationType.EXECUTE_STATEMENT,
        hasResultSet=False,
    )
    return backend.make_request(
        backend._client.GetOperationStatus,
        ttypes.TGetOperationStatusReq(operationHandle=handle),
    )


def _error(server, fn=_open_session, **kwargs):
    backend = _backend(server, **kwargs)
    try:
        with pytest.raises(RequestError) as excinfo:
            fn(backend)
        return excinfo.value
    finally:
        backend._transport.close()


class TestAuthFailureMessage:
    def test_401_with_only_a_body_says_authentication_failed(self):
        # The text is in the body only; the driver reads error text from headers.
        with _Server((401, {}, b"Token has expired")) as server:
            error = _error(server)
            assert server.calls == 1  # 401 is still not retried
        assert error.message == (
            "Error during request to server: Authentication failed (HTTP 401)"
        )
        assert error.context["http-code"] == 401
        assert error.context["error-message"] == ""
        assert error.context["no-retry-reason"] == NoRetryReason.NOT_RETRYABLE.value

    def test_403_reason_header_text_is_in_message(self):
        # What the service sends for an invalid token.
        headers = {REASON: "Invalid access token."}
        with _Server((403, headers, b'{"error_code":403,"message":"x"}')) as server:
            error = _error(server)
            assert server.calls == 1
        assert error.message == (
            "Error during request to server: Access denied (HTTP 403): "
            "Invalid access token."
        )
        assert error.context["http-code"] == 403
        # unchanged from before: raw header-derived text
        assert error.context["error-message"] == ": Invalid access token."

    @pytest.mark.parametrize(
        "headers, text",
        [
            ({"x-thriftserver-error-message": "ts says no"}, "ts says no"),
            (
                {
                    "x-databricks-error-or-redirect-message": "dbx says no",
                    REASON: "why",
                },
                "dbx says no: why",
            ),
        ],
    )
    def test_other_error_headers(self, headers, text):
        with _Server((401, headers, b"")) as server:
            error = _error(server)
        assert error.message == (
            "Error during request to server: Authentication failed (HTTP 401): " + text
        )

    def test_long_header_text_is_bounded(self):
        with _Server((401, {REASON: "x" * 5000}, b"")) as server:
            error = _error(server)
        assert "x" * MAX_AUTH_ERROR_DETAIL_CHARS in error.message
        assert "x" * (MAX_AUTH_ERROR_DETAIL_CHARS + 1) not in error.message

    @pytest.mark.parametrize("code", [400, 404])
    def test_other_client_errors_keep_the_old_message(self, code):
        headers = {REASON: "Invalid access token."}
        with _Server((code, headers, b"Token has expired")) as server:
            error = _error(server)
        assert error.message == (
            "Error during request to server: : Invalid access token.. "
        )
        assert error.context["http-code"] == code

    def test_other_client_error_without_text_keeps_the_old_message(self):
        with _Server((404, {}, b"")) as server:
            error = _error(server)
        assert error.message == "Error during request to server. "


class TestResponseHandlingIsUnchanged:
    @pytest.mark.parametrize("status", [401, 403])
    def test_valid_thrift_body_with_auth_status_decodes_as_before(self, status):
        with _Server((status, {}, _open_session_reply())) as server:
            backend = _backend(server)
            try:
                response = _open_session(backend)
            finally:
                backend._transport.close()
        assert response.sessionHandle.sessionId.guid == b"G" * 16

    @pytest.mark.parametrize("status", [401, 403])
    def test_next_request_on_the_same_client_succeeds(self, status):
        with _Server(
            (status, {}, b"x" * 100000), (200, {}, _open_session_reply())
        ) as server:
            backend = _backend(server)
            try:
                with pytest.raises(RequestError):
                    _open_session(backend)
                response = _open_session(backend)
            finally:
                backend._transport.close()
            assert server.calls == 2
        assert response.sessionHandle.sessionId.guid == b"G" * 16


class TestStaleStatusIsNotReused:
    def test_connection_failure_after_a_401_is_not_reported_as_auth_failure(self):
        server = _Server((401, {}, b"Token has expired"), keep_alive=False)
        server.thread.start()
        backend = _backend(
            server, _enable_v3_retries=False, _retry_stop_after_attempts_count=1
        )
        try:
            with pytest.raises(RequestError) as first:
                _open_session(backend)
            assert "Authentication failed (HTTP 401)" in first.value.message
            server.stop()
            with pytest.raises(RequestError) as second:
                _get_operation_status(backend)
        finally:
            backend._transport.close()
            server.stop()
        assert "Authentication failed" not in second.value.message
        assert "Access denied" not in second.value.message

    def test_failure_before_the_request_is_sent_is_not_reported_as_auth_failure(self):
        auth = Mock()
        with _Server((401, {}, b"Token has expired")) as server:
            backend = _backend(server, auth_provider=auth)
            try:
                with pytest.raises(RequestError) as first:
                    _open_session(backend)
                assert "Authentication failed (HTTP 401)" in first.value.message
                auth.add_headers.side_effect = RuntimeError("token refresh failed")
                with pytest.raises(RequestError) as second:
                    _open_session(backend)
            finally:
                backend._transport.close()
        assert "Authentication failed" not in second.value.message
        assert "Access denied" not in second.value.message


class TestTokenIsNotExposed:
    def test_token_is_not_in_message_context_or_debug_logs(self):
        class BearerAuth:
            def add_headers(self, headers):
                headers["Authorization"] = "Bearer " + FAKE_TOKEN

        log_lines = []

        class Capture(logging.Handler):
            def emit(self, record):
                log_lines.append(record.getMessage())

        handler = Capture(level=logging.DEBUG)
        names = ["databricks", "urllib3", "databricks.sql.unsafe"]
        loggers = [logging.getLogger(name) for name in names]
        old_levels = [lg.level for lg in loggers]
        for lg in loggers:
            lg.addHandler(handler)
            lg.setLevel(logging.DEBUG)
        try:
            with _Server((401, {REASON: "Invalid access token."}, b"")) as server:
                error = _error(server, auth_provider=BearerAuth())
                sent = server.request_headers[0]
        finally:
            for lg, level in zip(loggers, old_levels):
                lg.removeHandler(handler)
                lg.setLevel(level)

        # The token really went out on the request, and still stays out of everything else.
        assert sent["Authorization"] == "Bearer " + FAKE_TOKEN
        assert "Authentication failed (HTTP 401)" in error.message
        assert FAKE_TOKEN not in error.message
        assert FAKE_TOKEN not in json.dumps(error.context, default=str)
        assert log_lines
        assert not [line for line in log_lines if FAKE_TOKEN in line]


class TestUserFriendlyErrorMessage:
    @staticmethod
    def _info(auth_http_code, error_message, error=None, http_code=None):
        return RequestErrorInfo(
            error=error,
            error_message=error_message,
            retry_delay=None,
            http_code=http_code,
            method="OpenSession",
            request=None,
            auth_http_code=auth_http_code,
        )

    @pytest.mark.parametrize(
        "auth_http_code, error_message, error, expected",
        [
            # unchanged when this request did not get a 401/403, including old quirks
            (None, "", Exception(), "Error during request to server. "),
            (
                None,
                ": why",
                Exception("boom"),
                "Error during request to server: : why. boom",
            ),
            (
                None,
                "ts says no",
                None,
                "Error during request to server: ts says no. None",
            ),
            (None, None, OSError("reset"), "Error during request to server. reset"),
            (400, "x", Exception(), "Error during request to server: x. "),
            (
                401,
                "Token has expired",
                Exception(),
                "Error during request to server: Authentication failed (HTTP 401): Token has expired",
            ),
            (
                403,
                ": Invalid access token.",
                Exception("detail"),
                "Error during request to server: Access denied (HTTP 403): Invalid access token.. detail",
            ),
            (
                401,
                "line one\n  line two\r\n",
                Exception(),
                "Error during request to server: Authentication failed (HTTP 401): line one line two",
            ),
            (
                403,
                None,
                Exception(),
                "Error during request to server: Access denied (HTTP 403)",
            ),
        ],
    )
    def test_messages(self, auth_http_code, error_message, error, expected):
        info = self._info(auth_http_code, error_message, error)
        message = info.user_friendly_error_message(NoRetryReason.NOT_RETRYABLE, 1, 0.1)
        assert message == expected

    def test_a_stale_http_code_does_not_change_the_message(self):
        info = self._info(None, "", Exception(), http_code=401)
        message = info.user_friendly_error_message(NoRetryReason.NOT_RETRYABLE, 1, 0.1)
        assert message == "Error during request to server. "

    def test_old_six_argument_construction_still_works(self):
        info = RequestErrorInfo(Exception(), "", None, 401, "OpenSession", None)
        assert info.auth_http_code is None
