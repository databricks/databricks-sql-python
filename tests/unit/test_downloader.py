import io
import logging
import random
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch, MagicMock, Mock

import lz4.frame
import pytest
import requests
from urllib3 import HTTPResponse
from urllib3.exceptions import MaxRetryError, NewConnectionError

try:
    import pyarrow
except ImportError:
    pyarrow = None

import databricks.sql.cloudfetch.downloader as downloader
from databricks.sql.auth.common import ClientContext
from databricks.sql.common.unified_http_client import UnifiedHttpClient
from databricks.sql.exc import Error, RequestError
from databricks.sql.thrift_api.TCLIService.ttypes import TSparkArrowResultLink
from databricks.sql.types import SSLOptions


def create_mock_response(**kwargs):
    """Create a mock response object for testing"""
    mock_response = MagicMock()
    for k, v in kwargs.items():
        setattr(mock_response, k, v)
    mock_response.close = Mock()
    return mock_response


class DownloaderTests(unittest.TestCase):
    """
    Unit tests for checking downloader logic.
    """

    def _setup_mock_http_response(self, mock_http_client, status=200, data=b""):
        """Helper method to setup mock HTTP client with response context manager."""
        mock_response = MagicMock()
        mock_response.status = status
        mock_response.data = data
        mock_context_manager = MagicMock()
        mock_context_manager.__enter__.return_value = mock_response
        mock_context_manager.__exit__.return_value = None
        mock_http_client.request_context.return_value = mock_context_manager
        return mock_response

    @patch("time.time", return_value=1000)
    def test_run_link_expired(self, mock_time):
        mock_http_client = MagicMock()
        settings = Mock()
        result_link = Mock()
        # Already expired
        result_link.expiryTime = 999
        d = downloader.ResultSetDownloadHandler(
            settings,
            result_link,
            ssl_options=SSLOptions(),
            chunk_id=0,
            session_id_hex=Mock(),
            statement_id=Mock(),
            http_client=mock_http_client,
        )

        with self.assertRaises(Error) as context:
            d.run()
        self.assertTrue("link has expired" in context.exception.message)

    @patch("time.time", return_value=1000)
    def test_run_link_past_expiry_buffer(self, mock_time):
        mock_http_client = MagicMock()
        settings = Mock(link_expiry_buffer_secs=5)
        result_link = Mock()
        # Within the expiry buffer time
        result_link.expiryTime = 1004
        d = downloader.ResultSetDownloadHandler(
            settings,
            result_link,
            ssl_options=SSLOptions(),
            chunk_id=0,
            session_id_hex=Mock(),
            statement_id=Mock(),
            http_client=mock_http_client,
        )

        with self.assertRaises(Error) as context:
            d.run()
        self.assertTrue("link has expired" in context.exception.message)

    @patch("time.time", return_value=1000)
    def test_run_get_response_not_ok(self, mock_time):
        mock_http_client = MagicMock()
        settings = Mock(link_expiry_buffer_secs=0, download_timeout=0)
        settings.download_timeout = 0
        settings.use_proxy = False
        result_link = Mock(expiryTime=1001)

        # Setup mock HTTP response using helper method
        self._setup_mock_http_response(mock_http_client, status=404, data=b"1234")

        d = downloader.ResultSetDownloadHandler(
            settings,
            result_link,
            ssl_options=SSLOptions(),
            chunk_id=0,
            session_id_hex=Mock(),
            statement_id=Mock(),
            http_client=mock_http_client,
        )
        with self.assertRaises(Exception) as context:
            d.run()
        self.assertTrue("404" in str(context.exception))

    @patch("time.time", return_value=1000)
    def test_download_connection_error(self, mock_time):
        mock_http_client = MagicMock()
        settings = Mock(
            link_expiry_buffer_secs=0, use_proxy=False, is_lz4_compressed=True
        )
        result_link = Mock(bytesNum=100, expiryTime=1001)

        mock_http_client.request_context.side_effect = ConnectionError("foo")

        d = downloader.ResultSetDownloadHandler(
            settings,
            result_link,
            ssl_options=SSLOptions(),
            chunk_id=0,
            session_id_hex=Mock(),
            statement_id=Mock(),
            http_client=mock_http_client,
        )
        with self.assertRaises(ConnectionError):
            d.run()

    @patch("time.time", return_value=1000)
    def test_download_timeout(self, mock_time):
        mock_http_client = MagicMock()
        settings = Mock(
            link_expiry_buffer_secs=0, use_proxy=False, is_lz4_compressed=True
        )
        result_link = Mock(bytesNum=100, expiryTime=1001)

        mock_http_client.request_context.side_effect = TimeoutError("foo")

        d = downloader.ResultSetDownloadHandler(
            settings,
            result_link,
            ssl_options=SSLOptions(),
            chunk_id=0,
            session_id_hex=Mock(),
            statement_id=Mock(),
            http_client=mock_http_client,
        )
        with self.assertRaises(TimeoutError):
            d.run()


requires_pyarrow = pytest.mark.skipif(pyarrow is None, reason="PyArrow is not installed")


def _record_batches(*sizes, start=0):
    """Record batches with consecutive ids, so lost, repeated or reordered rows are visible."""
    batches = []
    for size in sizes:
        ids = list(range(start, start + size))
        batches.append(
            pyarrow.record_batch({"id": ids, "name": [f"row-{i}" for i in ids]})
        )
        start += size
    return batches


def _arrow_stream(batches):
    """Arrow IPC stream of the batches, and the byte offset at which each batch ends."""
    sink = pyarrow.BufferOutputStream()
    batch_ends = []
    with pyarrow.ipc.new_stream(sink, batches[0].schema) as writer:
        for batch in batches:
            writer.write_batch(batch)
            batch_ends.append(sink.tell())
    return sink.getvalue().to_pybytes(), batch_ends


class _Body(io.RawIOBase):
    """Response body that serves data up to stop_at, then waits for gate and/or raises error."""

    def __init__(self, data, stop_at, gate=None, error=None):
        super().__init__()
        self._data = data
        self._pos = 0
        self._stop_at = stop_at
        self._gate = gate
        self._error = error

    def readable(self):
        return True

    def readinto(self, buffer):
        if self._pos == self._stop_at:
            if self._gate is not None:
                assert self._gate.wait(timeout=10), "the test never opened the gate"
            if self._error is not None:
                raise self._error
            self._stop_at = len(self._data)
        size = min(len(buffer), self._stop_at - self._pos)
        buffer[:size] = self._data[self._pos : self._pos + size]
        self._pos += size
        return size


def _response(body, status=200, **kwargs):
    """A streamed urllib3 response, as returned for preload_content=False."""
    if isinstance(body, bytes):
        body = io.BytesIO(body)
    return HTTPResponse(body=body, status=status, preload_content=False, **kwargs)


def _http_client(*responses, attempts=3, duration=None):
    """
    A real UnifiedHttpClient whose connection pool returns (or raises) the given responses in order.

    As urllib3 does, the pool retries a retryable status with the retry policy of the request, or
    its own, and returns each response with the policy left after the retries before it.
    pool.responses holds the responses not sent yet.
    """
    http_client = UnifiedHttpClient(
        ClientContext(
            hostname="https://example.test",
            retry_stop_after_attempts_count=attempts,
            retry_stop_after_attempts_duration=duration,
        )
    )
    pool = Mock()
    pool.responses = list(responses)

    def request(method, url, **kwargs):
        retries = kwargs.get("retries", http_client._retry_policy)
        # An explicit retries=None would make urllib3 drop the client's policy on a redirect
        assert retries is not None
        while True:
            response = pool.responses.pop(0)
            if isinstance(response, Exception):
                raise response
            if not retries.is_retry(method, response.status):
                response.retries = retries
                return response
            retries = retries.increment(method, url, response=response)
            retries.sleep(response)

    pool.request.side_effect = request
    http_client._get_pool_manager_for_url = Mock(return_value=pool)
    return http_client, pool


def _handler(http_client, row_count, lz4_compressed=False, expiry_time=None):
    link = TSparkArrowResultLink(
        fileLink="https://storage.example.test/file?sig=1",
        expiryTime=int(time.time()) + 3600 if expiry_time is None else expiry_time,
        startRowOffset=0,
        rowCount=row_count,
        bytesNum=0,
        httpHeaders={},
    )
    return downloader.ResultSetDownloadHandler(
        downloader.DownloadableResultSettings(is_lz4_compressed=lz4_compressed),
        link,
        ssl_options=SSLOptions(),
        chunk_id=0,
        session_id_hex=None,
        statement_id="statement-id",
        http_client=http_client,
    )


def _read_all(downloaded_file):
    batches = []
    while (batch := downloaded_file.batches.next_batch()) is not None:
        batches.append(batch)
    return batches


def _assert_batches_equal(actual, expected):
    assert len(actual) == len(expected)
    for actual_batch, expected_batch in zip(actual, expected):
        assert actual_batch.equals(expected_batch)


@requires_pyarrow
def test_streams_first_batch_before_body_complete():
    """
    Batch 1 is readable while the rest of the body is still in flight. Prevents a silent
    return to buffering the whole body, which checks on the final result cannot detect.
    """
    batches = _record_batches(3, 4, 5)
    data, batch_ends = _arrow_stream(batches)
    gate = threading.Event()
    http_client, _ = _http_client(
        _response(_Body(data, stop_at=batch_ends[0], gate=gate))
    )
    handler = _handler(http_client, row_count=12)

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(handler.run)
        try:
            assert handler.file.batches.next_batch().equals(batches[0])
            assert not future.done()
        finally:
            gate.set()
        _assert_batches_equal(_read_all(handler.file), batches[1:])
        assert future.result() is handler.file


@requires_pyarrow
@pytest.mark.parametrize(
    "lz4_compressed, native_lz4, debug_logging",
    [
        (True, True, False),
        (True, True, True),
        (True, False, False),
        (False, True, False),
    ],
    ids=[
        "lz4_multi_frame",
        "lz4_multi_frame_debug_logging",
        "lz4_multi_frame_without_native_codec",
        "uncompressed",
    ],
)
def test_lz4_multi_frame_and_uncompressed_parity(
    lz4_compressed, native_lz4, debug_logging, caplog
):
    """
    Concatenated lz4 frames and uncompressed bodies stream to the table the legacy decompress +
    read_all() builds, also with debug logging on, which checks the decompressed file size, and
    with a pyarrow built without its lz4 codec. Prevents truncation at the first end-of-frame
    marker and breaking the uncompressed path.
    """
    if debug_logging:
        caplog.set_level(logging.DEBUG, logger=downloader.logger.name)
    data, batch_ends = _arrow_stream(_record_batches(3, 4, 5))
    body = data
    if lz4_compressed:
        # One lz4 frame per batch, like files punctuated by frequent end-of-frame markers
        cuts = [0] + batch_ends[:-1] + [len(data)]
        body = b"".join(
            lz4.frame.compress(data[start:end]) for start, end in zip(cuts, cuts[1:])
        )
        legacy_file = downloader.ResultSetDownloadHandler._decompress_data(body)
    else:
        legacy_file = body
    legacy_table = pyarrow.ipc.open_stream(legacy_file).read_all()
    http_client, _ = _http_client(_response(body))
    handler = _handler(http_client, row_count=12, lz4_compressed=lz4_compressed)

    with patch.object(pyarrow, "Codec") as codec:
        codec.is_available.return_value = native_lz4
        handler.run()

    streamed_table = pyarrow.Table.from_batches(_read_all(handler.file))
    assert streamed_table.num_rows == 12
    assert streamed_table.equals(legacy_table)
    if debug_logging:
        # The link's bytesNum is 0, so the check reports the decompressed size
        assert f"downloaded file size {len(data)} does not match" in caplog.text


_DOWNLOAD_FAILURES = {
    "expired_link": (None, Error, "CloudFetch link has expired", 0),
    "http_403": (
        lambda: _response(b"Forbidden", status=403),
        RequestError,
        "HTTP request error: HTTP 403: Forbidden",
        1,
    ),
    "connection_error_before_first_byte": (
        lambda: MaxRetryError(
            None,
            "https://storage.example.test/file",
            NewConnectionError(None, "Connection refused"),
        ),
        RequestError,
        "HTTP request failed: ",
        1,
    ),
    "corrupt_ipc": (
        lambda: _response(b"this is not an arrow stream"),
        RuntimeError,
        "Failure to convert arrow based file to arrow table",
        1,
    ),
}


@requires_pyarrow
@pytest.mark.parametrize("failure", list(_DOWNLOAD_FAILURES))
def test_error_parity(failure):
    """
    Each failure raises the exception type and message it raised before streaming, from both
    the batch channel and the download future. Prevents errors raised inside the streamed body
    from being re-wrapped by the HTTP client, e.g. a corrupt file reported as a RequestError.
    """
    make_response, error_type, message, expected_gets = _DOWNLOAD_FAILURES[failure]
    http_client, pool = _http_client(*([make_response()] if make_response else []))
    handler = _handler(
        http_client,
        row_count=12,
        expiry_time=int(time.time()) - 1 if failure == "expired_link" else None,
    )

    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(handler.run)
        with pytest.raises(error_type) as raised:
            handler.file.batches.next_batch()

    assert type(raised.value) is error_type
    assert future.exception() is raised.value
    if error_type is RuntimeError:
        assert raised.value.args[0] == message
    else:
        assert str(raised.value).startswith(message)
    assert pool.request.call_count == expected_gets


@requires_pyarrow
def test_mid_body_failure_resumes_without_duplicates(caplog):
    """
    A connection reset after batch 2 is retried and every row is published once, in order, and
    the retry is logged without the signed link in the error message. Prevents losing the
    body-read retry the HTTP client gave preloaded bodies, repeating or skipping rows when the
    retry re-reads the file, and leaking the link's signature into the logs.
    """
    caplog.set_level(logging.INFO, logger=downloader.logger.name)
    batches = _record_batches(3, 4, 5)
    data, batch_ends = _arrow_stream(batches)
    reset = ConnectionResetError("reset: https://storage.example.test/file?sig=s3cr3t")
    http_client, pool = _http_client(
        _response(_Body(data, stop_at=batch_ends[1], error=reset)),
        _response(data),
    )
    handler = _handler(http_client, row_count=12)

    with patch("time.sleep") as backoff:
        handler.run()

    _assert_batches_equal(_read_all(handler.file), batches)
    [retry_log] = [
        r.getMessage() for r in caplog.records if "body read failed" in r.getMessage()
    ]
    assert "ProtocolError" in retry_log and "sig=<REDACTED>" in retry_log
    assert "s3cr3t" not in caplog.text
    assert pool.request.call_count == 2
    # A body cut short must raise on urllib3 1.26 too, where enforce_content_length is off by default
    assert all(
        c.kwargs["preload_content"] is False and c.kwargs["enforce_content_length"]
        for c in pool.request.call_args_list
    )
    backoff.assert_called_once_with(2.0)


@requires_pyarrow
def test_body_cut_short_is_retried():
    """
    A body that ends inside batch 2, before its Content-Length, is retried and every row is
    published once. With decode_content off, urllib3 2 reads it as urllib3 1.26 always does: the
    bytes before the cut come as a short read and only the next read raises. Prevents that short
    read from reaching the Arrow reader, which fails it as a corrupt file without a next read, so
    the download fails instead of being retried. Other bodies here end at their Content-Length.
    """
    batches = _record_batches(3, 4, 5)
    data, batch_ends = _arrow_stream(batches)
    http_client, pool = _http_client(
        _response(
            data[: (batch_ends[0] + batch_ends[1]) // 2],
            headers={"content-length": str(len(data))},
            decode_content=False,
            enforce_content_length=True,
        ),
        _response(data),
    )
    handler = _handler(http_client, row_count=12)

    with patch("time.sleep"):
        handler.run()

    _assert_batches_equal(_read_all(handler.file), batches)
    assert pool.request.call_count == 2


@requires_pyarrow
@pytest.mark.parametrize(
    "attempts, duration, expected_waits, error",
    [
        (3, None, [10.0, 4.0, 10.0], "Max retries exceeded.*Connection broken"),
        (10, 20.0, [10.0, 4.0], "max retry duration of 20.0 seconds"),
    ],
    ids=["attempts_budget", "duration_budget"],
)
def test_retry_budget_shared_by_status_and_body_failures(
    attempts, duration, expected_waits, error
):
    """
    When retryable statuses alternate with failures mid-body, retries stop after
    retry_stop_after_attempts_count of them in all, or once the next wait would pass
    retry_stop_after_attempts_duration since the first request, with the HTTP client's
    retry-exhausted error raised after the batches published before the first body failure.
    Prevents each re-sent request from starting a new retry count and duration, which lets a
    download retry and wait past the configured bounds.
    """
    batches = _record_batches(3, 4, 5)
    data, batch_ends = _arrow_stream(batches)
    responses = []
    for _ in range(4):
        responses.append(_response(b"", status=503))
        responses.append(
            _response(
                _Body(data, stop_at=batch_ends[1], error=ConnectionResetError("reset"))
            )
        )
    http_client, pool = _http_client(*responses, attempts=attempts, duration=duration)
    handler = _handler(http_client, row_count=12)
    now = [time.time()]
    waits = []

    def wait(seconds):
        waits.append(seconds)
        now[0] += seconds

    # Both clocks follow the waits, so no duration check passes because time stood still
    with patch("time.time", side_effect=lambda: now[0]), patch(
        "time.monotonic", side_effect=lambda: now[0]
    ), patch("time.sleep", side_effect=wait):
        with pytest.raises(RequestError) as raised:
            handler.run()

    # Each failed request but the last is followed by a wait: 503 waits are at least
    # retry_delay_max, body failures wait the exponential backoff of the retries before them
    assert waits == expected_waits
    requests = len(responses) - len(pool.responses)
    assert requests == len(waits) + 1
    if duration is None:
        assert requests == 1 + attempts
    else:
        assert sum(waits) <= duration
    raised.match(error)
    assert handler.file.batches.next_batch().equals(batches[0])
    assert handler.file.batches.next_batch().equals(batches[1])
    with pytest.raises(RequestError, match=error):
        handler.file.batches.next_batch()


@requires_pyarrow
@pytest.mark.parametrize("lz4_compressed", [True, False], ids=["lz4", "uncompressed"])
def test_releases_connection_to_pool(lz4_compressed):
    """
    After a full streamed read the connection goes back to the pool instead of being closed
    with the response. Prevents a new TLS handshake per CloudFetch file on warm runs.
    """
    data, _ = _arrow_stream(_record_batches(3, 4))
    body = lz4.frame.compress(data) if lz4_compressed else data
    connection_pool, connection = Mock(), Mock()
    http_client, _ = _http_client(
        _response(body, pool=connection_pool, connection=connection)
    )

    _handler(http_client, row_count=7, lz4_compressed=lz4_compressed).run()

    connection_pool._put_conn.assert_called_once_with(connection)
    connection.close.assert_not_called()


@requires_pyarrow
def test_compressed_body_small_reads_until_first_rows():
    """
    A compressed body is read at most 8 KiB at a time until the first batch with rows is
    published, then in larger reads. Prevents the first rows from being held back by a large
    read, and the per-read cost of small reads over the rest of the file: neither is visible in
    the rows returned.
    """
    randbytes = random.Random(0).randbytes
    # An empty batch first, like result files often have, then incompressible rows
    batches = [
        pyarrow.record_batch(
            {"blob": pyarrow.array([randbytes(1024) for _ in range(rows)], pyarrow.binary())}
        )
        for rows in (0, 4, 256)
    ]
    data, _ = _arrow_stream(batches)
    reads = []

    class RecordingBody(io.BytesIO):
        def read(self, size=-1):
            reads.append((size, handler._batches_published))
            return super().read(size)

    http_client, _ = _http_client(_response(RecordingBody(lz4.frame.compress(data))))
    handler = _handler(http_client, row_count=260, lz4_compressed=True)

    handler.run()

    _assert_batches_equal(_read_all(handler.file), batches)
    before_first_rows = [size for size, published in reads if published < 2]
    after_first_rows = [size for size, published in reads if published >= 2]
    assert before_first_rows and all(0 < size <= 8 * 1024 for size in before_first_rows)
    assert max(after_first_rows) > 8 * 1024


@requires_pyarrow
@pytest.mark.parametrize(
    "seconds_per_byte, publish_seconds, slow",
    [(1e-4, 0.0, True), (1e-8, 100.0, False)],
    ids=["slow_network", "slow_decode"],
)
def test_download_speed_excludes_decode_time(
    seconds_per_byte, publish_seconds, slow, caplog
):
    """
    The logged download speed, and the warning when it is below the threshold, count the time
    until the response and the time spent reading its body, not the time spent decoding and
    publishing batches between those reads. Prevents a slow decode from being logged as a slow
    download, which the rows returned do not show.
    """
    caplog.set_level(logging.INFO, logger=downloader.logger.name)
    data, _ = _arrow_stream(_record_batches(3, 4, 5))
    response_seconds = 0.001
    now = [0.0]

    class TimedBody(io.BytesIO):
        def read(self, size=-1):
            chunk = super().read(size)
            now[0] += len(chunk) * seconds_per_byte
            return chunk

    http_client, pool = _http_client(_response(TimedBody(data)))
    send = pool.request.side_effect

    def request(*args, **kwargs):
        now[0] += response_seconds
        return send(*args, **kwargs)

    pool.request.side_effect = request
    handler = _handler(http_client, row_count=12)
    publish = handler.file.batches.put

    def slow_publish(batch):
        now[0] += publish_seconds
        publish(batch)

    with patch("time.perf_counter", side_effect=lambda: now[0]), patch.object(
        handler.file.batches, "put", side_effect=slow_publish
    ):
        handler.run()

    [completed] = [
        r
        for r in caplog.records
        if r.getMessage().startswith("CloudFetch download completed")
    ]
    _, logged_bytes, logged_seconds, _ = completed.args
    assert logged_bytes == len(data)
    assert logged_seconds == pytest.approx(
        response_seconds + len(data) * seconds_per_byte
    )
    warned = any("slower than threshold" in r.getMessage() for r in caplog.records)
    assert warned is slow
