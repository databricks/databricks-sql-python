from __future__ import annotations

import io
import logging
import threading
from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional, TYPE_CHECKING

import lz4.frame
import time

try:
    import pyarrow
except ImportError:
    pyarrow = None

from databricks.sql import RedactUrlQueryParamsFilter
from databricks.sql.common.http import HttpMethod
from databricks.sql.exc import Error
from databricks.sql.types import SSLOptions
from databricks.sql.telemetry.latency_logger import log_latency
from databricks.sql.telemetry.models.event import StatementType
from databricks.sql.common.unified_http_client import UnifiedHttpClient

if TYPE_CHECKING:
    # Imported for type annotations only. ``from __future__ import annotations``
    # makes every annotation a string, so this import is never evaluated at
    # runtime -- which keeps the (Apache Thrift) ``thrift`` package out of the
    # cloud-fetch code path used by the SEA and kernel backends. See the
    # ``test_lazy_thrift_import`` regression test.
    from databricks.sql.thrift_api.TCLIService.ttypes import TSparkArrowResultLink
    from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# Most bytes read from a compressed body at a time until its first rows are decoded
_FIRST_ROWS_READ_SIZE = 8 * 1024


class _BatchChannel:
    """
    Hands the Arrow record batches of one result file from its download worker to the reader
    as they are decoded, so rows can be read before the whole file has been downloaded.

    One worker thread calls put() for each batch and then finish(); one reader calls next_batch().
    """

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._batches: Deque[pyarrow.RecordBatch] = deque()
        self._done = False
        self._error: Optional[BaseException] = None

    def put(self, batch: pyarrow.RecordBatch) -> None:
        with self._condition:
            self._batches.append(batch)
            self._condition.notify()

    def finish(self, error: Optional[BaseException] = None) -> None:
        """Mark the file as complete, or as failed with the given error."""
        with self._condition:
            self._done = True
            self._error = error
            self._condition.notify()

    def next_batch(self) -> Optional[pyarrow.RecordBatch]:
        """
        Wait for the next batch and return it, or return None at the end of the file.

        If the download failed, its error is raised once the batches published before it are read.
        """
        with self._condition:
            self._condition.wait_for(lambda: self._batches or self._done)
            if self._batches:
                return self._batches.popleft()
            if self._error is not None:
                raise self._error
            return None


class _CountingReader(io.RawIOBase):
    """
    Readable view of a stream that counts the bytes read and the seconds spent reading them, and
    records the error of a failed read.

    While max_read is set, a read returns at most max_read bytes. A read returns fewer bytes than
    asked only at the end of the stream.
    """

    def __init__(self, source) -> None:
        super().__init__()
        self._source = source
        self.bytes_read = 0
        self.read_seconds = 0.0
        self.error: Optional[Exception] = None
        self.max_read: Optional[int] = None

    def readable(self) -> bool:
        return True

    def read(self, size: Optional[int] = -1) -> bytes:
        start = time.perf_counter()
        try:
            if size is None or size < 0:
                data = self._source.read()
            else:
                if self.max_read is not None:
                    size = min(size, self.max_read)
                data = self._source.read(size)
                if 0 < len(data) < size:
                    # urllib3 1.26 returns the end of a body cut short as a short read and raises
                    # only on the next read, which the Arrow reader would not make: it fails the
                    # short read as a corrupt file. Read on, so that error is raised and retried
                    chunks = [data]
                    remaining = size - len(data)
                    while remaining and (chunk := self._source.read(remaining)):
                        chunks.append(chunk)
                        remaining -= len(chunk)
                    data = b"".join(chunks)
        except Exception as e:
            self.error = e
            raise
        self.read_seconds += time.perf_counter() - start
        self.bytes_read += len(data)
        return data


def _lz4_frame_stream(source):
    """Stream that decompresses the concatenated lz4 frames read from source."""
    if pyarrow.Codec.is_available("lz4"):
        # Decompresses natively, without holding the GIL
        return pyarrow.CompressedInputStream(source, "lz4")
    return lz4.frame.LZ4FrameFile(source)


@dataclass
class DownloadedFile:
    """
    Class for the result file and metadata.

    Attributes:
        batches (_BatchChannel): Arrow record batches of the file, published while it downloads.
        start_row_offset (int): The offset of the starting row in relation to the full result.
        row_count (int): Number of rows the file represents in the result.
    """

    batches: _BatchChannel
    start_row_offset: int
    row_count: int


@dataclass
class DownloadableResultSettings:
    """
    Class for settings common to each download handler.

    Attributes:
        is_lz4_compressed (bool): Whether file is expected to be lz4 compressed.
        link_expiry_buffer_secs (int): Time in seconds to prevent download of a link before it expires. Default 0 secs.
        download_timeout (int): Timeout for download requests. Default 60 secs.
        max_consecutive_file_download_retries (int): Number of consecutive download retries before shutting down.
        min_cloudfetch_download_speed (float): Threshold in MB/s below which to log warning. Default 0.1 MB/s.
    """

    is_lz4_compressed: bool
    link_expiry_buffer_secs: int = 0
    download_timeout: int = 60
    max_consecutive_file_download_retries: int = 0
    min_cloudfetch_download_speed: float = 0.1


class ResultSetDownloadHandler:
    def __init__(
        self,
        settings: DownloadableResultSettings,
        link: TSparkArrowResultLink,
        ssl_options: SSLOptions,
        chunk_id: int,
        session_id_hex: Optional[str],
        statement_id: str,
        http_client,
    ):
        self.settings = settings
        self.link = link
        self._ssl_options = ssl_options
        self._http_client = http_client
        self.chunk_id = chunk_id
        self.session_id_hex = session_id_hex
        self.statement_id = statement_id
        self.file = DownloadedFile(_BatchChannel(), link.startRowOffset, link.rowCount)
        # Batches already published to self.file; a retried download skips them
        self._batches_published = 0

    @log_latency(StatementType.QUERY)
    def run(self) -> DownloadedFile:
        """
        Download the file described in the cloud fetch link.

        This function checks if the link has or is expiring, streams the file via the HTTP client,
        decompresses it on the fly and publishes each Arrow record batch to self.file as soon as it
        is decoded. The file is then finished, or failed with the error that is also raised here.
        """

        logger.debug(
            "ResultSetDownloadHandler: starting file download, chunk id %s, offset %s, row count %s",
            self.chunk_id,
            self.link.startRowOffset,
            self.link.rowCount,
        )

        try:
            self._download()
        except BaseException as e:
            self.file.batches.finish(e)
            raise
        self.file.batches.finish()

        logger.debug(
            "ResultSetDownloadHandler: successfully downloaded file, offset %s, row count %s",
            self.link.startRowOffset,
            self.link.rowCount,
        )

        return self.file

    def _download(self):
        """Download the file, retrying failures while reading its body."""
        # Retry policy of the next attempt, or None for the HTTP client's own
        retries = None
        while True:
            # Check if link is already expired or is expiring
            ResultSetDownloadHandler._validate_link(
                self.link, self.settings.link_expiry_buffer_secs
            )
            retries = self._stream_file(retries)
            if retries is None:
                return

    def _stream_file(self, retries: Optional[Retry]) -> Optional[Retry]:
        """
        Download the file once, publishing the batches not published by an earlier attempt.

        Returns None once the file is downloaded, or the retry policy to download it again with
        after a failure while reading its body.
        """

        start_time = time.perf_counter()
        decode_error = None
        # Omitted on the first attempt: urllib3 keeps the HTTP client's retry policy across
        # redirects only when no retries argument was given
        retry_kwargs = {} if retries is None else {"retries": retries}

        with self._http_client.request_context(
            method=HttpMethod.GET,
            url=self.link.fileLink,
            timeout=self.settings.download_timeout,
            headers=self.link.httpHeaders,
            preload_content=False,
            # A body cut short raises, so it is retried rather than decoded as a corrupt file
            enforce_content_length=True,
            **retry_kwargs,
        ) as response:
            response_seconds = time.perf_counter() - start_time
            if response.status >= 400:
                raise Exception(f"HTTP {response.status}: {response.data.decode()}")
            body = _CountingReader(response)
            arrow_file = body
            if self.settings.is_lz4_compressed:
                # Small reads until the first rows are decoded, so they are not held back
                # waiting for a large read; larger reads after that cost less per byte
                body.max_read = _FIRST_ROWS_READ_SIZE
                arrow_file = _lz4_frame_stream(body)
                if logger.isEnabledFor(logging.DEBUG):
                    # Counted for the file size check below, which costs a Python call per read
                    arrow_file = _CountingReader(arrow_file)
            try:
                for index, batch in enumerate(pyarrow.ipc.open_stream(arrow_file)):
                    if index >= self._batches_published:
                        self.file.batches.put(batch)
                        self._batches_published += 1
                    if batch.num_rows:
                        body.max_read = None
                # Read to the end of the body so its connection can be reused
                arrow_file.read()
                body.read()
            except Exception as e:
                if body.error is None:
                    decode_error = e
                else:
                    # The HTTP client retries failures until the response headers arrive. A network
                    # failure while reading the body is retried as the HTTP client did when it read
                    # the whole body itself: charged to the retry policy the response was received
                    # with, so failures before and while reading the body share one attempt count
                    # and duration. Once those are used up this raises, reported as a RequestError.
                    retries = response.retries.increment(
                        HttpMethod.GET.value, self.link.fileLink, error=body.error
                    )
                    retries.sleep()
                    logger.info(
                        "ResultSetDownloadHandler: chunk id %s body read failed, retrying: %s: %s",
                        self.chunk_id,
                        type(body.error).__name__,
                        # The error message may contain the signed link
                        RedactUrlQueryParamsFilter().redact(body.error),
                    )
                    return retries
            else:
                response.release_conn()

        if decode_error is not None:
            raise RuntimeError(
                "Failure to convert arrow based file to arrow table", decode_error
            )

        # Log download metrics. The body is read while its batches are decoded and published,
        # so only the time until the response and the time in its reads count as download time
        download_duration = response_seconds + body.read_seconds
        self._log_download_metrics(
            self.link.fileLink, body.bytes_read, download_duration
        )

        # The size of the downloaded file should match the size specified from TSparkArrowResultLink
        if (
            isinstance(arrow_file, _CountingReader)
            and arrow_file.bytes_read != self.link.bytesNum
        ):
            logger.debug(
                "ResultSetDownloadHandler: downloaded file size %s does not match the expected value %s",
                arrow_file.bytes_read,
                self.link.bytesNum,
            )
        return None

    def _log_download_metrics(
        self, url: str, bytes_downloaded: int, duration_seconds: float
    ):
        """Log download speed metrics at INFO/WARN levels."""
        # Calculate speed in MB/s (ensure float division for precision)
        speed_mbps = (float(bytes_downloaded) / (1024 * 1024)) / duration_seconds

        urlEndpoint = url.split("?")[0]
        # INFO level logging
        logger.info(
            "CloudFetch download completed: %.4f MB/s, %d bytes in %.3fs from %s",
            speed_mbps,
            bytes_downloaded,
            duration_seconds,
            urlEndpoint,
        )

        # WARN level logging if below threshold
        if speed_mbps < self.settings.min_cloudfetch_download_speed:
            logger.warning(
                "CloudFetch download slower than threshold: %.4f MB/s (threshold: %.1f MB/s) from %s",
                speed_mbps,
                self.settings.min_cloudfetch_download_speed,
                url,
            )

    @staticmethod
    def _validate_link(link: TSparkArrowResultLink, expiry_buffer_secs: int):
        """
        Check if a link has expired or will expire.

        Expiry buffer can be set to avoid downloading files that has not expired yet when the function is called,
        but may expire before the file has fully downloaded.
        """
        current_time = int(time.time())
        if (
            link.expiryTime <= current_time
            or link.expiryTime - current_time <= expiry_buffer_secs
        ):
            raise Error("CloudFetch link has expired")

    @staticmethod
    def _decompress_data(compressed_data: bytes) -> bytes:
        """
        Decompress lz4 frame compressed data.

        Decompresses data that has been lz4 compressed, either via the whole frame or by series of chunks.
        """
        uncompressed_data, bytes_read = lz4.frame.decompress(
            compressed_data, return_bytes_read=True
        )
        # The last cloud fetch file of the entire result is commonly punctuated by frequent end-of-frame markers.
        # Full frame decompression above will short-circuit, so chunking is necessary
        if bytes_read < len(compressed_data):
            d_context = lz4.frame.create_decompression_context()
            start = 0
            uncompressed_data = bytearray()
            while start < len(compressed_data):
                data, num_bytes, is_end = lz4.frame.decompress_chunk(
                    d_context, compressed_data[start:]
                )
                uncompressed_data += data
                start += num_bytes
        return uncompressed_data
