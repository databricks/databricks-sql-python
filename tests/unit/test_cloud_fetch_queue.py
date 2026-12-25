try:
    import pyarrow
except ImportError:
    pyarrow = None
import datetime
import threading
import time
import unittest
from decimal import Decimal

import lz4.frame
import pytest
from unittest.mock import MagicMock, patch, Mock

from databricks.sql.cloudfetch.download_manager import ResultFileDownloadManager
from databricks.sql.cloudfetch.downloader import DownloadedFile, _BatchChannel
from databricks.sql.exc import RequestError
from databricks.sql.thrift_api.TCLIService.ttypes import TSparkArrowResultLink
import databricks.sql.utils as utils
from databricks.sql.types import SSLOptions
from tests.unit.test_downloader import (
    _Body,
    _arrow_stream,
    _http_client,
    _read_all,
    _record_batches,
    _response,
)

# Description of the batches built by _record_batches
RECORD_DESCRIPTION = [
    ("id", "bigint", None, None, None, None, None),
    ("name", "string", None, None, None, None, None),
]


def streamed_file(batches, row_count=None, start_row_offset=0):
    """A downloaded file whose download worker has published the batches and finished."""
    if row_count is None:
        row_count = sum(batch.num_rows for batch in batches)
    downloaded_file = DownloadedFile(_BatchChannel(), start_row_offset, row_count)
    for batch in batches:
        downloaded_file.batches.put(batch)
    downloaded_file.batches.finish()
    return downloaded_file


def ids(table):
    return table["id"].to_pylist()


def next_downloaded_files(*files):
    """Serve the given files, then the end of the results, from the download manager."""
    return patch.object(
        ResultFileDownloadManager,
        "get_next_downloaded_file",
        side_effect=[*files, None],
    )


def streaming_queue(*responses, row_count, lz4_compressed=False, attempts=3):
    """A queue over one result file that its download worker streams from the responses."""
    http_client, _ = _http_client(*responses, attempts=attempts)
    link = TSparkArrowResultLink(
        fileLink="https://storage.example.test/file?sig=1",
        expiryTime=int(time.time()) + 3600,
        startRowOffset=0,
        rowCount=row_count,
        bytesNum=0,
        httpHeaders={},
    )
    return utils.ThriftCloudFetchQueue(
        schema_bytes=None,
        max_download_threads=2,
        ssl_options=SSLOptions(),
        session_id_hex=None,
        statement_id="statement-id",
        chunk_id=0,
        http_client=http_client,
        result_links=[link],
        lz4_compressed=lz4_compressed,
        description=RECORD_DESCRIPTION,
    )


@pytest.mark.skipif(pyarrow is None, reason="PyArrow is not installed")
class CloudFetchQueueSuite(unittest.TestCase):
    def create_queue(self, schema_bytes=None, result_links=None, description=None, **kwargs):
        """Helper method to create ThriftCloudFetchQueue with sensible defaults"""
        # Set up defaults for commonly used parameters
        defaults = {
            'max_download_threads': 10,
            'ssl_options': SSLOptions(),
            'session_id_hex': Mock(),
            'statement_id': Mock(),
            'chunk_id': 0,
            'start_row_offset': 0,
            'lz4_compressed': True,
        }
        
        # Override defaults with any provided kwargs
        defaults.update(kwargs)
        
        mock_http_client = MagicMock()
        return utils.ThriftCloudFetchQueue(
            schema_bytes=schema_bytes or MagicMock(),
            result_links=result_links or [],
            description=description or [],
            http_client=mock_http_client,
            **defaults
        )

    def create_result_link(
        self,
        file_link: str = "fileLink",
        start_row_offset: int = 0,
        row_count: int = 8000,
        bytes_num: int = 20971520,
    ):
        return TSparkArrowResultLink(
            file_link, None, start_row_offset, row_count, bytes_num
        )

    def create_result_links(self, num_files: int, start_row_offset: int = 0):
        result_links = []
        for i in range(num_files):
            file_link = "fileLink_" + str(i)
            result_link = self.create_result_link(
                file_link=file_link, start_row_offset=start_row_offset
            )
            result_links.append(result_link)
            start_row_offset += result_link.rowCount
        return result_links

    @staticmethod
    def make_arrow_table():
        batch = [[0, 1, 2], [3, 4, 5], [6, 7, 8], [9, 10, 11]]
        n_cols = len(batch[0]) if batch else 0
        schema = pyarrow.schema({"col%s" % i: pyarrow.uint32() for i in range(n_cols)})
        cols = [[batch[row][col] for row in range(len(batch))] for col in range(n_cols)]
        return pyarrow.Table.from_pydict(dict(zip(schema.names, cols)), schema=schema)

    @staticmethod
    def get_schema_bytes():
        schema = pyarrow.schema({"col%s" % i: pyarrow.uint32() for i in range(4)})
        sink = pyarrow.BufferOutputStream()
        writer = pyarrow.ipc.RecordBatchStreamWriter(sink, schema)
        writer.close()
        return sink.getvalue().to_pybytes()

    @patch(
        "databricks.sql.utils.ThriftCloudFetchQueue._create_next_table",
        return_value=[None, None],
    )
    def test_initializer_adds_links(self, mock_create_next_table):
        schema_bytes = MagicMock()
        result_links = self.create_result_links(10)
        queue = self.create_queue(schema_bytes=schema_bytes, result_links=result_links)

        assert len(queue.download_manager._pending_links) == 10
        assert len(queue.download_manager._download_tasks) == 0
        mock_create_next_table.assert_called()

    def test_initializer_no_links_to_add(self):
        schema_bytes = MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, result_links=[])

        assert len(queue.download_manager._pending_links) == 0
        assert len(queue.download_manager._download_tasks) == 0
        assert queue.table is None

    @patch(
        "databricks.sql.cloudfetch.download_manager.ResultFileDownloadManager.get_next_downloaded_file",
        return_value=None,
    )
    def test_create_next_table_no_download(self, mock_get_next_downloaded_file):
        queue = self.create_queue(schema_bytes=MagicMock(), result_links=[])

        assert queue._create_next_table() is None
        mock_get_next_downloaded_file.assert_called_with(0)

    def test_multi_file_thrift_offsets(self):
        """
        With 3 files of several batches each, start_row_index advances by each file's row count,
        _create_next_table runs once per file, and remaining_rows() after a partial
        next_n_rows() returns the exact tail. Prevents offset drift now that a file yields
        one table per batch.
        """
        files = [
            streamed_file(_record_batches(2, 3, start=0), start_row_offset=0),
            streamed_file(_record_batches(4, 1, start=5), start_row_offset=5),
            streamed_file(_record_batches(1, 1, 2, start=10), start_row_offset=10),
        ]
        create_next_table = utils.ThriftCloudFetchQueue._create_next_table
        with next_downloaded_files(*files) as get_next_downloaded_file, patch.object(
            utils.ThriftCloudFetchQueue,
            "_create_next_table",
            autospec=True,
            side_effect=create_next_table,
        ) as mock_create_next_table:
            queue = self.create_queue(description=RECORD_DESCRIPTION)
            assert queue.start_row_index == 5

            assert ids(queue.next_n_rows(7)) == list(range(7))
            assert queue.start_row_index == 10

            assert ids(queue.remaining_rows()) == list(range(7, 14))
            assert queue.start_row_index == 14

        # One call per file, plus the one that finds the end of the results
        assert mock_create_next_table.call_count == 4
        assert [c.args[0] for c in get_next_downloaded_file.call_args_list] == [
            0,
            5,
            10,
            14,
        ]

    @staticmethod
    def type_matrix(sizes_and_all_null):
        """
        Description and Arrow stream of batches covering primitive, decimal and nested types,
        with nulls in every column, and one batch for each (size, all_null) pair.
        """
        utc = datetime.timezone.utc
        columns = [
            ("tiny", pyarrow.int8(), "tinyint", lambda r: r % 100),
            ("small", pyarrow.int16(), "smallint", lambda r: r * 3),
            ("int", pyarrow.int32(), "int", lambda r: r * 1000),
            ("big", pyarrow.int64(), "bigint", lambda r: r * 10**12),
            ("real", pyarrow.float32(), "float", lambda r: r / 4),
            ("double", pyarrow.float64(), "double", lambda r: r / 3),
            ("flag", pyarrow.bool_(), "boolean", lambda r: r % 2 == 0),
            ("text", pyarrow.string(), "string", lambda r: f"row-{r}"),
            ("raw", pyarrow.binary(), "binary", lambda r: bytes([r]) * 3),
            (
                "day",
                pyarrow.date32(),
                "date",
                lambda r: datetime.date(2024, 1, 1) + datetime.timedelta(days=r),
            ),
            (
                "at",
                pyarrow.timestamp("us", tz="UTC"),
                "timestamp",
                lambda r: datetime.datetime(2024, 1, 1, tzinfo=utc)
                + datetime.timedelta(seconds=r),
            ),
            (
                "amount",
                pyarrow.decimal128(38, 2),
                "decimal",
                lambda r: Decimal("12345.67") + Decimal(r) / 100,
            ),
            ("tags", pyarrow.list_(pyarrow.int32()), "array", lambda r: [r, r + 1]),
            (
                "point",
                pyarrow.struct([("x", pyarrow.int32()), ("y", pyarrow.string())]),
                "struct",
                lambda r: {"x": r, "y": str(r)},
            ),
            (
                "attrs",
                pyarrow.map_(pyarrow.string(), pyarrow.int32()),
                "map",
                lambda r: [("k", r)],
            ),
        ]
        description = [
            (name, type_name, None, None, 10, 2, None)
            if type_name == "decimal"
            else (name, type_name, None, None, None, None, None)
            for name, _, type_name, _ in columns
        ]
        schema = pyarrow.schema([(name, arrow_type) for name, arrow_type, _, _ in columns])
        batches, start = [], 0
        for size, all_null in sizes_and_all_null:
            rows = range(start, start + size)
            arrays = [
                pyarrow.array(
                    [
                        None if all_null or (r + c) % 4 == 0 else make(r)
                        for r in rows
                    ],
                    type=arrow_type,
                )
                for c, (_, arrow_type, _, make) in enumerate(columns)
            ]
            batches.append(pyarrow.record_batch(arrays, schema=schema))
            start += size
        data, _ = _arrow_stream(batches)
        return description, data

    def test_types_nulls_decimals_parity(self):
        """
        A file of 4 uneven batches over the full type matrix, with nulls everywhere and an
        all-null batch, reads exactly like the legacy whole-file read_all() and decimal cast:
        row by row, with next_n_rows crossing batch boundaries, and with remaining_rows.
        Prevents per-batch decimal casts or batch boundaries from changing results.
        """
        description, data = self.type_matrix(
            [(2, False), (5, False), (1, False), (4, True)]
        )
        legacy = utils.create_arrow_table_from_arrow_file(data, description)

        def stream():
            return streamed_file(list(pyarrow.ipc.open_stream(data)))

        with next_downloaded_files(stream()):
            queue = self.create_queue(description=description)
            pieces = [
                (0, queue.next_n_rows(1)),
                (1, queue.next_n_rows(1)),
                (2, queue.next_n_rows(6)),
                (8, queue.remaining_rows()),
            ]
        for start, piece in pieces:
            assert piece.equals(legacy.slice(start, piece.num_rows))
        assert sum(piece.num_rows for _, piece in pieces) == 12
        assert pieces[2][1].num_rows == 6

        with next_downloaded_files(stream()):
            queue = self.create_queue(description=description)
            assert queue.remaining_rows().equals(legacy)

    def test_zero_row_batch_mid_stream_is_skipped(self):
        """
        Empty batches, like the one a result file often starts with, do not end the results.
        Prevents silent truncation: a 0-row table is falsy in next_n_rows and remaining_rows.
        """
        batches = _record_batches(0, 3, 0, 2)
        with next_downloaded_files(streamed_file(batches)):
            queue = self.create_queue(description=RECORD_DESCRIPTION)
            assert ids(queue.next_n_rows(3)) == [0, 1, 2]
            assert ids(queue.next_n_rows(10)) == [3, 4]

        with next_downloaded_files(streamed_file(batches)):
            queue = self.create_queue(description=RECORD_DESCRIPTION)
            assert ids(queue.remaining_rows()) == [0, 1, 2, 3, 4]

    def test_fetch_ending_at_batch_end_does_not_read_next_batch(self):
        """
        A fetch of exactly the rows left in the current batch returns without reading the next
        batch, which the following fetch reads. Prevents a fetch from waiting for the next batch
        to download before returning rows it already has, which the rows returned do not show.
        """
        downloaded_file = DownloadedFile(Mock(), 0, 7)
        next_batch = downloaded_file.batches.next_batch
        next_batch.side_effect = [*_record_batches(3, 4), None]
        with next_downloaded_files(downloaded_file):
            queue = self.create_queue(description=RECORD_DESCRIPTION)
            assert next_batch.call_count == 1

            assert ids(queue.next_n_rows(3)) == [0, 1, 2]
            assert next_batch.call_count == 1

            # The last rows of the file, so it is read to its end
            assert ids(queue.next_n_rows(4)) == [3, 4, 5, 6]
            assert next_batch.call_count == 3

    def test_extraneous_rows_trimmed_mid_batch(self):
        """
        Rows past link.rowCount are dropped inside the batch where the count ends, and the next
        file follows with no gap, while a file shorter than its rowCount still fails the
        row count assertion.
        """
        files = [
            streamed_file(_record_batches(4, 4, 4, start=0), row_count=6),
            streamed_file(_record_batches(3, start=6), start_row_offset=6),
        ]
        with next_downloaded_files(*files):
            queue = self.create_queue(description=RECORD_DESCRIPTION)
            assert ids(queue.remaining_rows()) == list(range(9))
            assert queue.start_row_index == 9

        with next_downloaded_files(streamed_file(_record_batches(4), row_count=6)):
            queue = self.create_queue(description=RECORD_DESCRIPTION)
            with self.assertRaises(AssertionError):
                queue.next_n_rows(5)

    def test_close_mid_file(self):
        """
        close() after the first fetch returns while the download is still in flight, and the
        download failing afterwards raises nothing to the caller. Prevents close() from
        hanging on, or surfacing the errors of, a download the caller no longer needs.
        """
        batches = _record_batches(3, 4, 5)
        data, batch_ends = _arrow_stream(batches)
        gate = threading.Event()
        queue = streaming_queue(
            *[
                _response(
                    _Body(
                        data,
                        stop_at=batch_ends[0],
                        gate=gate,
                        error=ConnectionResetError("reset"),
                    )
                )
                # The first attempt and its one retry
                for _ in range(2)
            ],
            row_count=12,
            attempts=1,
        )
        downloaded_file = queue._current_file
        with patch("time.sleep"):
            try:
                assert ids(queue.next_n_rows(1)) == [0]
                queue.close()
            finally:
                gate.set()

            # Wait for the download to fail on the file itself; it was gated until close() returned
            with pytest.raises(RequestError, match="Connection broken"):
                _read_all(downloaded_file)
        assert ids(queue.next_n_rows(10)) == [1, 2]

    def test_corrupt_tail_after_last_batch_raises(self):
        """
        Corrupt bytes after the last batch of a file raise from the fetch that reads its last
        rows, as the whole-file read did, including a fetch of exactly the file's rows.
        Prevents them from passing silently: every row of the file has been read by then, so
        its batches are not otherwise read to the end, and the caller may close without
        fetching again.
        """
        data, _ = _arrow_stream(_record_batches(3, 4, 5))
        # The end-of-stream marker that follows the last batch, overwritten
        body = lz4.frame.compress(data[:-8] + b"\x01\x02\x03\x04\x05\x06\x07\x08")
        fetches = {
            "all rows": lambda queue: queue.remaining_rows(),
            "exactly the file's rows": lambda queue: queue.next_n_rows(12),
        }
        for name, fetch in fetches.items():
            with self.subTest(name):
                queue = streaming_queue(_response(body), row_count=12, lz4_compressed=True)
                with pytest.raises(RuntimeError) as raised:
                    fetch(queue)
                assert (
                    raised.value.args[0]
                    == "Failure to convert arrow based file to arrow table"
                )

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_next_n_rows_0_rows(self, mock_create_next_table):
        mock_create_next_table.return_value = self.make_arrow_table()
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        assert queue.table_row_index == 0

        result = queue.next_n_rows(0)
        assert result.num_rows == 0
        assert queue.table_row_index == 0

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_next_n_rows_partial_table(self, mock_create_next_table):
        mock_create_next_table.return_value = self.make_arrow_table()
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        assert queue.table_row_index == 0

        result = queue.next_n_rows(3)
        assert result.num_rows == 3
        assert queue.table_row_index == 3
        assert result == self.make_arrow_table()[:3]

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_next_n_rows_more_than_one_table(self, mock_create_next_table):
        mock_create_next_table.return_value = self.make_arrow_table()
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        assert queue.table_row_index == 0

        result = queue.next_n_rows(7)
        assert result.num_rows == 7
        assert queue.table_row_index == 3
        assert (
            result
            == pyarrow.concat_tables(
                [self.make_arrow_table(), self.make_arrow_table()],promote_options="default"
            )[:7]
        )

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_next_n_rows_only_one_table_returned(self, mock_create_next_table):
        mock_create_next_table.side_effect = [self.make_arrow_table(), None]
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        assert queue.table_row_index == 0

        result = queue.next_n_rows(7)
        assert result.num_rows == 4
        assert result == self.make_arrow_table()

    @patch(
        "databricks.sql.utils.ThriftCloudFetchQueue._create_next_table",
        return_value=None,
    )
    def test_next_n_rows_empty_table(self, mock_create_next_table):
        schema_bytes = self.get_schema_bytes()
        # Create description that matches the 4-column schema
        description = [("col0", "uint32"), ("col1", "uint32"), ("col2", "uint32"), ("col3", "uint32")]
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table is None

        result = queue.next_n_rows(100)
        mock_create_next_table.assert_called()
        assert result == pyarrow.ipc.open_stream(bytearray(schema_bytes)).read_all()

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_remaining_rows_empty_table_fully_returned(self, mock_create_next_table):
        mock_create_next_table.side_effect = [self.make_arrow_table(), None, 0]
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        queue.table_row_index = 4

        result = queue.remaining_rows()
        assert result.num_rows == 0
        assert result == self.make_arrow_table()[0:0]

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_remaining_rows_partial_table_fully_returned(self, mock_create_next_table):
        mock_create_next_table.side_effect = [self.make_arrow_table(), None]
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        queue.table_row_index = 2

        result = queue.remaining_rows()
        assert result.num_rows == 2
        assert result == self.make_arrow_table()[2:]

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_remaining_rows_one_table_fully_returned(self, mock_create_next_table):
        mock_create_next_table.side_effect = [self.make_arrow_table(), None]
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        assert queue.table_row_index == 0

        result = queue.remaining_rows()
        assert result.num_rows == 4
        assert result == self.make_arrow_table()

    @patch("databricks.sql.utils.ThriftCloudFetchQueue._create_next_table")
    def test_remaining_rows_multiple_tables_fully_returned(
        self, mock_create_next_table
    ):
        mock_create_next_table.side_effect = [
            self.make_arrow_table(),
            self.make_arrow_table(),
            None,
        ]
        schema_bytes, description = MagicMock(), MagicMock()
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table == self.make_arrow_table()
        assert queue.table.num_rows == 4
        queue.table_row_index = 3

        result = queue.remaining_rows()
        assert mock_create_next_table.call_count == 3
        assert result.num_rows == 5
        assert (
            result
            == pyarrow.concat_tables(
                [self.make_arrow_table(), self.make_arrow_table()], promote_options="default"
            )[3:]
        )

    @patch(
        "databricks.sql.utils.ThriftCloudFetchQueue._create_next_table",
        return_value=None,
    )
    def test_remaining_rows_empty_table(self, mock_create_next_table):
        schema_bytes = self.get_schema_bytes()
        # Create description that matches the 4-column schema
        description = [("col0", "uint32"), ("col1", "uint32"), ("col2", "uint32"), ("col3", "uint32")]
        queue = self.create_queue(schema_bytes=schema_bytes, description=description)
        assert queue.table is None

        result = queue.remaining_rows()
        assert result == pyarrow.ipc.open_stream(bytearray(schema_bytes)).read_all()
