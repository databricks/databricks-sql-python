from collections import OrderedDict
from decimal import Decimal
from io import BytesIO
import itertools
import logging
import unittest
import pytest
from unittest.mock import patch, MagicMock, Mock, sentinel
from ssl import CERT_NONE, CERT_REQUIRED
from urllib3 import HTTPSConnectionPool

try:
    import pyarrow
except ImportError:
    pyarrow = None
import databricks.sql
from databricks.sql import utils
from databricks.sql.types import SSLOptions
from databricks.sql.thrift_api.TCLIService import ttypes
from databricks.sql import *
from databricks.sql.auth.authenticators import AuthProvider
from databricks.sql.backend.thrift_backend import ThriftDatabricksClient
from databricks.sql.result_set import ResultSet, ThriftResultSet
from databricks.sql.backend.types import CommandId, CommandState, SessionId, BackendType

try:
    from thrift.protocol import fastbinary  # noqa: F401

    _HAS_THRIFT_FASTBINARY = True
except ImportError:
    _HAS_THRIFT_FASTBINARY = False


def retry_policy_factory():
    return {  # (type, default, min, max)
        "_retry_delay_min": (float, 1, None, None),
        "_retry_delay_max": (float, 60, None, None),
        "_retry_stop_after_attempts_count": (int, 30, None, None),
        "_retry_stop_after_attempts_duration": (float, 900, None, None),
        "_retry_delay_default": (float, 5, 1, 60),
    }


@pytest.mark.parametrize(
    "options",
    [{}, {"escape_catalog_name": False}, {"escape_catalog_name": True}],
    ids=["default", "disabled", "enabled"],
)
@pytest.mark.parametrize(
    "method, rpc_name, filters",
    [
        ("schemas", "GetSchemas", {"schema_name": "schema_%"}),
        (
            "tables",
            "GetTables",
            {
                "schema_name": "schema_%",
                "table_name": "table_%",
                "table_types": ["TABLE"],
            },
        ),
        (
            "columns",
            "GetColumns",
            {
                "schema_name": "schema_%",
                "table_name": "table_%",
                "column_name": "column_%",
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
    options, method, rpc_name, filters, catalog_name, escaped
):
    with (
        patch(
            "databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True
        ) as client_class,
        patch("databricks.sql.result_set.ThriftResultSet"),
        patch.object(
            ThriftDatabricksClient,
            "_handle_execute_response",
            return_value=(Mock(), False),
        ),
    ):
        rpc_client = client_class.return_value
        rpc_client.OpenSession.return_value = ThriftBackendTestSuite.open_session_resp
        rpc = getattr(rpc_client, rpc_name)
        rpc.return_value = Mock(
            status=ThriftBackendTestSuite.okay_status, directResults=None
        )

        with databricks.sql.connect(
            server_hostname="example.cloud.databricks.com",
            http_path="/sql/1.0/warehouses/abc",
            access_token="test-token",
            enable_telemetry=False,
            **options,
        ) as connection:
            cursor = connection.cursor()
            assert (
                getattr(cursor, method)(catalog_name=catalog_name, **filters) is cursor
            )

        request = rpc.call_args.args[0]
        expected = (
            escaped if options.get("escape_catalog_name", False) else catalog_name
        )
        assert request.catalogName == expected
        for arg, value in filters.items():
            thrift_field = {
                "schema_name": "schemaName",
                "table_name": "tableName",
                "column_name": "columnName",
                "table_types": "tableTypes",
            }[arg]
            assert getattr(request, thrift_field) == value


@pytest.mark.skipif(pyarrow is None, reason="PyArrow is not installed")
class ThriftBackendTestSuite(unittest.TestCase):
    okay_status = ttypes.TStatus(statusCode=ttypes.TStatusCode.SUCCESS_STATUS)

    bad_status = ttypes.TStatus(
        statusCode=ttypes.TStatusCode.ERROR_STATUS,
        errorMessage="this is a bad error",
    )

    operation_handle = ttypes.TOperationHandle(
        operationId=ttypes.THandleIdentifier(guid=0x33, secret=0x35),
        operationType=ttypes.TOperationType.EXECUTE_STATEMENT,
    )

    session_handle = ttypes.TSessionHandle(
        sessionId=ttypes.THandleIdentifier(guid=0x36, secret=0x37)
    )

    open_session_resp = ttypes.TOpenSessionResp(
        status=okay_status,
        serverProtocolVersion=ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V4,
        sessionHandle=session_handle,
    )

    metadata_resp = ttypes.TGetResultSetMetadataResp(
        status=okay_status,
        resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET,
        schema=MagicMock(),
    )

    execute_response_types = [
        ttypes.TExecuteStatementResp,
        ttypes.TGetCatalogsResp,
        ttypes.TGetSchemasResp,
        ttypes.TGetTablesResp,
        ttypes.TGetColumnsResp,
    ]

    def test_make_request_checks_thrift_status_code(self):
        mock_response = Mock()
        mock_response.status.statusCode = ttypes.TStatusCode.ERROR_STATUS
        mock_method = Mock()
        mock_method.__name__ = "method name"
        mock_method.return_value = mock_response
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        with self.assertRaises(DatabaseError):
            thrift_backend.make_request(mock_method, Mock())

    def _make_type_desc(self, type):
        return ttypes.TTypeDesc(
            types=[
                ttypes.TTypeEntry(primitiveEntry=ttypes.TPrimitiveTypeEntry(type=type))
            ]
        )

    def _make_fake_thrift_backend(self):
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend._hive_schema_to_arrow_schema = Mock()
        thrift_backend._hive_schema_to_description = Mock()
        thrift_backend._create_arrow_table = MagicMock()
        thrift_backend._create_arrow_table.return_value = (MagicMock(), Mock())
        return thrift_backend

    @patch("databricks.sql.backend.thrift_backend.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_async_result_rowcount(self, tcli_service_class, result_set):
        for state, count, expected_count, polled in [
            (ttypes.TOperationState.FINISHED_STATE, 7, 7, True),
            (ttypes.TOperationState.FINISHED_STATE, 0, 0, True),
            (ttypes.TOperationState.FINISHED_STATE, None, None, True),
            (ttypes.TOperationState.FINISHED_STATE, 7, 7, False),
            (ttypes.TOperationState.RUNNING_STATE, 7, None, False),
        ]:
            with self.subTest(state=state, count=count, polled=polled):
                backend = self._make_fake_thrift_backend()
                backend._poll_for_status = Mock(
                    return_value=ttypes.TGetOperationStatusResp(
                        status=self.okay_status,
                        operationState=state,
                        numModifiedRows=count,
                    )
                )
                backend.make_request = Mock(
                    return_value=Mock(
                        resultSetMetadata=self.metadata_resp,
                        results=sentinel.counter_rows,
                        hasMoreRows=False,
                    )
                )
                cid = CommandId.from_thrift_handle(self.operation_handle)
                if polled:
                    self.assertEqual(
                        backend.get_query_state(cid), CommandState.SUCCEEDED
                    )
                backend.get_execution_result(cid, Mock())

                backend._poll_for_status.assert_called_once_with(cid.to_thrift_handle())
                response = result_set.call_args.kwargs["execute_response"]
                self.assertEqual(response.num_modified_rows, expected_count)
                self.assertIs(
                    result_set.call_args.kwargs["t_row_set"], sentinel.counter_rows
                )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_async_result_checks_status_before_fetch(self, tcli_service_class):
        backend = self._make_fake_thrift_backend()
        backend._poll_for_status = Mock(
            return_value=ttypes.TGetOperationStatusResp(
                status=self.okay_status,
                operationState=ttypes.TOperationState.ERROR_STATE,
                errorMessage="async operation failed",
            )
        )
        backend.make_request = Mock()
        cid = CommandId.from_thrift_handle(self.operation_handle)

        with self.assertRaises(ServerOperationError):
            backend.get_execution_result(cid, Mock())

        backend.make_request.assert_not_called()

    def test_hive_schema_to_arrow_schema_preserves_column_names(self):
        columns = [
            ttypes.TColumnDesc(
                columnName="column 1",
                typeDesc=self._make_type_desc(ttypes.TTypeId.INT_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="column 2",
                typeDesc=self._make_type_desc(ttypes.TTypeId.INT_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="column 2",
                typeDesc=self._make_type_desc(ttypes.TTypeId.INT_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="", typeDesc=self._make_type_desc(ttypes.TTypeId.INT_TYPE)
            ),
        ]

        t_table_schema = ttypes.TTableSchema(columns)
        arrow_schema = ThriftDatabricksClient._hive_schema_to_arrow_schema(
            t_table_schema
        )

        self.assertEqual(arrow_schema.field(0).name, "column 1")
        self.assertEqual(arrow_schema.field(1).name, "column 2")
        self.assertEqual(arrow_schema.field(2).name, "column 2")
        self.assertEqual(arrow_schema.field(3).name, "")

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_bad_protocol_versions_are_rejected(self, tcli_service_client_cass):
        t_http_client_instance = tcli_service_client_cass.return_value
        bad_protocol_versions = [
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V1,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V2,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V3,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V4,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V5,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V7,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V8,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V9,
            ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
            ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V1,
        ]

        for protocol_version in bad_protocol_versions:
            t_http_client_instance.OpenSession.return_value = ttypes.TOpenSessionResp(
                status=self.okay_status, serverProtocolVersion=protocol_version
            )

            with self.assertRaises(OperationalError) as cm:
                thrift_backend = self._make_fake_thrift_backend()
                thrift_backend.open_session({}, None, None)

            self.assertIn(
                "expected server to use a protocol version", str(cm.exception)
            )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_okay_protocol_versions_succeed(self, tcli_service_client_cass):
        t_http_client_instance = tcli_service_client_cass.return_value
        good_protocol_versions = [
            ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V2,
            ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V3,
            ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V4,
        ]

        for protocol_version in good_protocol_versions:
            t_http_client_instance.OpenSession.return_value = ttypes.TOpenSessionResp(
                status=self.okay_status,
                serverProtocolVersion=protocol_version,
                sessionHandle=self.session_handle,
            )

            thrift_backend = self._make_fake_thrift_backend()
            thrift_backend.open_session({}, None, None)

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_headers_are_set(self, t_http_client_class):
        ThriftDatabricksClient(
            "foo",
            123,
            "bar",
            [("header", "value")],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        t_http_client_class.return_value.setCustomHeaders.assert_called_with(
            {"header": "value"}
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_binary_protocol_preserves_unbounded_string_and_container_limits(
        self, t_http_client_class
    ):
        """thrift>=0.25.0 changed TBinaryProtocol's default string_length_limit
        from unbounded (None) to ~15.6 MiB (DEFAULT_STRING_LENGTH_LIMIT) as part
        of its CVE-2026-85494 fix. The connector must pass these limits through
        explicitly so a thrift upgrade cannot silently cap -- or regress -- the
        size of result data (e.g. inline Arrow batches) it can read, since the
        connector already governs its own result size via buffer_size_bytes.
        """
        import thrift.protocol.TBinaryProtocol

        with patch(
            "thrift.protocol.TBinaryProtocol.TBinaryProtocolAccelerated"
        ) as mock_protocol_class:
            ThriftDatabricksClient(
                "foo",
                123,
                "bar",
                [],
                auth_provider=AuthProvider(),
                ssl_options=SSLOptions(),
                http_client=MagicMock(),
            )

        _, kwargs = mock_protocol_class.call_args
        self.assertIsNone(kwargs.get("string_length_limit"))
        self.assertIsNone(kwargs.get("container_length_limit"))

    def test_binary_protocol_reads_result_larger_than_thrift_default_limit(self):
        """Guard against relying on thrift's new (>=0.25.0) default
        string_length_limit of ~15.6 MiB, which is smaller than the
        connector's own DEFAULT_RESULT_BUFFER_SIZE_BYTES (100 MiB). A field
        larger than thrift's default limit, but within the connector's own
        result-size bound, must still read successfully.
        """
        from thrift.transport import TTransport
        from thrift.protocol import TBinaryProtocol

        from databricks.sql.backend.thrift_backend import (
            THRIFT_BINARY_PROTOCOL_STRING_LENGTH_LIMIT,
            THRIFT_BINARY_PROTOCOL_CONTAINER_LENGTH_LIMIT,
        )

        oversized_payload = b"x" * (
            20 * 1024 * 1024
        )  # 20 MiB > thrift's ~15.6 MiB default

        write_buffer = TTransport.TMemoryBuffer()
        TBinaryProtocol.TBinaryProtocol(write_buffer).writeBinary(oversized_payload)

        read_buffer = TTransport.TMemoryBuffer(write_buffer.getvalue())
        protocol = TBinaryProtocol.TBinaryProtocol(
            read_buffer,
            string_length_limit=THRIFT_BINARY_PROTOCOL_STRING_LENGTH_LIMIT,
            container_length_limit=THRIFT_BINARY_PROTOCOL_CONTAINER_LENGTH_LIMIT,
        )

        self.assertEqual(protocol.readBinary(), oversized_payload)

    @staticmethod
    def _http_client_with_reply(reply_bytes):
        """A real THttpClient whose connection pool streams ``reply_bytes``."""
        from databricks.sql.auth.thrift_http_client import THttpClient

        http_client = THttpClient(
            auth_provider=Mock(),
            uri_or_host="https://example.com/cliservice",
            ssl_options=SSLOptions(),
        )
        http_client.setCustomHeaders({"User-Agent": "test"})
        http_client.open()
        mock_resp = Mock(status=200, reason="OK", headers={})
        mock_resp.read.side_effect = BytesIO(reply_bytes).read
        http_client._THttpClient__pool = Mock()
        http_client._THttpClient__pool.request.return_value = mock_resp
        return http_client, mock_resp

    @staticmethod
    def _fetch_results_reply(batches):
        """Wire bytes of a FetchResults REPLY carrying inline Arrow ``batches``."""
        from thrift.protocol import TBinaryProtocol
        from thrift.transport import TTransport
        from databricks.sql.thrift_api.TCLIService import TCLIService

        resp = ttypes.TFetchResultsResp(
            status=ttypes.TStatus(statusCode=ttypes.TStatusCode.SUCCESS_STATUS),
            hasMoreRows=False,
            results=ttypes.TRowSet(
                startRowOffset=0,
                rows=[],
                arrowBatches=[
                    ttypes.TSparkArrowBatch(batch=batch, rowCount=1)
                    for batch in batches
                ],
            ),
        )
        reply = TTransport.TMemoryBuffer()
        reply_proto = TBinaryProtocol.TBinaryProtocol(reply)
        reply_proto.writeMessageBegin("FetchResults", 2, 0)  # REPLY
        TCLIService.FetchResults_result(success=resp).write(reply_proto)
        reply_proto.writeMessageEnd()
        return reply.getvalue()

    @staticmethod
    def _fetch_results_req():
        op_handle = ttypes.TOperationHandle(
            operationId=ttypes.THandleIdentifier(guid=b"g" * 16, secret=b"s" * 16),
            operationType=ttypes.TOperationType.EXECUTE_STATEMENT,
            hasResultSet=True,
        )
        return ttypes.TFetchResultsReq(
            operationHandle=op_handle, orientation=0, maxRows=1
        )

    @staticmethod
    def _protocol_client(http_client, protocol_class):
        from databricks.sql.thrift_api.TCLIService import TCLIService
        from databricks.sql.backend.thrift_backend import (
            THRIFT_BINARY_PROTOCOL_STRING_LENGTH_LIMIT,
            THRIFT_BINARY_PROTOCOL_CONTAINER_LENGTH_LIMIT,
        )

        protocol = protocol_class(
            http_client,
            string_length_limit=THRIFT_BINARY_PROTOCOL_STRING_LENGTH_LIMIT,
            container_length_limit=THRIFT_BINARY_PROTOCOL_CONTAINER_LENGTH_LIMIT,
        )
        return protocol, TCLIService.Client(protocol)

    @staticmethod
    def _protocol_classes():
        """The C-accelerated protocol the backend uses, and the pure-Python
        protocol it falls back to when thrift's C extension isn't built."""
        from thrift.protocol import TBinaryProtocol

        return (
            TBinaryProtocol.TBinaryProtocolAccelerated,
            TBinaryProtocol.TBinaryProtocol,
        )

    def test_http_client_reads_reply_in_chunks(self):
        """The reply is pulled from urllib3 in a few chunk-sized reads: not one
        read per field, and never the whole body at once. Includes a field
        larger than a chunk and than thrift's ~15.6 MiB default limit."""
        from thrift.transport import TTransport

        small = [bytes([i % 256]) * 1000 for i in range(3000)]
        big = b"x" * (20 * 1024 * 1024)
        reply = self._fetch_results_reply(small + [big])
        for protocol_class in self._protocol_classes():
            with self.subTest(protocol=protocol_class.__name__):
                http_client, mock_resp = self._http_client_with_reply(reply)
                self.assertIsInstance(http_client, TTransport.CReadableTransport)
                _, client = self._protocol_client(http_client, protocol_class)

                result = client.FetchResults(self._fetch_results_req())

                self.assertEqual(
                    [b.batch for b in result.results.arrowBatches], small + [big]
                )
                read_sizes = [c.args[0] for c in mock_resp.read.call_args_list]
                self.assertLess(len(read_sizes), 10)
                self.assertLessEqual(max(read_sizes), len(big))

    @unittest.skipUnless(
        _HAS_THRIFT_FASTBINARY, "thrift C extension (fastbinary) not built"
    )
    def test_http_client_reply_is_decoded_by_thrift_c_extension(self):
        """TBinaryProtocolAccelerated silently falls back to pure Python without
        fastbinary, so assert the C decoder actually ran on the streamed body."""
        from thrift.protocol import TBinaryProtocol

        batch = b"x" * (20 * 1024 * 1024)
        http_client, _ = self._http_client_with_reply(
            self._fetch_results_reply([batch])
        )
        protocol, client = self._protocol_client(
            http_client, TBinaryProtocol.TBinaryProtocolAccelerated
        )
        protocol._fast_decode = Mock(wraps=protocol._fast_decode)

        result = client.FetchResults(self._fetch_results_req())

        self.assertEqual(result.results.arrowBatches[0].batch, batch)
        protocol._fast_decode.assert_called()

    def test_http_client_decodes_reply_from_short_urllib3_reads(self):
        """urllib3 may return fewer bytes than asked for; a field spanning many
        short reads must still be assembled correctly."""
        small = [bytes([i % 256]) * 1000 for i in range(300)]
        big = b"y" * (4 * 1024 * 1024)
        reply = self._fetch_results_reply(small + [big])
        for protocol_class in self._protocol_classes():
            with self.subTest(protocol=protocol_class.__name__):
                http_client, mock_resp = self._http_client_with_reply(b"")
                stream = BytesIO(reply)
                mock_resp.read.side_effect = lambda amt: stream.read(min(amt, 65536))
                _, client = self._protocol_client(http_client, protocol_class)

                result = client.FetchResults(self._fetch_results_req())

                self.assertEqual(
                    [b.batch for b in result.results.arrowBatches], small + [big]
                )

    def test_http_client_truncated_reply_raises_eof(self):
        reply = self._fetch_results_reply([b"x" * 100])
        for protocol_class in self._protocol_classes():
            with self.subTest(protocol=protocol_class.__name__):
                http_client, _ = self._http_client_with_reply(reply[:40])
                _, client = self._protocol_client(http_client, protocol_class)
                with self.assertRaises(EOFError):
                    client.FetchResults(self._fetch_results_req())

    @patch("time.sleep")
    def test_truncated_503_reply_is_retried(self, mock_sleep):
        """A 503 whose body is cut short must still reach the status-based retry.
        urllib3 1.26 raises on an unbounded read() of a truncated body, but not on
        read(amt), so the body must only be read in bounded chunks."""
        import urllib3

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [("User-Agent", "test")],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _enable_v3_retries=False,
        )
        truncated_body = BytesIO(b"<html>Service Unavail")

        def urllib3_1_26_read(amt=None):
            if amt is None:
                raise urllib3.exceptions.ProtocolError("IncompleteRead")
            return truncated_body.read(amt)

        unavailable = Mock(status=503, reason="", headers={"Retry-After": "1"})
        unavailable.read.side_effect = urllib3_1_26_read
        ok = Mock(status=200, reason="OK", headers={})
        ok.read.side_effect = BytesIO(self._fetch_results_reply([b"x" * 100])).read
        pool = thrift_backend._transport._THttpClient__pool = Mock()
        pool.request.side_effect = [unavailable, ok]

        result = thrift_backend.make_request(
            thrift_backend._client.FetchResults, self._fetch_results_req()
        )

        self.assertEqual(result.results.arrowBatches[0].batch, b"x" * 100)
        self.assertEqual(pool.request.call_count, 2)

    def test_reply_buffer_is_released_after_successful_make_request(self):
        """make_request closes the transport on success too, so the last chunk
        of the reply is not kept on the connection after it has been decoded."""
        batch = b"x" * (1024 * 1024)
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [("User-Agent", "test")],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        mock_resp = Mock(status=200, reason="OK", headers={})
        mock_resp.read.side_effect = BytesIO(self._fetch_results_reply([batch])).read
        thrift_backend._transport._THttpClient__pool = Mock()
        thrift_backend._transport._THttpClient__pool.request.return_value = mock_resp

        result = thrift_backend.make_request(
            thrift_backend._client.FetchResults, self._fetch_results_req()
        )

        self.assertEqual(result.results.arrowBatches[0].batch, batch)
        self.assertEqual(thrift_backend._transport.cstringio_buf.getvalue(), b"")

    def test_deeply_nested_native_parameter_is_sent(self):
        """Requests are encoded in pure Python as before: thrift's C encoder rejects
        a native array nested 62+ levels once wrapped in ExecuteStatement_args.
        Sends the full RPC through make_request and checks the bytes on the wire.
        The protocol type checks also hold where fastbinary isn't built."""
        from thrift.protocol import TBinaryProtocol
        from thrift.transport import TTransport
        from databricks.sql.parameters import native
        from databricks.sql.thrift_api.TCLIService import TCLIService

        value = 1
        for _ in range(63):
            value = [value]
        req = ttypes.TExecuteStatementReq(
            sessionHandle=ttypes.TSessionHandle(
                sessionId=ttypes.THandleIdentifier(guid=b"g" * 16, secret=b"s" * 16)
            ),
            statement="SELECT ?",
            parameters=[native.ArrayParameter(value=value).as_tspark_param(False)],
        )

        def rpc(name, message_type, args):
            buf = TTransport.TMemoryBuffer()
            proto = TBinaryProtocol.TBinaryProtocol(buf)
            proto.writeMessageBegin(name, message_type, 0)
            args.write(proto)
            proto.writeMessageEnd()
            return buf.getvalue()

        reply = rpc(
            "ExecuteStatement",
            2,  # REPLY
            TCLIService.ExecuteStatement_result(
                success=ttypes.TExecuteStatementResp(
                    status=ttypes.TStatus(statusCode=ttypes.TStatusCode.SUCCESS_STATUS)
                )
            ),
        )
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [("User-Agent", "test")],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        self.assertIsInstance(
            thrift_backend._client._iprot, TBinaryProtocol.TBinaryProtocolAccelerated
        )
        self.assertNotIsInstance(
            thrift_backend._client._oprot, TBinaryProtocol.TBinaryProtocolAccelerated
        )
        ok = Mock(status=200, reason="OK", headers={})
        ok.read.side_effect = BytesIO(reply).read
        pool = thrift_backend._transport._THttpClient__pool = Mock()
        pool.request.return_value = ok

        thrift_backend.make_request(thrift_backend._client.ExecuteStatement, req)

        self.assertEqual(
            pool.request.call_args.kwargs["body"],
            rpc("ExecuteStatement", 1, TCLIService.ExecuteStatement_args(req=req)),
        )

    @patch("databricks.sql.backend.thrift_backend.unsafe_logger")
    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_unsafe_logger_formats_payloads_lazily(
        self, t_http_client_class, mock_unsafe_logger
    ):
        """unsafe_logger is DEBUG-level with only a NullHandler by default, so
        payloads must be passed as %s args rather than pre-formatted strings."""
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        request = Mock()
        response = Mock()
        response.status.statusCode = ttypes.TStatusCode.SUCCESS_STATUS
        method = Mock(return_value=response)
        method.__name__ = "method name"

        thrift_backend.make_request(method, request)

        mock_unsafe_logger.debug.assert_any_call("Sending request: %s", request)
        mock_unsafe_logger.debug.assert_any_call("Received response: %s", response)

    def test_proxy_headers_are_set(self):

        from databricks.sql.common.http_utils import create_basic_proxy_auth_headers
        from urllib.parse import urlparse

        fake_proxy_spec = "https://someuser:somepassword@8.8.8.8:12340"
        parsed_proxy = urlparse(fake_proxy_spec)

        try:
            result = create_basic_proxy_auth_headers(parsed_proxy)
        except TypeError as e:
            assert False

        assert isinstance(result, type(dict()))
        assert isinstance(result.get("proxy-authorization"), type(str()))

    @patch.object(SSLOptions, "_validate_client_identity_file")
    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    @patch("databricks.sql.types.create_default_context")
    def test_tls_cert_args_are_propagated(
        self,
        mock_create_default_context,
        t_http_client_class,
        _mock_validate_client_identity_file,
    ):
        cert_file = "client-cert.pem"
        cert_key_file = "client-key.pem"
        mock_cert_key_password = Mock()
        mock_trusted_ca_file = Mock()

        mock_ssl_options = SSLOptions(
            tls_client_cert_file=cert_file,
            tls_client_cert_key_file=cert_key_file,
            tls_client_cert_key_password=mock_cert_key_password,
            tls_trusted_ca_file=mock_trusted_ca_file,
        )
        mock_ssl_context = mock_ssl_options.create_ssl_context()
        mock_create_default_context.assert_called_once_with(cafile=mock_trusted_ca_file)

        ThriftDatabricksClient(
            "foo",
            123,
            "bar",
            [],
            auth_provider=AuthProvider(),
            ssl_options=mock_ssl_options,
            http_client=MagicMock(),
        )

        mock_ssl_context.load_cert_chain.assert_called_once_with(
            certfile=cert_file,
            keyfile=cert_key_file,
            password=mock_cert_key_password,
        )
        self.assertTrue(mock_ssl_context.check_hostname)
        self.assertEqual(mock_ssl_context.verify_mode, CERT_REQUIRED)
        self.assertEqual(
            t_http_client_class.call_args[1]["ssl_options"], mock_ssl_options
        )

    @patch.object(SSLOptions, "_validate_client_identity_file")
    @patch("databricks.sql.types.create_default_context")
    def test_tls_cert_args_are_used_by_http_client(
        self, mock_create_default_context, _mock_validate_client_identity_file
    ):
        from databricks.sql.auth.thrift_http_client import THttpClient

        cert_file = "client-cert.pem"
        cert_key_file = "client-key.pem"
        mock_cert_key_password = Mock()
        mock_trusted_ca_file = Mock()

        mock_ssl_options = SSLOptions(
            tls_verify=True,
            tls_client_cert_file=cert_file,
            tls_client_cert_key_file=cert_key_file,
            tls_client_cert_key_password=mock_cert_key_password,
            tls_trusted_ca_file=mock_trusted_ca_file,
        )

        http_client = THttpClient(
            auth_provider=None,
            uri_or_host="https://example.com",
            ssl_options=mock_ssl_options,
        )

        self.assertEqual(http_client.scheme, "https")
        self.assertEqual(http_client.certfile, mock_ssl_options.tls_client_cert_file)
        self.assertEqual(http_client.keyfile, mock_ssl_options.tls_client_cert_key_file)
        self.assertIsNotNone(http_client.certfile)
        mock_create_default_context.assert_called()

        http_client.open()

        conn_pool = http_client._THttpClient__pool
        self.assertIsInstance(conn_pool, HTTPSConnectionPool)
        self.assertEqual(conn_pool.cert_reqs, CERT_REQUIRED)
        self.assertEqual(conn_pool.ca_certs, mock_ssl_options.tls_trusted_ca_file)
        self.assertEqual(conn_pool.cert_file, mock_ssl_options.tls_client_cert_file)
        self.assertEqual(conn_pool.key_file, mock_ssl_options.tls_client_cert_key_file)
        self.assertEqual(
            conn_pool.key_password, mock_ssl_options.tls_client_cert_key_password
        )

    def test_tls_no_verify_is_respected_by_http_client(self):
        from databricks.sql.auth.thrift_http_client import THttpClient

        http_client = THttpClient(
            auth_provider=None,
            uri_or_host="https://example.com",
            ssl_options=SSLOptions(tls_verify=False),
        )
        self.assertEqual(http_client.scheme, "https")

        http_client.open()

        conn_pool = http_client._THttpClient__pool
        self.assertIsInstance(conn_pool, HTTPSConnectionPool)
        self.assertEqual(conn_pool.cert_reqs, CERT_NONE)

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    @patch("databricks.sql.types.create_default_context")
    def test_tls_no_verify_is_respected(
        self, mock_create_default_context, t_http_client_class
    ):
        mock_ssl_options = SSLOptions(tls_verify=False)
        mock_ssl_context = mock_ssl_options.create_ssl_context()
        mock_create_default_context.assert_called()

        ThriftDatabricksClient(
            "foo",
            123,
            "bar",
            [],
            auth_provider=AuthProvider(),
            ssl_options=mock_ssl_options,
            http_client=MagicMock(),
        )

        self.assertFalse(mock_ssl_context.check_hostname)
        self.assertEqual(mock_ssl_context.verify_mode, CERT_NONE)
        self.assertEqual(
            t_http_client_class.call_args[1]["ssl_options"], mock_ssl_options
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    @patch("databricks.sql.types.create_default_context")
    def test_tls_verify_hostname_is_respected(
        self, mock_create_default_context, t_http_client_class
    ):
        mock_ssl_options = SSLOptions(tls_verify_hostname=False)
        mock_ssl_context = mock_ssl_options.create_ssl_context()
        mock_create_default_context.assert_called()

        ThriftDatabricksClient(
            "foo",
            123,
            "bar",
            [],
            auth_provider=AuthProvider(),
            ssl_options=mock_ssl_options,
            http_client=MagicMock(),
        )

        self.assertFalse(mock_ssl_context.check_hostname)
        self.assertEqual(mock_ssl_context.verify_mode, CERT_REQUIRED)
        self.assertEqual(
            t_http_client_class.call_args[1]["ssl_options"], mock_ssl_options
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_port_and_host_are_respected(self, t_http_client_class):
        ThriftDatabricksClient(
            "hostname",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        self.assertEqual(
            t_http_client_class.call_args[1]["uri_or_host"],
            "https://hostname:123/path_value",
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_host_with_https_does_not_duplicate(self, t_http_client_class):
        ThriftDatabricksClient(
            "https://hostname",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        self.assertEqual(
            t_http_client_class.call_args[1]["uri_or_host"],
            "https://hostname:123/path_value",
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_host_with_trailing_backslash_does_not_duplicate(self, t_http_client_class):
        ThriftDatabricksClient(
            "https://hostname/",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        self.assertEqual(
            t_http_client_class.call_args[1]["uri_or_host"],
            "https://hostname:123/path_value",
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_socket_timeout_is_propagated(self, t_http_client_class):
        ThriftDatabricksClient(
            "hostname",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _socket_timeout=129,
        )
        self.assertEqual(
            t_http_client_class.return_value.setTimeout.call_args[0][0], 129 * 1000
        )
        ThriftDatabricksClient(
            "hostname",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _socket_timeout=0,
        )
        self.assertEqual(t_http_client_class.return_value.setTimeout.call_args[0][0], 0)
        ThriftDatabricksClient(
            "hostname",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        self.assertEqual(
            t_http_client_class.return_value.setTimeout.call_args[0][0], 900 * 1000
        )
        ThriftDatabricksClient(
            "hostname",
            123,
            "path_value",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _socket_timeout=None,
        )
        self.assertEqual(
            t_http_client_class.return_value.setTimeout.call_args[0][0], None
        )

    def test_non_primitive_types_raise_error(self):
        columns = [
            ttypes.TColumnDesc(
                columnName="column 1",
                typeDesc=self._make_type_desc(ttypes.TTypeId.INT_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="column 2",
                typeDesc=ttypes.TTypeDesc(
                    types=[
                        ttypes.TTypeEntry(
                            userDefinedTypeEntry=ttypes.TUserDefinedTypeEntry("foo")
                        )
                    ]
                ),
            ),
        ]

        t_table_schema = ttypes.TTableSchema(columns)
        with self.assertRaises(OperationalError):
            ThriftDatabricksClient._hive_schema_to_arrow_schema(t_table_schema)
        with self.assertRaises(OperationalError):
            ThriftDatabricksClient._hive_schema_to_description(t_table_schema)

    def test_hive_schema_to_description_preserves_column_names_and_types(self):
        # Full coverage of all types is done in integration tests, this is just a
        # canary test
        columns = [
            ttypes.TColumnDesc(
                columnName="column 1",
                typeDesc=self._make_type_desc(ttypes.TTypeId.INT_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="column 2",
                typeDesc=self._make_type_desc(ttypes.TTypeId.BOOLEAN_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="column 2",
                typeDesc=self._make_type_desc(ttypes.TTypeId.MAP_TYPE),
            ),
            ttypes.TColumnDesc(
                columnName="", typeDesc=self._make_type_desc(ttypes.TTypeId.STRUCT_TYPE)
            ),
        ]

        t_table_schema = ttypes.TTableSchema(columns)
        description = ThriftDatabricksClient._hive_schema_to_description(t_table_schema)

        self.assertEqual(
            description,
            [
                ("column 1", "int", None, None, None, None, None),
                ("column 2", "boolean", None, None, None, None, None),
                ("column 2", "map", None, None, None, None, None),
                ("", "struct", None, None, None, None, None),
            ],
        )

    def test_hive_schema_to_description_preserves_scale_and_precision(self):
        columns = [
            ttypes.TColumnDesc(
                columnName="column 1",
                typeDesc=ttypes.TTypeDesc(
                    types=[
                        ttypes.TTypeEntry(
                            primitiveEntry=ttypes.TPrimitiveTypeEntry(
                                type=ttypes.TTypeId.DECIMAL_TYPE,
                                typeQualifiers=ttypes.TTypeQualifiers(
                                    qualifiers={
                                        "precision": ttypes.TTypeQualifierValue(
                                            i32Value=10
                                        ),
                                        "scale": ttypes.TTypeQualifierValue(
                                            i32Value=100
                                        ),
                                    }
                                ),
                            )
                        )
                    ]
                ),
            ),
        ]
        t_table_schema = ttypes.TTableSchema(columns)

        description = ThriftDatabricksClient._hive_schema_to_description(t_table_schema)
        self.assertEqual(
            description,
            [
                ("column 1", "decimal", None, None, 10, 100, None),
            ],
        )

    def test_make_request_checks_status_code(self):
        error_codes = [
            ttypes.TStatusCode.ERROR_STATUS,
            ttypes.TStatusCode.INVALID_HANDLE_STATUS,
        ]
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )

        for code in error_codes:
            mock_error_response = Mock()
            mock_error_response.status.statusCode = code
            mock_error_response.status.errorMessage = "a detailed error message"
            with self.assertRaises(DatabaseError) as cm:
                thrift_backend.make_request(lambda _: mock_error_response, Mock())
            self.assertIn("a detailed error message", str(cm.exception))

        success_codes = [
            ttypes.TStatusCode.SUCCESS_STATUS,
            ttypes.TStatusCode.SUCCESS_WITH_INFO_STATUS,
            ttypes.TStatusCode.STILL_EXECUTING_STATUS,
        ]

        for code in success_codes:
            mock_response = Mock()
            mock_response.status.statusCode = code
            thrift_backend.make_request(lambda _: mock_response, Mock())

    def test_reyden_sqlstate_raises_distinct_marker(self):
        reyden_resp = Mock()
        reyden_resp.status = ttypes.TStatus(
            statusCode=ttypes.TStatusCode.ERROR_STATUS,
            sqlState=ReydenThriftUnsupportedError.SQL_STATE,
            errorMessage="Lakehouse/RT is not supported for Thrift protocol",
        )

        # KP001 on an ERROR_STATUS → the recoverable Reyden marker, but ONLY when
        # detection is enabled (i.e. the OpenSession path).
        with self.assertRaises(ReydenThriftUnsupportedError):
            ThriftDatabricksClient._check_response_for_error(
                reyden_resp, detect_reyden=True
            )

        # The same KP001 on any other RPC (detect_reyden=False, the default) is a
        # generic DatabaseError — the marker is scoped to OpenSession so recovery
        # never has to handle it elsewhere.
        with self.assertRaises(DatabaseError) as cm:
            ThriftDatabricksClient._check_response_for_error(
                reyden_resp, detect_reyden=False
            )
        self.assertNotIsInstance(cm.exception, ReydenThriftUnsupportedError)

        # Any other sqlState on an ERROR_STATUS is never the marker, even on the
        # OpenSession path.
        other_resp = Mock()
        other_resp.status = ttypes.TStatus(
            statusCode=ttypes.TStatusCode.ERROR_STATUS,
            sqlState="42000",
            errorMessage="a syntax error",
        )
        with self.assertRaises(DatabaseError) as cm:
            ThriftDatabricksClient._check_response_for_error(
                other_resp, detect_reyden=True
            )
        self.assertNotIsInstance(cm.exception, ReydenThriftUnsupportedError)

    def test_reyden_detection_wired_only_for_open_session(self):
        # make_request enables Reyden detection based on the RPC method name, so
        # a KP001 from OpenSession maps to the marker while the same status from
        # any other RPC stays a generic DatabaseError.
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        reyden_resp = Mock()
        reyden_resp.status = ttypes.TStatus(
            statusCode=ttypes.TStatusCode.ERROR_STATUS,
            sqlState=ReydenThriftUnsupportedError.SQL_STATE,
            errorMessage="Lakehouse/RT is not supported for Thrift protocol",
        )

        # make_request keys detection off method.__name__.
        def OpenSession(_):
            return reyden_resp

        def ExecuteStatement(_):
            return reyden_resp

        with self.assertRaises(ReydenThriftUnsupportedError):
            thrift_backend.make_request(OpenSession, Mock())

        with self.assertRaises(DatabaseError) as cm:
            thrift_backend.make_request(ExecuteStatement, Mock())
        self.assertNotIsInstance(cm.exception, ReydenThriftUnsupportedError)

    def test_handle_execute_response_checks_operation_state_in_direct_results(self):
        for resp_type in self.execute_response_types:
            with self.subTest(resp_type=resp_type):
                t_execute_resp = resp_type(
                    status=self.okay_status,
                    directResults=ttypes.TSparkDirectResults(
                        operationStatus=ttypes.TGetOperationStatusResp(
                            status=self.okay_status,
                            operationState=ttypes.TOperationState.ERROR_STATE,
                            errorMessage="some information about the error",
                        ),
                        resultSetMetadata=None,
                        resultSet=None,
                        closeOperation=None,
                    ),
                    operationHandle=self.operation_handle,
                )
                thrift_backend = ThriftDatabricksClient(
                    "foobar",
                    443,
                    "path",
                    [],
                    auth_provider=AuthProvider(),
                    ssl_options=SSLOptions(),
                    http_client=MagicMock(),
                )

                with self.assertRaises(DatabaseError) as cm:
                    thrift_backend._handle_execute_response(t_execute_resp, Mock())
                self.assertIn("some information about the error", str(cm.exception))

    @patch(
        "databricks.sql.utils.ThriftResultSetQueueFactory.build_queue",
        return_value=Mock(),
    )
    def test_handle_execute_response_sets_compression_in_direct_results(
        self, build_queue
    ):
        for resp_type in self.execute_response_types:
            lz4Compressed = Mock()
            resultSet = MagicMock()
            resultSet.results.startRowOffset = 0
            t_execute_resp = resp_type(
                status=Mock(),
                operationHandle=Mock(),
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=ttypes.TGetOperationStatusResp(
                        status=self.okay_status,
                        operationState=ttypes.TOperationState.FINISHED_STATE,
                    ),
                    resultSetMetadata=ttypes.TGetResultSetMetadataResp(
                        status=self.okay_status,
                        resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET,
                        schema=MagicMock(),
                        arrowSchema=MagicMock(),
                        lz4Compressed=lz4Compressed,
                    ),
                    resultSet=resultSet,
                    closeOperation=None,
                ),
            )
            thrift_backend = ThriftDatabricksClient(
                "foobar",
                443,
                "path",
                [],
                auth_provider=AuthProvider(),
                ssl_options=SSLOptions(),
                http_client=MagicMock(),
            )

            execute_response, _ = thrift_backend._handle_execute_response(
                t_execute_resp, Mock()
            )
            self.assertEqual(execute_response.lz4_compressed, lz4Compressed)

    @patch(
        "databricks.sql.utils.ThriftResultSetQueueFactory.build_queue",
        return_value=Mock(),
    )
    def test_handle_execute_response_reads_num_modified_rows_from_direct_results(
        self, build_queue
    ):
        """DML (INSERT/UPDATE/DELETE/MERGE) surfaces the server's
        numModifiedRows on ExecuteResponse so it can flow to cursor.rowcount."""
        for resp_type in self.execute_response_types:
            resultSet = MagicMock()
            resultSet.results.startRowOffset = 0
            t_execute_resp = resp_type(
                status=Mock(),
                operationHandle=Mock(),
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=ttypes.TGetOperationStatusResp(
                        status=self.okay_status,
                        operationState=ttypes.TOperationState.FINISHED_STATE,
                        numModifiedRows=42,
                    ),
                    resultSetMetadata=ttypes.TGetResultSetMetadataResp(
                        status=self.okay_status,
                        resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET,
                        schema=MagicMock(),
                        arrowSchema=MagicMock(),
                    ),
                    resultSet=resultSet,
                    closeOperation=None,
                ),
            )
            thrift_backend = ThriftDatabricksClient(
                "foobar",
                443,
                "path",
                [],
                auth_provider=AuthProvider(),
                ssl_options=SSLOptions(),
                http_client=MagicMock(),
            )

            execute_response, _ = thrift_backend._handle_execute_response(
                t_execute_resp, Mock()
            )
            self.assertEqual(execute_response.num_modified_rows, 42)

    @patch(
        "databricks.sql.utils.ThriftResultSetQueueFactory.build_queue",
        return_value=Mock(),
    )
    def test_handle_execute_response_num_modified_rows_none_for_select(
        self, build_queue
    ):
        """SELECT (and statements the server doesn't report a count for) leave
        num_modified_rows as None so cursor.rowcount stays at its -1 default."""
        for resp_type in self.execute_response_types:
            resultSet = MagicMock()
            resultSet.results.startRowOffset = 0
            t_execute_resp = resp_type(
                status=Mock(),
                operationHandle=Mock(),
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=ttypes.TGetOperationStatusResp(
                        status=self.okay_status,
                        operationState=ttypes.TOperationState.FINISHED_STATE,
                        numModifiedRows=None,
                    ),
                    resultSetMetadata=ttypes.TGetResultSetMetadataResp(
                        status=self.okay_status,
                        resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET,
                        schema=MagicMock(),
                        arrowSchema=MagicMock(),
                    ),
                    resultSet=resultSet,
                    closeOperation=None,
                ),
            )
            thrift_backend = ThriftDatabricksClient(
                "foobar",
                443,
                "path",
                [],
                auth_provider=AuthProvider(),
                ssl_options=SSLOptions(),
                http_client=MagicMock(),
            )

            execute_response, _ = thrift_backend._handle_execute_response(
                t_execute_resp, Mock()
            )
            self.assertIsNone(execute_response.num_modified_rows)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_handle_execute_response_checks_operation_state_in_polls(
        self, tcli_service_class
    ):
        tcli_service_instance = tcli_service_class.return_value

        error_resp = ttypes.TGetOperationStatusResp(
            status=self.okay_status,
            operationState=ttypes.TOperationState.ERROR_STATE,
            errorMessage="some information about the error",
        )

        closed_resp = ttypes.TGetOperationStatusResp(
            status=self.okay_status, operationState=ttypes.TOperationState.CLOSED_STATE
        )

        for op_state_resp, exec_resp_type in itertools.product(
            [error_resp, closed_resp], self.execute_response_types
        ):
            with self.subTest(
                op_state_resp=op_state_resp, exec_resp_type=exec_resp_type
            ):
                tcli_service_instance = tcli_service_class.return_value
                t_execute_resp = exec_resp_type(
                    status=self.okay_status,
                    directResults=None,
                    operationHandle=self.operation_handle,
                )

                tcli_service_instance.GetOperationStatus.return_value = op_state_resp
                thrift_backend = ThriftDatabricksClient(
                    "foobar",
                    443,
                    "path",
                    [],
                    auth_provider=AuthProvider(),
                    ssl_options=SSLOptions(),
                    http_client=MagicMock(),
                )

                with self.assertRaises(DatabaseError) as cm:
                    thrift_backend._handle_execute_response(t_execute_resp, Mock())
                if op_state_resp.errorMessage:
                    self.assertIn(op_state_resp.errorMessage, str(cm.exception))

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_get_status_uses_display_message_if_available(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value

        display_message = "simple message"
        diagnostic_info = "diagnostic info"
        t_get_operation_status_resp = ttypes.TGetOperationStatusResp(
            status=self.okay_status,
            operationState=ttypes.TOperationState.ERROR_STATE,
            errorMessage="foo",
            displayMessage=display_message,
            diagnosticInfo=diagnostic_info,
        )

        t_execute_resp = ttypes.TExecuteStatementResp(
            status=self.okay_status,
            directResults=None,
            operationHandle=self.operation_handle,
        )
        tcli_service_instance.GetOperationStatus.return_value = (
            t_get_operation_status_resp
        )
        tcli_service_instance.ExecuteStatement.return_value = t_execute_resp

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        with self.assertRaises(DatabaseError) as cm:
            thrift_backend.execute_command(
                Mock(), Mock(), 100, 100, Mock(), Mock(), Mock()
            )

        self.assertEqual(display_message, str(cm.exception))
        self.assertIn(diagnostic_info, str(cm.exception.message_with_context()))

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_direct_results_uses_display_message_if_available(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value

        display_message = "simple message"
        diagnostic_info = "diagnostic info"
        t_get_operation_status_resp = ttypes.TGetOperationStatusResp(
            status=self.okay_status,
            operationState=ttypes.TOperationState.ERROR_STATE,
            errorMessage="foo",
            displayMessage=display_message,
            diagnosticInfo=diagnostic_info,
        )

        t_execute_resp = ttypes.TExecuteStatementResp(
            status=self.okay_status,
            directResults=ttypes.TSparkDirectResults(
                operationStatus=t_get_operation_status_resp,
                resultSetMetadata=None,
                resultSet=None,
                closeOperation=None,
            ),
            operationHandle=self.operation_handle,
        )

        tcli_service_instance.ExecuteStatement.return_value = t_execute_resp

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        with self.assertRaises(DatabaseError) as cm:
            thrift_backend.execute_command(
                Mock(), Mock(), 100, 100, Mock(), Mock(), Mock()
            )

        self.assertEqual(display_message, str(cm.exception))
        self.assertIn(diagnostic_info, str(cm.exception.message_with_context()))

    def test_handle_execute_response_checks_direct_results_for_error_statuses(self):
        for resp_type in self.execute_response_types:
            resp_1 = resp_type(
                status=self.okay_status,
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=ttypes.TGetOperationStatusResp(
                        status=self.bad_status
                    ),
                    resultSetMetadata=None,
                    resultSet=None,
                    closeOperation=None,
                ),
                operationHandle=self.operation_handle,
            )

            resp_2 = resp_type(
                status=self.okay_status,
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=None,
                    resultSetMetadata=ttypes.TGetResultSetMetadataResp(
                        status=self.bad_status
                    ),
                    resultSet=None,
                    closeOperation=None,
                ),
                operationHandle=self.operation_handle,
            )

            resp_3 = resp_type(
                status=self.okay_status,
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=None,
                    resultSetMetadata=None,
                    resultSet=ttypes.TFetchResultsResp(status=self.bad_status),
                    closeOperation=None,
                ),
                operationHandle=self.operation_handle,
            )

            resp_4 = resp_type(
                status=self.okay_status,
                directResults=ttypes.TSparkDirectResults(
                    operationStatus=None,
                    resultSetMetadata=None,
                    resultSet=None,
                    closeOperation=ttypes.TCloseOperationResp(status=self.bad_status),
                ),
                operationHandle=self.operation_handle,
            )

            for error_resp in [resp_1, resp_2, resp_3, resp_4]:
                with self.subTest(error_resp=error_resp):
                    thrift_backend = ThriftDatabricksClient(
                        "foobar",
                        443,
                        "path",
                        [],
                        auth_provider=AuthProvider(),
                        ssl_options=SSLOptions(),
                        http_client=MagicMock(),
                    )

                    with self.assertRaises(DatabaseError) as cm:
                        thrift_backend._handle_execute_response(error_resp, Mock())
                    self.assertIn("this is a bad error", str(cm.exception))

    @patch("databricks.sql.backend.thrift_backend.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_handle_execute_response_can_handle_without_direct_results(
        self, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value

        for resp_type in self.execute_response_types:
            with self.subTest(resp_type=resp_type):

                execute_resp = resp_type(
                    status=self.okay_status,
                    directResults=None,
                    operationHandle=self.operation_handle,
                )

                op_state_1 = ttypes.TGetOperationStatusResp(
                    status=self.okay_status,
                    operationState=ttypes.TOperationState.RUNNING_STATE,
                )

                op_state_2 = ttypes.TGetOperationStatusResp(
                    status=self.okay_status,
                    operationState=ttypes.TOperationState.PENDING_STATE,
                )

                op_state_3 = ttypes.TGetOperationStatusResp(
                    status=self.okay_status,
                    operationState=ttypes.TOperationState.FINISHED_STATE,
                )

                tcli_service_instance.GetResultSetMetadata.return_value = (
                    self.metadata_resp
                )
                tcli_service_instance.GetOperationStatus.side_effect = [
                    op_state_1,
                    op_state_2,
                    op_state_3,
                ]
                thrift_backend = ThriftDatabricksClient(
                    "foobar",
                    443,
                    "path",
                    [],
                    auth_provider=AuthProvider(),
                    ssl_options=SSLOptions(),
                    http_client=MagicMock(),
                )
                (
                    execute_response,
                    _,
                ) = thrift_backend._handle_execute_response(execute_resp, Mock())
                self.assertEqual(
                    execute_response.status,
                    CommandState.SUCCEEDED,
                )

    def test_handle_execute_response_can_handle_with_direct_results(self):
        result_set_metadata_mock = Mock()

        direct_results_message = ttypes.TSparkDirectResults(
            operationStatus=ttypes.TGetOperationStatusResp(
                status=self.okay_status,
                operationState=ttypes.TOperationState.FINISHED_STATE,
            ),
            resultSetMetadata=result_set_metadata_mock,
            resultSet=Mock(),
            closeOperation=Mock(),
        )

        for resp_type in self.execute_response_types:
            with self.subTest(resp_type=resp_type):
                execute_resp = resp_type(
                    status=self.okay_status,
                    directResults=direct_results_message,
                    operationHandle=self.operation_handle,
                )

                thrift_backend = ThriftDatabricksClient(
                    "foobar",
                    443,
                    "path",
                    [],
                    auth_provider=AuthProvider(),
                    ssl_options=SSLOptions(),
                    http_client=MagicMock(),
                )
                thrift_backend._results_message_to_execute_response = Mock()

                thrift_backend._handle_execute_response(execute_resp, Mock())

                thrift_backend._results_message_to_execute_response.assert_called_with(
                    execute_resp,
                    ttypes.TOperationState.FINISHED_STATE,
                    None,
                )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_use_arrow_schema_if_available(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value
        arrow_schema_mock = MagicMock(name="Arrow schema mock")
        hive_schema_mock = MagicMock(name="Hive schema mock")

        t_get_result_set_metadata_resp = ttypes.TGetResultSetMetadataResp(
            status=self.okay_status,
            resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET,
            schema=hive_schema_mock,
            arrowSchema=arrow_schema_mock,
        )

        t_execute_resp = ttypes.TExecuteStatementResp(
            status=self.okay_status,
            directResults=None,
            operationHandle=self.operation_handle,
        )

        tcli_service_instance.GetResultSetMetadata.return_value = (
            t_get_result_set_metadata_resp
        )
        tcli_service_instance.GetOperationStatus.return_value = (
            ttypes.TGetOperationStatusResp(
                status=self.okay_status,
                operationState=ttypes.TOperationState.FINISHED_STATE,
            )
        )
        thrift_backend = self._make_fake_thrift_backend()
        execute_response, _ = thrift_backend._handle_execute_response(
            t_execute_resp, Mock()
        )

        self.assertEqual(execute_response.arrow_schema_bytes, arrow_schema_mock)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_fall_back_to_hive_schema_if_no_arrow_schema(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value
        hive_schema_mock = MagicMock(name="Hive schema mock")

        hive_schema_req = ttypes.TGetResultSetMetadataResp(
            status=self.okay_status,
            resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET,
            arrowSchema=None,
            schema=hive_schema_mock,
        )

        t_execute_resp = ttypes.TExecuteStatementResp(
            status=self.okay_status,
            directResults=None,
            operationHandle=self.operation_handle,
        )

        tcli_service_instance.GetResultSetMetadata.return_value = hive_schema_req
        tcli_service_instance.GetOperationStatus.return_value = (
            ttypes.TGetOperationStatusResp(
                status=self.okay_status,
                operationState=ttypes.TOperationState.FINISHED_STATE,
            )
        )
        thrift_backend = self._make_fake_thrift_backend()
        _, _ = thrift_backend._handle_execute_response(t_execute_resp, Mock())

        self.assertEqual(
            hive_schema_mock,
            thrift_backend._hive_schema_to_arrow_schema.call_args[0][0],
        )

    @patch(
        "databricks.sql.utils.ThriftResultSetQueueFactory.build_queue",
        return_value=Mock(),
    )
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_handle_execute_response_reads_has_more_rows_in_direct_results(
        self, tcli_service_class, build_queue
    ):
        for has_more_rows, resp_type in itertools.product(
            [True, False], self.execute_response_types
        ):
            with self.subTest(has_more_rows=has_more_rows, resp_type=resp_type):
                tcli_service_instance = tcli_service_class.return_value
                results_mock = Mock()
                results_mock.startRowOffset = 0
                direct_results_message = ttypes.TSparkDirectResults(
                    operationStatus=ttypes.TGetOperationStatusResp(
                        status=self.okay_status,
                        operationState=ttypes.TOperationState.FINISHED_STATE,
                    ),
                    resultSetMetadata=self.metadata_resp,
                    resultSet=ttypes.TFetchResultsResp(
                        status=self.okay_status,
                        hasMoreRows=has_more_rows,
                        results=results_mock,
                    ),
                    closeOperation=Mock(),
                )
                execute_resp = resp_type(
                    status=self.okay_status,
                    directResults=direct_results_message,
                    operationHandle=self.operation_handle,
                )

                tcli_service_instance.GetResultSetMetadata.return_value = (
                    self.metadata_resp
                )
                thrift_backend = self._make_fake_thrift_backend()

                (
                    execute_response,
                    has_more_rows_result,
                ) = thrift_backend._handle_execute_response(execute_resp, Mock())

                self.assertEqual(has_more_rows, has_more_rows_result)

    @patch(
        "databricks.sql.utils.ThriftResultSetQueueFactory.build_queue",
        return_value=Mock(),
    )
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_handle_execute_response_reads_has_more_rows_in_result_response(
        self, tcli_service_class, build_queue
    ):
        for has_more_rows, resp_type in itertools.product(
            [True, False], self.execute_response_types
        ):
            with self.subTest(has_more_rows=has_more_rows, resp_type=resp_type):
                tcli_service_instance = tcli_service_class.return_value
                results_mock = MagicMock()
                results_mock.startRowOffset = 0

                execute_resp = resp_type(
                    status=self.okay_status,
                    directResults=None,
                    operationHandle=self.operation_handle,
                )

                fetch_results_resp = ttypes.TFetchResultsResp(
                    status=self.okay_status,
                    hasMoreRows=has_more_rows,
                    results=results_mock,
                    resultSetMetadata=ttypes.TGetResultSetMetadataResp(
                        resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET
                    ),
                )

                operation_status_resp = ttypes.TGetOperationStatusResp(
                    status=self.okay_status,
                    operationState=ttypes.TOperationState.FINISHED_STATE,
                    errorMessage="some information about the error",
                )

                tcli_service_instance.FetchResults.return_value = fetch_results_resp
                tcli_service_instance.GetOperationStatus.return_value = (
                    operation_status_resp
                )
                tcli_service_instance.GetResultSetMetadata.return_value = (
                    self.metadata_resp
                )
                thrift_backend = self._make_fake_thrift_backend()

                thrift_backend._handle_execute_response(execute_resp, Mock())
                _, has_more_rows_resp, _ = thrift_backend.fetch_results(
                    command_id=Mock(),
                    max_rows=1,
                    max_bytes=1,
                    expected_row_start_offset=0,
                    lz4_compressed=False,
                    arrow_schema_bytes=Mock(),
                    description=Mock(),
                    chunk_id=0,
                )

                self.assertEqual(has_more_rows, has_more_rows_resp)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_arrow_batches_row_count_are_respected(self, tcli_service_class):
        # make some semi-real arrow batches and check the number of rows is correct in the queue
        tcli_service_instance = tcli_service_class.return_value
        t_fetch_results_resp = ttypes.TFetchResultsResp(
            status=self.okay_status,
            hasMoreRows=False,
            results=ttypes.TRowSet(
                startRowOffset=0,
                rows=[],
                arrowBatches=[
                    ttypes.TSparkArrowBatch(batch=bytearray(), rowCount=15)
                    for _ in range(10)
                ],
            ),
            resultSetMetadata=ttypes.TGetResultSetMetadataResp(
                resultFormat=ttypes.TSparkRowSetType.ARROW_BASED_SET
            ),
        )
        tcli_service_instance.FetchResults.return_value = t_fetch_results_resp
        schema = (
            pyarrow.schema(
                [
                    pyarrow.field("column1", pyarrow.int32()),
                    pyarrow.field("column2", pyarrow.string()),
                    pyarrow.field("column3", pyarrow.float64()),
                    pyarrow.field("column3", pyarrow.binary()),
                ]
            )
            .serialize()
            .to_pybytes()
        )

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        arrow_queue, has_more_results, _ = thrift_backend.fetch_results(
            command_id=Mock(),
            max_rows=1,
            max_bytes=1,
            expected_row_start_offset=0,
            lz4_compressed=False,
            arrow_schema_bytes=schema,
            description=MagicMock(),
            chunk_id=0,
        )

        self.assertEqual(arrow_queue.n_valid_rows, 15 * 10)

    @patch("databricks.sql.backend.thrift_backend.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_execute_statement_calls_client_and_handle_execute_response(
        self, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value
        response = Mock()
        tcli_service_instance.ExecuteStatement.return_value = response
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend._handle_execute_response = Mock()
        thrift_backend._handle_execute_response.return_value = (Mock(), Mock())
        cursor_mock = Mock()

        result = thrift_backend.execute_command(
            "foo", Mock(), 100, 200, Mock(), cursor_mock, Mock()
        )
        # Verify the result is a ResultSet
        self.assertEqual(result, mock_result_set.return_value)

        # Check call to client
        req = tcli_service_instance.ExecuteStatement.call_args[0][0]
        get_direct_results = ttypes.TSparkGetDirectResults(maxRows=100, maxBytes=200)
        self.assertEqual(req.getDirectResults, get_direct_results)
        self.assertEqual(req.statement, "foo")
        # Check response handling
        thrift_backend._handle_execute_response.assert_called_with(
            response, cursor_mock
        )

    @patch("databricks.sql.backend.thrift_backend.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_get_catalogs_calls_client_and_handle_execute_response(
        self, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value
        response = Mock()
        tcli_service_instance.GetCatalogs.return_value = response
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend._handle_execute_response = Mock()
        thrift_backend._handle_execute_response.return_value = (Mock(), Mock())
        cursor_mock = Mock()

        result = thrift_backend.get_catalogs(Mock(), 100, 200, cursor_mock)
        # Verify the result is a ResultSet
        self.assertEqual(result, mock_result_set.return_value)

        # Check call to client
        req = tcli_service_instance.GetCatalogs.call_args[0][0]
        get_direct_results = ttypes.TSparkGetDirectResults(maxRows=100, maxBytes=200)
        self.assertEqual(req.getDirectResults, get_direct_results)
        # Check response handling
        thrift_backend._handle_execute_response.assert_called_with(
            response, cursor_mock
        )

    @patch("databricks.sql.result_set.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_get_schemas_calls_client_and_handle_execute_response(
        self, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value
        response = Mock()
        tcli_service_instance.GetSchemas.return_value = response
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend._handle_execute_response = Mock()
        thrift_backend._handle_execute_response.return_value = (Mock(), Mock())
        cursor_mock = Mock()

        result = thrift_backend.get_schemas(
            Mock(),
            100,
            200,
            cursor_mock,
            catalog_name="catalog_pattern",
            schema_name="schema_pattern",
        )
        # Verify the result is a ResultSet
        self.assertEqual(result, mock_result_set.return_value)

        # Check call to client
        req = tcli_service_instance.GetSchemas.call_args[0][0]
        get_direct_results = ttypes.TSparkGetDirectResults(maxRows=100, maxBytes=200)
        self.assertEqual(req.getDirectResults, get_direct_results)
        self.assertEqual(req.catalogName, "catalog_pattern")
        self.assertEqual(req.schemaName, "schema_pattern")
        # Check response handling
        thrift_backend._handle_execute_response.assert_called_with(
            response, cursor_mock
        )

    @patch("databricks.sql.result_set.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_get_tables_calls_client_and_handle_execute_response(
        self, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value
        response = Mock()
        tcli_service_instance.GetTables.return_value = response
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend._handle_execute_response = Mock()
        thrift_backend._handle_execute_response.return_value = (Mock(), Mock())
        cursor_mock = Mock()

        result = thrift_backend.get_tables(
            Mock(),
            100,
            200,
            cursor_mock,
            catalog_name="catalog_pattern",
            schema_name="schema_pattern",
            table_name="table_pattern",
            table_types=["type1", "type2"],
        )
        # Verify the result is a ResultSet
        self.assertEqual(result, mock_result_set.return_value)

        # Check call to client
        req = tcli_service_instance.GetTables.call_args[0][0]
        get_direct_results = ttypes.TSparkGetDirectResults(maxRows=100, maxBytes=200)
        self.assertEqual(req.getDirectResults, get_direct_results)
        self.assertEqual(req.catalogName, "catalog_pattern")
        self.assertEqual(req.schemaName, "schema_pattern")
        self.assertEqual(req.tableName, "table_pattern")
        self.assertEqual(req.tableTypes, ["type1", "type2"])
        # Check response handling
        thrift_backend._handle_execute_response.assert_called_with(
            response, cursor_mock
        )

    @patch("databricks.sql.result_set.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_get_columns_calls_client_and_handle_execute_response(
        self, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value
        response = Mock()
        tcli_service_instance.GetColumns.return_value = response
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend._handle_execute_response = Mock()
        thrift_backend._handle_execute_response.return_value = (Mock(), Mock())
        cursor_mock = Mock()

        result = thrift_backend.get_columns(
            Mock(),
            100,
            200,
            cursor_mock,
            catalog_name="catalog_pattern",
            schema_name="schema_pattern",
            table_name="table_pattern",
            column_name="column_pattern",
        )
        # Verify the result is a ResultSet
        self.assertEqual(result, mock_result_set.return_value)

        # Check call to client
        req = tcli_service_instance.GetColumns.call_args[0][0]
        get_direct_results = ttypes.TSparkGetDirectResults(maxRows=100, maxBytes=200)
        self.assertEqual(req.getDirectResults, get_direct_results)
        self.assertEqual(req.catalogName, "catalog_pattern")
        self.assertEqual(req.schemaName, "schema_pattern")
        self.assertEqual(req.tableName, "table_pattern")
        self.assertEqual(req.columnName, "column_pattern")
        # Check response handling
        thrift_backend._handle_execute_response.assert_called_with(
            response, cursor_mock
        )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_open_session_user_provided_session_id_optional(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value
        tcli_service_instance.OpenSession.return_value = self.open_session_resp

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        thrift_backend.open_session({}, None, None)
        self.assertEqual(len(tcli_service_instance.OpenSession.call_args_list), 1)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_op_handle_respected_in_close_command(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        command_id = CommandId.from_thrift_handle(self.operation_handle)
        thrift_backend.close_command(command_id)
        self.assertEqual(
            tcli_service_instance.CloseOperation.call_args[0][0].operationHandle,
            self.operation_handle,
        )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_session_handle_respected_in_close_session(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        session_id = SessionId.from_thrift_handle(self.session_handle)
        thrift_backend.close_session(session_id)
        self.assertEqual(
            tcli_service_instance.CloseSession.call_args[0][0].sessionHandle,
            self.session_handle,
        )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_non_arrow_non_column_based_set_triggers_exception(
        self, tcli_service_class
    ):
        tcli_service_instance = tcli_service_class.return_value
        results_mock = Mock()
        results_mock.startRowOffset = 0

        execute_statement_resp = ttypes.TExecuteStatementResp(
            status=self.okay_status,
            directResults=None,
            operationHandle=self.operation_handle,
        )

        metadata_resp = ttypes.TGetResultSetMetadataResp(
            status=self.okay_status,
            resultFormat=ttypes.TSparkRowSetType.ROW_BASED_SET,
        )

        operation_status_resp = ttypes.TGetOperationStatusResp(
            status=self.okay_status,
            operationState=ttypes.TOperationState.FINISHED_STATE,
            errorMessage="some information about the error",
        )

        tcli_service_instance.ExecuteStatement.return_value = execute_statement_resp
        tcli_service_instance.GetResultSetMetadata.return_value = metadata_resp
        tcli_service_instance.GetOperationStatus.return_value = operation_status_resp
        thrift_backend = self._make_fake_thrift_backend()

        with self.assertRaises(OperationalError) as cm:
            thrift_backend.execute_command(
                "foo", Mock(), 100, 100, Mock(), Mock(), Mock()
            )
        self.assertIn(
            "Expected results to be in Arrow or column based format", str(cm.exception)
        )

    def test_create_arrow_table_raises_error_for_unsupported_type(self):
        t_row_set = ttypes.TRowSet()
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        with self.assertRaises(OperationalError):
            thrift_backend._create_arrow_table(t_row_set, Mock(), None, Mock())

    @patch(
        "databricks.sql.backend.thrift_backend.convert_arrow_based_set_to_arrow_table"
    )
    @patch(
        "databricks.sql.backend.thrift_backend.convert_column_based_set_to_arrow_table"
    )
    def test_create_arrow_table_calls_correct_conversion_method(
        self, convert_col_mock, convert_arrow_mock
    ):
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        convert_arrow_mock.return_value = (MagicMock(), Mock())
        convert_col_mock.return_value = (MagicMock(), Mock())

        schema = Mock()
        cols = Mock()
        arrow_batches = Mock()
        lz4_compressed = Mock()
        description = Mock()

        t_col_set = ttypes.TRowSet(columns=cols)
        thrift_backend._create_arrow_table(
            t_col_set, lz4_compressed, schema, description
        )
        convert_arrow_mock.assert_not_called()
        convert_col_mock.assert_called_once_with(cols, description)

        t_arrow_set = ttypes.TRowSet(arrowBatches=arrow_batches)
        thrift_backend._create_arrow_table(t_arrow_set, lz4_compressed, schema, Mock())
        convert_arrow_mock.assert_called_once_with(
            arrow_batches, lz4_compressed, schema
        )

    @patch("lz4.frame.decompress")
    @patch("pyarrow.ipc.open_stream")
    def test_convert_arrow_based_set_to_arrow_table(
        self, open_stream_mock, lz4_decompress_mock
    ):
        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )

        lz4_decompress_mock.return_value = bytearray("Testing", "utf-8")

        schema = (
            pyarrow.schema(
                [
                    pyarrow.field("column1", pyarrow.int32()),
                ]
            )
            .serialize()
            .to_pybytes()
        )

        arrow_batches = [
            ttypes.TSparkArrowBatch(batch=bytearray("Testing", "utf-8"), rowCount=1)
            for _ in range(10)
        ]
        utils.convert_arrow_based_set_to_arrow_table(arrow_batches, False, schema)
        lz4_decompress_mock.assert_not_called()

        utils.convert_arrow_based_set_to_arrow_table(arrow_batches, True, schema)
        lz4_decompress_mock.assert_called()

    def test_convert_column_based_set_to_arrow_table_without_nulls(self):
        # Deliberately duplicate the column name to check that dups work
        field_names = ["column1", "column2", "column3", "column3"]
        description = [(name,) for name in field_names]

        t_cols = [
            ttypes.TColumn(i32Val=ttypes.TI32Column(values=[1, 2, 3], nulls=bytes(1))),
            ttypes.TColumn(
                stringVal=ttypes.TStringColumn(
                    values=["s1", "s2", "s3"], nulls=bytes(1)
                )
            ),
            ttypes.TColumn(
                doubleVal=ttypes.TDoubleColumn(values=[1.15, 2.2, 3.3], nulls=bytes(1))
            ),
            ttypes.TColumn(
                binaryVal=ttypes.TBinaryColumn(
                    values=[b"\x11", b"\x22", b"\x33"], nulls=bytes(1)
                )
            ),
        ]

        arrow_table, n_rows = utils.convert_column_based_set_to_arrow_table(
            t_cols, description
        )
        self.assertEqual(n_rows, 3)

        # Check schema, column names and types
        self.assertEqual(arrow_table.field(0).name, "column1")
        self.assertEqual(arrow_table.field(1).name, "column2")
        self.assertEqual(arrow_table.field(2).name, "column3")
        self.assertEqual(arrow_table.field(3).name, "column3")

        self.assertEqual(arrow_table.field(0).type, pyarrow.int32())
        self.assertEqual(arrow_table.field(1).type, pyarrow.string())
        self.assertEqual(arrow_table.field(2).type, pyarrow.float64())
        self.assertEqual(arrow_table.field(3).type, pyarrow.binary())

        # Check data
        self.assertEqual(arrow_table.column(0).to_pylist(), [1, 2, 3])
        self.assertEqual(arrow_table.column(1).to_pylist(), ["s1", "s2", "s3"])
        self.assertEqual(arrow_table.column(2).to_pylist(), [1.15, 2.2, 3.3])
        self.assertEqual(arrow_table.column(3).to_pylist(), [b"\x11", b"\x22", b"\x33"])

    def test_convert_column_based_set_to_arrow_table_with_nulls(self):
        field_names = ["column1", "column2", "column3", "column3"]
        description = [(name,) for name in field_names]

        t_cols = [
            ttypes.TColumn(
                i32Val=ttypes.TI32Column(values=[1, 2, 3], nulls=bytes([1]))
            ),
            ttypes.TColumn(
                stringVal=ttypes.TStringColumn(
                    values=["s1", "s2", "s3"], nulls=bytes([2])
                )
            ),
            ttypes.TColumn(
                doubleVal=ttypes.TDoubleColumn(
                    values=[1.15, 2.2, 3.3], nulls=bytes([4])
                )
            ),
            ttypes.TColumn(
                binaryVal=ttypes.TBinaryColumn(
                    values=[b"\x11", b"\x22", b"\x33"], nulls=bytes([3])
                )
            ),
        ]

        arrow_table, n_rows = utils.convert_column_based_set_to_arrow_table(
            t_cols, description
        )
        self.assertEqual(n_rows, 3)

        # Check data
        self.assertEqual(arrow_table.column(0).to_pylist(), [None, 2, 3])
        self.assertEqual(arrow_table.column(1).to_pylist(), ["s1", None, "s3"])
        self.assertEqual(arrow_table.column(2).to_pylist(), [1.15, 2.2, None])
        self.assertEqual(arrow_table.column(3).to_pylist(), [None, None, b"\x33"])

    def test_convert_column_based_set_to_arrow_table_uses_types_from_col_set(self):
        field_names = ["column1", "column2", "column3", "column3"]
        description = [(name,) for name in field_names]

        t_cols = [
            ttypes.TColumn(i32Val=ttypes.TI32Column(values=[1, 2, 3], nulls=bytes(1))),
            ttypes.TColumn(
                stringVal=ttypes.TStringColumn(
                    values=["s1", "s2", "s3"], nulls=bytes(1)
                )
            ),
            ttypes.TColumn(
                doubleVal=ttypes.TDoubleColumn(values=[1.15, 2.2, 3.3], nulls=bytes(1))
            ),
            ttypes.TColumn(
                binaryVal=ttypes.TBinaryColumn(
                    values=[b"\x11", b"\x22", b"\x33"], nulls=bytes(1)
                )
            ),
        ]

        arrow_table, n_rows = utils.convert_column_based_set_to_arrow_table(
            t_cols, description
        )
        self.assertEqual(n_rows, 3)

        # Check schema, column names and types
        self.assertEqual(arrow_table.field(0).name, "column1")
        self.assertEqual(arrow_table.field(1).name, "column2")
        self.assertEqual(arrow_table.field(2).name, "column3")
        self.assertEqual(arrow_table.field(3).name, "column3")

        self.assertEqual(arrow_table.field(0).type, pyarrow.int32())
        self.assertEqual(arrow_table.field(1).type, pyarrow.string())
        self.assertEqual(arrow_table.field(2).type, pyarrow.float64())
        self.assertEqual(arrow_table.field(3).type, pyarrow.binary())

        # Check data
        self.assertEqual(arrow_table.column(0).to_pylist(), [1, 2, 3])
        self.assertEqual(arrow_table.column(1).to_pylist(), ["s1", "s2", "s3"])
        self.assertEqual(arrow_table.column(2).to_pylist(), [1.15, 2.2, 3.3])
        self.assertEqual(arrow_table.column(3).to_pylist(), [b"\x11", b"\x22", b"\x33"])

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_cancel_command_uses_active_op_handle(self, tcli_service_class):
        tcli_service_instance = tcli_service_class.return_value

        thrift_backend = self._make_fake_thrift_backend()
        # Create a proper CommandId from the existing operation_handle
        command_id = CommandId.from_thrift_handle(self.operation_handle)
        thrift_backend.cancel_command(command_id)

        self.assertEqual(
            tcli_service_instance.CancelOperation.call_args[0][0].operationHandle,
            self.operation_handle,
        )

    def test_handle_execute_response_sets_active_op_handle(self):
        thrift_backend = self._make_fake_thrift_backend()
        thrift_backend._check_direct_results_for_error = Mock()
        thrift_backend._wait_until_command_done = Mock(
            return_value=(ttypes.TOperationState.FINISHED_STATE, Mock())
        )
        thrift_backend._results_message_to_execute_response = Mock()

        # Create a mock response with a real operation handle
        mock_resp = Mock()
        mock_resp.operationHandle = (
            self.operation_handle
        )  # Use the real operation handle from the test class
        mock_cursor = Mock()

        thrift_backend._handle_execute_response(mock_resp, mock_cursor)

        self.assertEqual(
            mock_resp.operationHandle, mock_cursor.active_command_id.to_thrift_handle()
        )

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    @patch(
        "databricks.sql.thrift_api.TCLIService.TCLIService.Client.GetOperationStatus"
    )
    @patch(
        "databricks.sql.backend.thrift_backend._retry_policy",
        new_callable=retry_policy_factory,
    )
    def test_make_request_will_retry_GetOperationStatus(
        self, mock_retry_policy, mock_GetOperationStatus, t_transport_class
    ):

        import thrift, errno
        from databricks.sql.thrift_api.TCLIService.TCLIService import Client
        from databricks.sql.exc import RequestError
        from databricks.sql.utils import NoRetryReason

        this_gos_name = "GetOperationStatus"
        mock_GetOperationStatus.__name__ = this_gos_name
        mock_GetOperationStatus.side_effect = OSError(
            errno.ETIMEDOUT, "Connection timed out"
        )

        protocol = thrift.protocol.TBinaryProtocol.TBinaryProtocol(t_transport_class)
        client = Client(protocol)

        req = ttypes.TGetOperationStatusReq(
            operationHandle=self.operation_handle,
            getProgressUpdate=False,
        )

        EXPECTED_RETRIES = 2

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _retry_stop_after_attempts_count=EXPECTED_RETRIES,
            _retry_delay_default=1,
        )

        with self.assertRaises(RequestError) as cm:
            thrift_backend.make_request(client.GetOperationStatus, req)

        self.assertEqual(
            NoRetryReason.OUT_OF_ATTEMPTS.value, cm.exception.context["no-retry-reason"]
        )
        self.assertEqual(
            f"{EXPECTED_RETRIES}/{EXPECTED_RETRIES}", cm.exception.context["attempt"]
        )

        # Unusual OSError code
        mock_GetOperationStatus.side_effect = OSError(
            errno.EEXIST, "File does not exist"
        )

        with self.assertLogs(
            "databricks.sql.backend.thrift_backend", level=logging.WARNING
        ) as cm:
            with self.assertRaises(RequestError):
                thrift_backend.make_request(client.GetOperationStatus, req)

        # There should be two warning log messages: one for each retry
        self.assertEqual(len(cm.output), EXPECTED_RETRIES)

        # The warnings should be identical
        self.assertEqual(cm.output[1], cm.output[0])

        # The warnings should include this text
        self.assertIn(
            f"{this_gos_name} failed with code {errno.EEXIST} and will attempt to retry",
            cm.output[0],
        )

    @patch(
        "databricks.sql.thrift_api.TCLIService.TCLIService.Client.GetOperationStatus"
    )
    @patch(
        "databricks.sql.backend.thrift_backend._retry_policy",
        new_callable=retry_policy_factory,
    )
    def test_make_request_will_retry_GetOperationStatus_for_http_error(
        self, mock_retry_policy, mock_gos
    ):

        import urllib3.exceptions

        mock_gos.side_effect = urllib3.exceptions.HTTPError("Read timed out")

        import thrift, errno
        from databricks.sql.thrift_api.TCLIService.TCLIService import Client
        from databricks.sql.exc import RequestError
        from databricks.sql.utils import NoRetryReason
        from databricks.sql.auth.thrift_http_client import THttpClient

        this_gos_name = "GetOperationStatus"
        mock_gos.__name__ = this_gos_name

        protocol = thrift.protocol.TBinaryProtocol.TBinaryProtocol(THttpClient)
        client = Client(protocol)

        req = ttypes.TGetOperationStatusReq(
            operationHandle=self.operation_handle,
            getProgressUpdate=False,
        )

        EXPECTED_RETRIES = 2

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _retry_stop_after_attempts_count=EXPECTED_RETRIES,
            _retry_delay_default=1,
        )

        with self.assertRaises(RequestError) as cm:
            thrift_backend.make_request(client.GetOperationStatus, req)

        self.assertEqual(
            NoRetryReason.OUT_OF_ATTEMPTS.value, cm.exception.context["no-retry-reason"]
        )
        self.assertEqual(
            f"{EXPECTED_RETRIES}/{EXPECTED_RETRIES}", cm.exception.context["attempt"]
        )

    @patch("thrift.transport.THttpClient.THttpClient")
    def test_make_request_wont_retry_if_error_code_not_429_or_503(
        self, t_transport_class
    ):
        t_transport_instance = t_transport_class.return_value
        t_transport_instance.code = 430
        t_transport_instance.headers = {"Retry-After": "1"}
        mock_method = Mock()
        mock_method.__name__ = "method name"
        mock_method.side_effect = Exception("This method fails")

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )

        with self.assertRaises(OperationalError) as cm:
            thrift_backend.make_request(mock_method, Mock())

        self.assertIn("This method fails", str(cm.exception.message_with_context()))

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    @patch(
        "databricks.sql.backend.thrift_backend._retry_policy",
        new_callable=retry_policy_factory,
    )
    def test_make_request_will_retry_stop_after_attempts_count_if_retryable(
        self, mock_retry_policy, t_transport_class
    ):
        t_transport_instance = t_transport_class.return_value
        t_transport_instance.code = 429
        t_transport_instance.headers = {"Retry-After": "0"}
        mock_method = Mock()
        mock_method.__name__ = "method name"
        mock_method.side_effect = Exception("This method fails")

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            _retry_stop_after_attempts_count=14,
            _retry_delay_max=0,
            _retry_delay_min=0,
        )

        with self.assertRaises(OperationalError) as cm:
            thrift_backend.make_request(mock_method, Mock())

        self.assertIn("This method fails", cm.exception.message_with_context())
        self.assertIn("14/14", cm.exception.message_with_context())

        self.assertEqual(mock_method.call_count, 14)

    @patch("databricks.sql.auth.thrift_http_client.THttpClient")
    def test_make_request_will_read_error_message_headers_if_set(
        self, t_transport_class
    ):
        t_transport_instance = t_transport_class.return_value
        mock_method = Mock()
        mock_method.__name__ = "method name"
        mock_method.side_effect = Exception("This method fails")

        thrift_backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )

        error_headers = [
            [("x-thriftserver-error-message", "thrift server error message")],
            [("x-databricks-error-or-redirect-message", "databricks error message")],
            [
                ("x-databricks-error-or-redirect-message", "databricks error message"),
                ("x-databricks-reason-phrase", "databricks error reason"),
            ],
            [
                ("x-thriftserver-error-message", "thrift server error message"),
                ("x-databricks-error-or-redirect-message", "databricks error message"),
                ("x-databricks-reason-phrase", "databricks error reason"),
            ],
            [
                ("x-thriftserver-error-message", "thrift server error message"),
                ("x-databricks-error-or-redirect-message", "databricks error message"),
            ],
        ]

        for headers in error_headers:
            t_transport_instance.headers = dict(headers)
            with self.assertRaises(OperationalError) as cm:
                thrift_backend.make_request(mock_method, Mock())

            for header in headers:
                self.assertIn(header[1], str(cm.exception))

    @staticmethod
    def make_table_and_desc(
        height, n_decimal_cols, width, precision, scale, int_constant, decimal_constant
    ):
        int_col = [int_constant for _ in range(height)]
        decimal_col = [decimal_constant for _ in range(height)]
        data = OrderedDict(
            {"col{}".format(i): int_col for i in range(width - n_decimal_cols)}
        )
        decimals = OrderedDict(
            {"col_dec{}".format(i): decimal_col for i in range(n_decimal_cols)}
        )
        data.update(decimals)

        int_desc = [("", "int")] * (width - n_decimal_cols)
        decimal_desc = [
            ("", "decimal", None, None, precision, scale, None)
        ] * n_decimal_cols
        description = int_desc + decimal_desc

        table = pyarrow.Table.from_pydict(data)
        return table, description

    def test_arrow_decimal_conversion(self):
        # Broader tests in DecimalTestSuite
        width = 10
        int_constant = 12345
        precision, scale = 10, 5
        decimal_constant = "1.345"

        for n_decimal_cols in [0, 1, 10]:
            for height in [0, 1, 10]:
                with self.subTest(n_decimal_cols=n_decimal_cols, height=height):
                    table, description = self.make_table_and_desc(
                        height,
                        n_decimal_cols,
                        width,
                        precision,
                        scale,
                        int_constant,
                        decimal_constant,
                    )
                    decimal_converted_table = utils.convert_decimals_in_arrow_table(
                        table, description
                    )

                    for i in range(width):
                        if height > 0:
                            if i < width - n_decimal_cols:
                                self.assertEqual(
                                    decimal_converted_table.field(i).type,
                                    pyarrow.int64(),
                                )
                            else:
                                self.assertEqual(
                                    decimal_converted_table.field(i).type,
                                    pyarrow.decimal128(
                                        precision=precision, scale=scale
                                    ),
                                )

                    int_col = [int_constant for _ in range(height)]
                    decimal_col = [Decimal(decimal_constant) for _ in range(height)]
                    expected_result = OrderedDict(
                        {
                            "col{}".format(i): int_col
                            for i in range(width - n_decimal_cols)
                        }
                    )
                    decimals = OrderedDict(
                        {
                            "col_dec{}".format(i): decimal_col
                            for i in range(n_decimal_cols)
                        }
                    )
                    expected_result.update(decimals)

                    self.assertEqual(
                        decimal_converted_table.to_pydict(), expected_result
                    )

    @patch("thrift.transport.THttpClient.THttpClient")
    def test_retry_args_passthrough(self, mock_http_client):
        retry_delay_args = {
            "_retry_delay_min": 6,
            "_retry_delay_max": 10,
            "_retry_stop_after_attempts_count": 1,
            "_retry_stop_after_attempts_duration": 100,
        }
        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
            **retry_delay_args,
        )
        for arg, val in retry_delay_args.items():
            self.assertEqual(getattr(backend, arg), val)

    @patch("thrift.transport.THttpClient.THttpClient")
    def test_retry_args_bounding(self, mock_http_client):
        retry_delay_test_args_and_expected_values = {}
        for k, (
            _,
            _,
            min,
            max,
        ) in databricks.sql.backend.thrift_backend._retry_policy.items():
            retry_delay_test_args_and_expected_values[k] = (
                (min - 1, min),
                (max + 1, max),
            )

        for i in range(2):
            retry_delay_args = {
                k: v[i][0]
                for (k, v) in retry_delay_test_args_and_expected_values.items()
            }
            backend = ThriftDatabricksClient(
                "foobar",
                443,
                "path",
                [],
                auth_provider=AuthProvider(),
                ssl_options=SSLOptions(),
                http_client=MagicMock(),
                **retry_delay_args,
            )
            retry_delay_expected_vals = {
                k: v[i][1]
                for (k, v) in retry_delay_test_args_and_expected_values.items()
            }
            for arg, val in retry_delay_expected_vals.items():
                self.assertEqual(getattr(backend, arg), val)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_configuration_passthrough(self, tcli_client_class):
        tcli_service_instance = tcli_client_class.return_value
        tcli_service_instance.OpenSession.return_value = self.open_session_resp
        mock_config = {"foo": "bar", "baz": True, "42": 42}
        expected_config = {
            "spark.thriftserver.arrowBasedRowSet.timestampAsString": "false",
            "foo": "bar",
            "baz": "True",
            "42": "42",
        }

        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        backend.open_session(mock_config, None, None)

        open_session_req = tcli_client_class.return_value.OpenSession.call_args[0][0]
        self.assertEqual(open_session_req.configuration, expected_config)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_cant_set_timestamp_as_string_to_true(self, tcli_client_class):
        tcli_service_instance = tcli_client_class.return_value
        tcli_service_instance.OpenSession.return_value = self.open_session_resp
        mock_config = {"spark.thriftserver.arrowBasedRowSet.timestampAsString": True}
        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )

        with self.assertRaises(databricks.sql.Error) as cm:
            backend.open_session(mock_config, None, None)

        self.assertIn("timestampAsString cannot be changed", str(cm.exception))

    def _construct_open_session_with_namespace(self, can_use_multiple_cats, cat, schem):
        return ttypes.TOpenSessionResp(
            status=self.okay_status,
            serverProtocolVersion=ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V4,
            canUseMultipleCatalogs=can_use_multiple_cats,
            initialNamespace=ttypes.TNamespace(catalogName=cat, schemaName=schem),
            sessionHandle=self.session_handle,
        )

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_initial_namespace_passthrough_to_open_session(self, tcli_client_class):
        tcli_service_instance = tcli_client_class.return_value

        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        initial_cat_schem_args = [("cat", None), (None, "schem"), ("cat", "schem")]

        for cat, schem in initial_cat_schem_args:
            with self.subTest(cat=cat, schem=schem):
                tcli_service_instance.OpenSession.return_value = (
                    self._construct_open_session_with_namespace(True, cat, schem)
                )

                backend.open_session({}, cat, schem)

                open_session_req = tcli_client_class.return_value.OpenSession.call_args[
                    0
                ][0]
                self.assertEqual(open_session_req.initialNamespace.catalogName, cat)
                self.assertEqual(open_session_req.initialNamespace.schemaName, schem)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_can_use_multiple_catalogs_is_set_in_open_session_req(
        self, tcli_client_class
    ):
        tcli_service_instance = tcli_client_class.return_value
        tcli_service_instance.OpenSession.return_value = self.open_session_resp

        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        backend.open_session({}, None, None)

        open_session_req = tcli_client_class.return_value.OpenSession.call_args[0][0]
        self.assertTrue(open_session_req.canUseMultipleCatalogs)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_can_use_multiple_catalogs_is_false_fails_with_initial_catalog(
        self, tcli_client_class
    ):
        tcli_service_instance = tcli_client_class.return_value

        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )
        # If the initial catalog is set, but server returns canUseMultipleCatalogs=False, we
        # expect failure. If the initial catalog isn't set, then canUseMultipleCatalogs=False
        # is fine
        failing_ns_args = [("cat", None), ("cat", "schem")]
        passing_ns_args = [(None, None), (None, "schem")]

        for cat, schem in failing_ns_args:
            tcli_service_instance.OpenSession.return_value = (
                self._construct_open_session_with_namespace(False, cat, schem)
            )

            with self.assertRaises(InvalidServerResponseError) as cm:
                backend.open_session({}, cat, schem)

            self.assertIn(
                "server does not support multiple catalogs",
                str(cm.exception),
                "incorrect error thrown for initial namespace {}".format((cat, schem)),
            )

        for cat, schem in passing_ns_args:
            tcli_service_instance.OpenSession.return_value = (
                self._construct_open_session_with_namespace(False, cat, schem)
            )
            backend.open_session({}, cat, schem)

    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    def test_protocol_v3_fails_if_initial_namespace_set(self, tcli_client_class):
        tcli_service_instance = tcli_client_class.return_value

        tcli_service_instance.OpenSession.return_value = ttypes.TOpenSessionResp(
            status=self.okay_status,
            serverProtocolVersion=ttypes.TProtocolVersion.SPARK_CLI_SERVICE_PROTOCOL_V3,
            canUseMultipleCatalogs=True,
            initialNamespace=ttypes.TNamespace(catalogName="cat", schemaName="schem"),
            sessionHandle=self.session_handle,
        )

        backend = ThriftDatabricksClient(
            "foobar",
            443,
            "path",
            [],
            auth_provider=AuthProvider(),
            ssl_options=SSLOptions(),
            http_client=MagicMock(),
        )

        with self.assertRaises(InvalidServerResponseError) as cm:
            backend.open_session({}, "cat", "schem")

        self.assertIn(
            "Setting initial namespace not supported by the DBR version",
            str(cm.exception),
        )

    @patch("databricks.sql.backend.thrift_backend.ThriftResultSet")
    @patch("databricks.sql.backend.thrift_backend.TCLIService.Client", autospec=True)
    @patch(
        "databricks.sql.backend.thrift_backend.ThriftDatabricksClient._handle_execute_response"
    )
    def test_execute_command_sets_complex_type_fields_correctly(
        self, mock_handle_execute_response, tcli_service_class, mock_result_set
    ):
        tcli_service_instance = tcli_service_class.return_value
        # Set up the mock to return a tuple with two values
        mock_execute_response = Mock()
        mock_arrow_schema = Mock()
        mock_handle_execute_response.return_value = (
            mock_execute_response,
            mock_arrow_schema,
        )

        # Iterate through each possible combination of native types (True, False and unset)
        for complex, timestamp, decimals in itertools.product(
            [True, False, None], [True, False, None], [True, False, None]
        ):
            complex_arg_types = {}
            if complex is not None:
                complex_arg_types["_use_arrow_native_complex_types"] = complex
            if timestamp is not None:
                complex_arg_types["_use_arrow_native_timestamps"] = timestamp
            if decimals is not None:
                complex_arg_types["_use_arrow_native_decimals"] = decimals

            thrift_backend = ThriftDatabricksClient(
                "foobar",
                443,
                "path",
                [],
                auth_provider=AuthProvider(),
                ssl_options=SSLOptions(),
                http_client=MagicMock(),
                **complex_arg_types,
            )
            thrift_backend.execute_command(
                Mock(), Mock(), 100, 100, Mock(), Mock(), Mock()
            )
            t_execute_statement_req = tcli_service_instance.ExecuteStatement.call_args[
                0
            ][0]
            # If the value is unset, the native type should default to True
            self.assertEqual(
                t_execute_statement_req.useArrowNativeTypes.timestampAsArrow,
                complex_arg_types.get("_use_arrow_native_timestamps", True),
            )
            self.assertEqual(
                t_execute_statement_req.useArrowNativeTypes.decimalAsArrow,
                complex_arg_types.get("_use_arrow_native_decimals", True),
            )
            self.assertEqual(
                t_execute_statement_req.useArrowNativeTypes.complexTypesAsArrow,
                complex_arg_types.get("_use_arrow_native_complex_types", True),
            )
            self.assertFalse(
                t_execute_statement_req.useArrowNativeTypes.intervalTypesAsArrow
            )

    @unittest.skipIf(pyarrow is None, "Requires pyarrow")
    def test_col_to_description(self):
        test_cases = [
            ("variant_col", {b"Spark:DataType:SqlName": b"VARIANT"}, "variant"),
            (
                "geometry_col",
                {b"Spark:DataType:SqlName": b"GEOMETRY(0)"},
                "geometry",
            ),
            (
                "geography_col",
                {b"Spark:DataType:SqlName": b"GEOGRAPHY(4326)"},
                "geography",
            ),
            (
                "geometry_any_col",
                {b"Spark:DataType:SqlName": b"geometry(ANY)"},
                "geometry",
            ),
            (
                "unqualified_geography_col",
                {b"Spark:DataType:SqlName": b"GEOGRAPHY"},
                "geography",
            ),
            ("normal_col", {}, "string"),
            (
                "weird_field",
                {b"Spark:DataType:SqlName": b"Some unexpected value"},
                "string",
            ),
            (
                "malformed_geometry_col",
                {b"Spark:DataType:SqlName": b"GEOMETRY("},
                "string",
            ),
            ("missing_field", None, "string"),  # None field case
        ]

        for column_name, field_metadata, expected_type in test_cases:
            with self.subTest(column_name=column_name, expected_type=expected_type):
                col = ttypes.TColumnDesc(
                    columnName=column_name,
                    typeDesc=self._make_type_desc(ttypes.TTypeId.STRING_TYPE),
                )

                field = (
                    None
                    if field_metadata is None
                    else pyarrow.field(
                        column_name, pyarrow.string(), metadata=field_metadata
                    )
                )

                result = ThriftDatabricksClient._col_to_description(col, field)

                self.assertEqual(result[0], column_name)
                self.assertEqual(result[1], expected_type)
                self.assertIsNone(result[2])
                self.assertIsNone(result[3])
                self.assertIsNone(result[4])
                self.assertIsNone(result[5])
                self.assertIsNone(result[6])

    @unittest.skipIf(pyarrow is None, "Requires pyarrow")
    def test_hive_schema_to_description_void_and_interval(self):
        # Issue #336: the server sends VOID and INTERVAL columns as STRING_TYPE
        # and names the logical type only in the Arrow field metadata. The
        # metadata below was captured from a live SQL warehouse.
        def meta(sql_name):
            return {
                b"Spark:DataType:SqlName": sql_name.encode(),
                b"Spark:DataType:JsonType": ('"%s"' % sql_name.lower()).encode(),
            }

        columns = [
            ("n", "VOID", "null"),
            ("ym", "INTERVAL YEAR TO MONTH", "interval_year_month"),
            ("y", "INTERVAL YEAR", "interval_year_month"),
            ("m", "INTERVAL MONTH", "interval_year_month"),
            ("dt", "INTERVAL DAY TO SECOND", "interval_day_time"),
            ("d", "INTERVAL DAY", "interval_day_time"),
            ("h", "INTERVAL HOUR", "interval_day_time"),
            ("mi", "INTERVAL MINUTE TO SECOND", "interval_day_time"),
            ("s", "STRING", "string"),
        ]
        t_table_schema = ttypes.TTableSchema(
            columns=[
                ttypes.TColumnDesc(
                    columnName=name,
                    typeDesc=self._make_type_desc(ttypes.TTypeId.STRING_TYPE),
                )
                for name, _, _ in columns
            ]
        )
        schema_bytes = (
            pyarrow.schema(
                [
                    pyarrow.field(n, pyarrow.string(), metadata=meta(t))
                    for n, t, _ in columns
                ]
            )
            .serialize()
            .to_pybytes()
        )

        description = ThriftDatabricksClient._hive_schema_to_description(
            t_table_schema, schema_bytes
        )

        self.assertEqual(
            [(d[0], d[1]) for d in description],
            [(name, expected) for name, _, expected in columns],
        )

    @unittest.skipIf(pyarrow is None, "Requires pyarrow")
    def test_col_to_description_void_and_interval_edge_cases(self):
        test_cases = [
            ("lower_void", b"void", "null"),
            ("lower_interval", b"interval day to second", "interval_day_time"),
            ("lower_ym", b"interval year to month", "interval_year_month"),
            ("padded_void", b" VOID ", "null"),
            ("void_with_suffix", b"VOID DAY", "string"),
            ("bare_interval", b"INTERVAL", "interval"),
            ("interval_garbage", b"INTERVAL (", "string"),
            ("interval_bad_qualifier", b"INTERVAL FOO", "string"),
            ("interval_bad_to", b"INTERVAL DAY TO FOO", "string"),
            ("not_interval", b"INTERVALS", "string"),
            ("void_prefix_only", b"VOIDED", "string"),
            ("array_of_interval", b"ARRAY<INTERVAL DAY>", "string"),
        ]
        for column_name, sql_name, expected_type in test_cases:
            with self.subTest(column_name=column_name):
                col = ttypes.TColumnDesc(
                    columnName=column_name,
                    typeDesc=self._make_type_desc(ttypes.TTypeId.STRING_TYPE),
                )
                field = pyarrow.field(
                    column_name,
                    pyarrow.string(),
                    metadata={b"Spark:DataType:SqlName": sql_name},
                )
                result = ThriftDatabricksClient._col_to_description(col, field)
                self.assertEqual(result[1], expected_type)

    @unittest.skipIf(pyarrow is None, "Requires pyarrow")
    def test_col_to_description_void_and_interval_only_remap_string_type(self):
        # Columns the server already types (NULL_TYPE, INTERVAL_*, complex
        # types) must keep their Thrift type name whatever the metadata says.
        test_cases = [
            ("null_col", ttypes.TTypeId.NULL_TYPE, b"VOID", "null"),
            (
                "ym_col",
                ttypes.TTypeId.INTERVAL_YEAR_MONTH_TYPE,
                b"INTERVAL DAY",
                "interval_year_month",
            ),
            (
                "dt_col",
                ttypes.TTypeId.INTERVAL_DAY_TIME_TYPE,
                b"INTERVAL YEAR",
                "interval_day_time",
            ),
            ("array_col", ttypes.TTypeId.ARRAY_TYPE, b"ARRAY<INTERVAL DAY>", "array"),
            ("array_void_col", ttypes.TTypeId.ARRAY_TYPE, b"VOID", "array"),
            ("int_col", ttypes.TTypeId.INT_TYPE, b"INTERVAL DAY", "int"),
        ]
        for column_name, type_id, sql_name, expected_type in test_cases:
            with self.subTest(column_name=column_name):
                col = ttypes.TColumnDesc(
                    columnName=column_name,
                    typeDesc=self._make_type_desc(type_id),
                )
                field = pyarrow.field(
                    column_name,
                    pyarrow.string(),
                    metadata={b"Spark:DataType:SqlName": sql_name},
                )
                result = ThriftDatabricksClient._col_to_description(col, field)
                self.assertEqual(result[1], expected_type)

    @unittest.skipIf(pyarrow is None, "Requires pyarrow")
    def test_hive_schema_to_description(self):
        test_cases = [
            (
                [
                    ("regular_col", ttypes.TTypeId.STRING_TYPE),
                    ("variant_col", ttypes.TTypeId.STRING_TYPE),
                    ("geometry_col", ttypes.TTypeId.STRING_TYPE),
                    ("geography_col", ttypes.TTypeId.STRING_TYPE),
                ],
                [
                    ("regular_col", {}),
                    ("variant_col", {b"Spark:DataType:SqlName": b"VARIANT"}),
                    (
                        "geometry_col",
                        {b"Spark:DataType:SqlName": b"GEOMETRY(0)"},
                    ),
                    (
                        "geography_col",
                        {b"Spark:DataType:SqlName": b"GEOGRAPHY(4326)"},
                    ),
                ],
                [
                    ("regular_col", "string"),
                    ("variant_col", "variant"),
                    ("geometry_col", "geometry"),
                    ("geography_col", "geography"),
                ],
            ),
            (
                [("regular_col", ttypes.TTypeId.STRING_TYPE)],
                None,  # No arrow schema
                [("regular_col", "string")],
            ),
            (
                [
                    ("g", ttypes.TTypeId.STRING_TYPE),
                    ("g", ttypes.TTypeId.STRING_TYPE),
                ],
                [
                    ("g", {}),
                    ("g", {b"Spark:DataType:SqlName": b"GEOMETRY(0)"}),
                ],
                [("g", "string"), ("g", "geometry")],
            ),
        ]

        for columns, arrow_fields, expected_types in test_cases:
            with self.subTest(arrow_fields=arrow_fields is not None):
                t_table_schema = ttypes.TTableSchema(
                    columns=[
                        ttypes.TColumnDesc(
                            columnName=name, typeDesc=self._make_type_desc(col_type)
                        )
                        for name, col_type in columns
                    ]
                )

                schema_bytes = None
                if arrow_fields:
                    fields = [
                        pyarrow.field(name, pyarrow.string(), metadata=metadata)
                        for name, metadata in arrow_fields
                    ]
                    schema_bytes = pyarrow.schema(fields).serialize().to_pybytes()

                description = ThriftDatabricksClient._hive_schema_to_description(
                    t_table_schema, schema_bytes
                )

                for i, (expected_name, expected_type) in enumerate(expected_types):
                    self.assertEqual(description[i][0], expected_name)
                    self.assertEqual(description[i][1], expected_type)


if __name__ == "__main__":
    unittest.main()
