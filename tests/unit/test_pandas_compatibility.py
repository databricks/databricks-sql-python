"""Tests for pandas compatibility across versions (pandas 2.x and 3.x).

These tests verify that _convert_arrow_table correctly converts Arrow tables
to Row objects using pandas as an intermediary, covering various data types
including nullable integers, floats, booleans, strings, decimal, dates,
timestamps, binary, and nested types.
"""

import datetime
import unittest
from decimal import Decimal
from unittest.mock import Mock

import numpy
import pandas
import pytest

try:
    import pyarrow as pa
except ImportError:
    pa = None

from databricks.sql.result_set import ThriftResultSet, _PER_COLUMN_CONVERSION_MIN_ROWS
from databricks.sql.types import Row


def _make_result_set(description, disable_pandas=False):
    """Create a ThriftResultSet with mocked dependencies for testing _convert_arrow_table.

    Mirrors the construction pattern used in test_client.py: pass mocked
    connection/execute_response/thrift_client to the normal constructor.
    """
    mock_connection = Mock()
    mock_connection.disable_pandas = disable_pandas

    mock_execute_response = Mock()
    mock_execute_response.description = description
    # t_row_set defaults to None, so result_format being None keeps the queue-build branch off.
    mock_execute_response.result_format = None

    mock_backend = Mock()
    # _fill_results_buffer() expects (results, has_more_rows, result_links_count).
    mock_backend.fetch_results.return_value = (Mock(), False, 0)

    return ThriftResultSet(
        connection=mock_connection,
        execute_response=mock_execute_response,
        thrift_client=mock_backend,
    )


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
class TestConvertArrowTablePandasCompat(unittest.TestCase):
    """Test _convert_arrow_table with various Arrow types under current pandas version."""

    def test_integer_types(self):
        table = pa.table(
            {
                "int8_col": pa.array([1, 2, None], type=pa.int8()),
                "int16_col": pa.array([100, None, 300], type=pa.int16()),
                "int32_col": pa.array([None, 2000, 3000], type=pa.int32()),
                "int64_col": pa.array([10000, 20000, 30000], type=pa.int64()),
            }
        )
        description = [
            ("int8_col", "tinyint", None, None, None, None, None),
            ("int16_col", "smallint", None, None, None, None, None),
            ("int32_col", "int", None, None, None, None, None),
            ("int64_col", "bigint", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].int8_col, 1)
        self.assertIsNone(rows[0].int32_col)
        self.assertIsNone(rows[1].int16_col)
        self.assertEqual(rows[2].int64_col, 30000)

    def test_unsigned_integer_types(self):
        table = pa.table(
            {
                "uint8_col": pa.array([1, None], type=pa.uint8()),
                "uint16_col": pa.array([None, 200], type=pa.uint16()),
                "uint32_col": pa.array([3000, 4000], type=pa.uint32()),
                "uint64_col": pa.array([50000, None], type=pa.uint64()),
            }
        )
        description = [
            ("uint8_col", "tinyint", None, None, None, None, None),
            ("uint16_col", "smallint", None, None, None, None, None),
            ("uint32_col", "int", None, None, None, None, None),
            ("uint64_col", "bigint", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0].uint8_col, 1)
        self.assertIsNone(rows[0].uint16_col)
        self.assertEqual(rows[1].uint16_col, 200)
        self.assertIsNone(rows[1].uint64_col)

    def test_float_types(self):
        table = pa.table(
            {
                "float32_col": pa.array([1.5, None, 3.5], type=pa.float32()),
                "float64_col": pa.array([None, 2.5, 4.5], type=pa.float64()),
            }
        )
        description = [
            ("float32_col", "float", None, None, None, None, None),
            ("float64_col", "double", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertAlmostEqual(rows[0].float32_col, 1.5, places=5)
        self.assertIsNone(rows[0].float64_col)
        self.assertIsNone(rows[1].float32_col)
        self.assertAlmostEqual(rows[2].float64_col, 4.5)

    def test_boolean_type(self):
        table = pa.table(
            {
                "bool_col": pa.array([True, False, None], type=pa.bool_()),
            }
        )
        description = [
            ("bool_col", "boolean", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertTrue(rows[0].bool_col)
        self.assertFalse(rows[1].bool_col)
        self.assertIsNone(rows[2].bool_col)

    def test_string_type(self):
        """Verify string conversion works with both pandas 2.x and 3.x.

        In pandas 3.x, StringDtype() defaults to PyArrow-backed storage
        instead of Python object-backed. This test ensures the conversion
        still produces correct Python str values.
        """
        table = pa.table(
            {
                "str_col": pa.array(["hello", "world", None], type=pa.string()),
            }
        )
        description = [
            ("str_col", "string", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].str_col, "hello")
        self.assertEqual(rows[1].str_col, "world")
        self.assertIsNone(rows[2].str_col)

    def test_large_string_type(self):
        """large_string is not in dtype_mapping → default Arrow→pandas conversion."""
        table = pa.table(
            {
                "lstr_col": pa.array(["foo", "bar", None], type=pa.large_string()),
            }
        )
        description = [
            ("lstr_col", "string", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].lstr_col, "foo")
        self.assertEqual(rows[1].lstr_col, "bar")
        self.assertIsNone(rows[2].lstr_col)

    def test_binary_type(self):
        table = pa.table(
            {
                "bin_col": pa.array([b"hello", None, b"world"], type=pa.binary()),
            }
        )
        description = [
            ("bin_col", "binary", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].bin_col, b"hello")
        self.assertIsNone(rows[1].bin_col)
        self.assertEqual(rows[2].bin_col, b"world")

    def test_decimal_type(self):
        table = pa.table(
            {
                "dec_col": pa.array(
                    [Decimal("1.23"), None, Decimal("99.99")],
                    type=pa.decimal128(5, 2),
                ),
            }
        )
        description = [
            ("dec_col", "decimal", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].dec_col, Decimal("1.23"))
        self.assertIsNone(rows[1].dec_col)
        self.assertEqual(rows[2].dec_col, Decimal("99.99"))

    def test_date_types(self):
        """date32 and date64 → datetime.date objects via date_as_object=True."""
        table = pa.table(
            {
                "date32_col": pa.array(
                    [datetime.date(2024, 1, 1), None, datetime.date(2026, 5, 19)],
                    type=pa.date32(),
                ),
                "date64_col": pa.array(
                    [None, datetime.date(2024, 12, 31), datetime.date(2026, 1, 1)],
                    type=pa.date64(),
                ),
            }
        )
        description = [
            ("date32_col", "date", None, None, None, None, None),
            ("date64_col", "date", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].date32_col, datetime.date(2024, 1, 1))
        self.assertIsNone(rows[0].date64_col)
        self.assertIsNone(rows[1].date32_col)
        self.assertEqual(rows[1].date64_col, datetime.date(2024, 12, 31))
        self.assertEqual(rows[2].date32_col, datetime.date(2026, 5, 19))
        self.assertEqual(rows[2].date64_col, datetime.date(2026, 1, 1))

    def test_timestamp_type(self):
        """timestamp → datetime.datetime objects via timestamp_as_object=True."""
        ts1 = datetime.datetime(2024, 1, 1, 12, 30, 45)
        ts2 = datetime.datetime(2026, 5, 19, 9, 15, 0)
        table = pa.table(
            {
                "ts_col": pa.array([ts1, None, ts2], type=pa.timestamp("us")),
            }
        )
        description = [
            ("ts_col", "timestamp", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].ts_col, ts1)
        self.assertIsNone(rows[1].ts_col)
        self.assertEqual(rows[2].ts_col, ts2)

    def test_list_type(self):
        table = pa.table(
            {
                "list_col": pa.array(
                    [[1, 2, 3], None, [4, 5]],
                    type=pa.list_(pa.int64()),
                ),
            }
        )
        description = [
            ("list_col", "array", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(list(rows[0].list_col), [1, 2, 3])
        self.assertIsNone(rows[1].list_col)
        self.assertEqual(list(rows[2].list_col), [4, 5])

    def test_struct_type(self):
        table = pa.table(
            {
                "struct_col": pa.array(
                    [{"x": 1, "y": "a"}, None, {"x": 3, "y": "c"}],
                    type=pa.struct([("x", pa.int64()), ("y", pa.string())]),
                ),
            }
        )
        description = [
            ("struct_col", "struct", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0].struct_col, {"x": 1, "y": "a"})
        self.assertIsNone(rows[1].struct_col)
        self.assertEqual(rows[2].struct_col, {"x": 3, "y": "c"})

    def test_map_type(self):
        table = pa.table(
            {
                "map_col": pa.array(
                    [[("k1", 1), ("k2", 2)], None, [("k3", 3)]],
                    type=pa.map_(pa.string(), pa.int64()),
                ),
            }
        )
        description = [
            ("map_col", "map", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)
        self.assertEqual(list(rows[0].map_col), [("k1", 1), ("k2", 2)])
        self.assertIsNone(rows[1].map_col)
        self.assertEqual(list(rows[2].map_col), [("k3", 3)])

    def test_mixed_types(self):
        """Test a table with a mix of types, similar to real query results."""
        table = pa.table(
            {
                "id": pa.array([1, 2, 3], type=pa.int64()),
                "name": pa.array(["alice", "bob", None], type=pa.string()),
                "score": pa.array([95.5, None, 87.3], type=pa.float64()),
                "active": pa.array([True, False, None], type=pa.bool_()),
            }
        )
        description = [
            ("id", "bigint", None, None, None, None, None),
            ("name", "string", None, None, None, None, None),
            ("score", "double", None, None, None, None, None),
            ("active", "boolean", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 3)

        # Row 0: all values present
        self.assertEqual(rows[0].id, 1)
        self.assertEqual(rows[0].name, "alice")
        self.assertAlmostEqual(rows[0].score, 95.5)
        self.assertTrue(rows[0].active)

        # Row 1: name present, score null
        self.assertEqual(rows[1].id, 2)
        self.assertEqual(rows[1].name, "bob")
        self.assertIsNone(rows[1].score)
        self.assertFalse(rows[1].active)

        # Row 2: name and active null
        self.assertEqual(rows[2].id, 3)
        self.assertIsNone(rows[2].name)
        self.assertAlmostEqual(rows[2].score, 87.3)
        self.assertIsNone(rows[2].active)

    def test_duplicate_column_names(self):
        """Test that duplicate column names are handled correctly."""
        table = pa.table(
            [
                pa.array([1, 2], type=pa.int32()),
                pa.array([3, 4], type=pa.int32()),
            ],
            names=["col", "col"],
        )
        description = [
            ("col", "int", None, None, None, None, None),
            ("col", "int", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 2)
        # Access by index since names are duplicated
        self.assertEqual(rows[0][0], 1)
        self.assertEqual(rows[0][1], 3)

    def test_empty_table(self):
        table = pa.table(
            {
                "col": pa.array([], type=pa.int32()),
            }
        )
        description = [
            ("col", "int", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 0)

    def test_all_nulls(self):
        table = pa.table(
            {
                "int_col": pa.array([None, None], type=pa.int64()),
                "str_col": pa.array([None, None], type=pa.string()),
            }
        )
        description = [
            ("int_col", "bigint", None, None, None, None, None),
            ("str_col", "string", None, None, None, None, None),
        ]

        rs = _make_result_set(description)
        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 2)
        self.assertIsNone(rows[0].int_col)
        self.assertIsNone(rows[0].str_col)
        self.assertIsNone(rows[1].int_col)
        self.assertIsNone(rows[1].str_col)

    def test_disable_pandas_path(self):
        """Verify the non-pandas code path still works."""
        description = [
            ("id", "bigint", None, None, None, None, None),
            ("name", "string", None, None, None, None, None),
        ]
        rs = _make_result_set(description, disable_pandas=True)

        table = pa.table(
            {
                "id": pa.array([1, 2], type=pa.int64()),
                "name": pa.array(["a", "b"], type=pa.string()),
            }
        )

        rows = rs._convert_arrow_table(table)

        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0].id, 1)
        self.assertEqual(rows[0].name, "a")
        self.assertEqual(rows[1].id, 2)
        self.assertEqual(rows[1].name, "b")


def _matrix_reference(table):
    """Cells from the former df.to_numpy(na_value=None, dtype="object") conversion."""
    dtype_mapping = {
        pa.int8(): pandas.Int8Dtype(),
        pa.int16(): pandas.Int16Dtype(),
        pa.int32(): pandas.Int32Dtype(),
        pa.int64(): pandas.Int64Dtype(),
        pa.uint8(): pandas.UInt8Dtype(),
        pa.uint16(): pandas.UInt16Dtype(),
        pa.uint32(): pandas.UInt32Dtype(),
        pa.uint64(): pandas.UInt64Dtype(),
        pa.bool_(): pandas.BooleanDtype(),
        pa.float32(): pandas.Float32Dtype(),
        pa.float64(): pandas.Float64Dtype(),
        pa.string(): pandas.StringDtype(),
    }
    df = table.rename_columns([str(c) for c in range(table.num_columns)]).to_pandas(
        types_mapper=dtype_mapping.get,
        date_as_object=True,
        timestamp_as_object=True,
    )
    return df.to_numpy(na_value=None, dtype="object").tolist()


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
@pytest.mark.parametrize(
    "num_rows",
    # fetchone(), the largest matrix-converted table, the smallest per-column one
    [1, _PER_COLUMN_CONVERSION_MIN_ROWS - 1, _PER_COLUMN_CONVERSION_MIN_ROWS],
)
def test_row_conversion_matches_matrix_reference_for_mixed_types(num_rows):
    date, ts = datetime.date, datetime.datetime(2024, 1, 1, 12, 30, 45, 123456)
    day, dec = datetime.timedelta(days=1, microseconds=5), Decimal
    # name -> (Arrow type, 3 values of the first RecordBatch, 2 of the second)
    columns = {
        "i8": (pa.int8(), [1, None, -128], [127, None]),
        "i16": (pa.int16(), [None, 2, 3], [-1, None]),
        "i32": (pa.int32(), [1, 2, None], [None, 5]),
        "i64": (pa.int64(), [2**62, None, -(2**62)], [0, None]),
        "u8": (pa.uint8(), [255, None, 0], [None, 1]),
        "u64": (pa.uint64(), [2**64 - 1, None, 0], [1, None]),
        "f32": (pa.float32(), [1.5, float("nan"), None], [float("inf"), -0.0]),
        "f64": (pa.float64(), [float("nan"), None, -0.0], [float("-inf"), 2.5]),
        "b": (pa.bool_(), [True, None, False], [None, True]),
        "s": (pa.string(), ["a", None, ""], ["héllo ✓", None]),
        "ls": (pa.large_string(), [None, "", "日本"], ["x", None]),
        "bin": (pa.binary(), [b"\x00\xff", None, b""], [b"x", None]),
        "dec": (
            pa.decimal128(18, 2),
            [dec("1.20"), None, dec("-0.01")],
            [None, dec("7")],
        ),
        "d32": (
            pa.date32(),
            [date(2024, 1, 1), None, date(1970, 1, 1)],
            [None, date(2026, 5, 19)],
        ),
        "d64": (
            pa.date64(),
            [None, date(2000, 2, 29), date(2026, 1, 1)],
            [date(2024, 12, 31), None],
        ),
        "ts": (pa.timestamp("us"), [ts, None, ts], [None, ts]),
        "ts_utc": (pa.timestamp("us", tz="UTC"), [ts, None, ts], [None, ts]),
        "ts_la": (
            pa.timestamp("us", tz="America/Los_Angeles"),
            [None, ts, ts],
            [ts, None],
        ),
        "dur": (pa.duration("us"), [day, None, -day], [None, 0 * day]),
        "lst": (pa.list_(pa.int64()), [[1, None, 3], None, []], [[4], None]),
        "st": (
            pa.struct([("x", pa.int64()), ("y", pa.string())]),
            [{"x": 1, "y": "a"}, None, {"x": None, "y": None}],
            [{"x": 3, "y": "c"}, None],
        ),
        "mp": (
            pa.map_(pa.string(), pa.int64()),
            [[("k", 1)], None, []],
            [[("a", None)], None],
        ),
        "nul": (pa.null(), [None, None, None], [None, None]),
        "dict": (pa.dictionary(pa.int32(), pa.string()), ["p", None, "q"], ["p", None]),
    }
    batches = [
        pa.RecordBatch.from_arrays(
            [
                pa.array((first, second)[b], type=t)
                for t, first, second in columns.values()
            ],
            names=list(columns),
        )
        for b in range(2)
    ]
    # Repeat the two batches until the table has num_rows rows.
    table = pa.Table.from_batches(batches * (num_rows // 5 + 1)).slice(0, num_rows)
    description = [
        (name, "string", None, None, None, None, None) for name in table.column_names
    ]

    rows = _make_result_set(description)._convert_arrow_table(table)
    expected = _matrix_reference(table)

    assert len(rows) == len(expected) == num_rows
    for row, expected_row in zip(rows, expected):
        assert type(row) is Row
        assert len(row) == len(expected_row)
        for name, actual, legacy in zip(table.column_names, row, expected_row):
            assert type(actual) is type(legacy), name
            if isinstance(legacy, numpy.ndarray):
                assert actual.dtype == legacy.dtype, name
                assert numpy.array_equal(actual, legacy, equal_nan=True), name
            else:
                # repr also distinguishes -0.0 from 0.0 and decimal scale.
                assert actual == legacy and repr(actual) == repr(legacy), name


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
def test_zero_column_table_returns_one_empty_row_per_row():
    batch = pa.RecordBatch.from_arrays([pa.array([1, 2, 3])], names=["c"]).select([])
    table = pa.Table.from_batches([batch])

    rows = _make_result_set([])._convert_arrow_table(table)

    assert len(rows) == len(_matrix_reference(table)) == 3
    assert all(type(row) is Row and row == () for row in rows)


if __name__ == "__main__":
    unittest.main()
