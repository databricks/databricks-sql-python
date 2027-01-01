"""Unit tests for ``KernelResultSet`` — the buffer behavior +
close() semantics. Uses a fake kernel handle so tests run with no
network and no Rust extension dependency."""

from __future__ import annotations

import contextlib
import math
import pickle
import sys
import warnings
from collections import deque
from datetime import date, datetime
from decimal import Decimal
from typing import Deque
from unittest.mock import MagicMock

import pandas
import pytest

# pyarrow is an optional connector dep; the default-deps CI test
# job runs without it. KernelResultSet imports pyarrow eagerly,
# so the whole module must skip when pyarrow is unavailable.
pa = pytest.importorskip("pyarrow")

from databricks.sql.backend.kernel import result_set as kernel_result_set
from databricks.sql.backend.kernel.result_set import KernelResultSet
from databricks.sql.backend.types import CommandId, CommandState
from databricks.sql.exc import OperationalError
from databricks.sql.result_set import ResultSet
from databricks.sql.types import Row


class _FakeKernelHandle:
    """Stand-in for ``databricks_sql_kernel.ExecutedStatement`` /
    ``ResultStream``. Emits a configured list of ``RecordBatch``es
    via ``fetch_next_batch`` and then returns ``None``."""

    def __init__(self, schema: pa.Schema, batches):
        self._schema = schema
        self._batches: Deque[pa.RecordBatch] = deque(batches)
        self.closed = False

    def arrow_schema(self) -> pa.Schema:
        return self._schema

    def fetch_next_batch(self):
        if self.closed:
            raise RuntimeError("fetched after close")
        if not self._batches:
            return None
        return self._batches.popleft()

    def close(self):
        self.closed = True


def _make_rs(handle, *, disable_pandas=False) -> KernelResultSet:
    # The base ResultSet __init__ takes a `connection` ref it never
    # actually dereferences during these buffer tests, so a Mock is
    # fine.
    connection = MagicMock()
    connection.disable_pandas = disable_pandas
    backend = MagicMock()
    return KernelResultSet(
        connection=connection,
        backend=backend,
        kernel_handle=handle,
        command_id=CommandId.from_sea_statement_id("smoke-test"),
        arraysize=100,
        buffer_size_bytes=1024,
    )


def _batch(schema: pa.Schema, values) -> pa.RecordBatch:
    return pa.RecordBatch.from_arrays(
        [pa.array(values, type=schema.field(0).type)], schema=schema
    )


def _row_batches(schema: pa.Schema, *batches_of_rows):
    """One RecordBatch per list of row tuples."""
    return [
        pa.RecordBatch.from_arrays(
            [
                pa.array(list(column), type=field.type)
                for field, column in zip(schema, zip(*rows))
            ],
            schema=schema,
        )
        for rows in batches_of_rows
    ]


# Renamed from `schema` -> `int_schema` because the connector's
# top-level conftest.py defines a session-scoped `schema` fixture
# for E2E tests; pytest's fixture-resolution complains about
# scope-mismatch if we shadow it with a function-scoped one here.
@pytest.fixture
def int_schema():
    return pa.schema([("n", pa.int64())])


def test_description_built_from_kernel_schema(int_schema):
    handle = _FakeKernelHandle(int_schema, [])
    rs = _make_rs(handle)
    # `null_ok` slot is always `None` to match the Thrift backend's
    # PEP-249 description shape.
    assert rs.description == [("n", "bigint", None, None, None, None, None)]


def test_fetchall_arrow_drains_all_batches(int_schema):
    handle = _FakeKernelHandle(
        int_schema, [_batch(int_schema, [1, 2]), _batch(int_schema, [3, 4, 5])]
    )
    rs = _make_rs(handle)
    table = rs.fetchall_arrow()
    assert table.num_rows == 5
    assert table.column(0).to_pylist() == [1, 2, 3, 4, 5]
    assert rs.status == CommandState.SUCCEEDED
    assert rs.has_more_rows is False


@pytest.mark.parametrize("disable_pandas", [False, True])
def test_geospatial_string_and_binary_values_keep_logical_type(disable_pandas):
    wkb = bytes.fromhex("0101000000000000000000F03F0000000000000040")
    geo_metadata = {
        b"databricks.type_name": b"GEOMETRY",
        b"databricks.type_text": b"GEOMETRY(ANY)",
    }

    string_schema = pa.schema([pa.field("g", pa.string(), metadata=geo_metadata)])
    string_batch = pa.RecordBatch.from_arrays(
        [pa.array(["SRID=4326;POINT(1 2)", None], type=pa.string())],
        schema=string_schema,
    )
    string_rows = _make_rs(
        _FakeKernelHandle(string_schema, [string_batch]),
        disable_pandas=disable_pandas,
    ).fetchall()
    assert [row[0] for row in string_rows] == ["SRID=4326;POINT(1 2)", None]

    binary_type = pa.struct(
        [
            pa.field("srid", pa.int32(), nullable=False),
            pa.field("wkb", pa.binary(), nullable=False),
        ]
    )
    binary_schema = pa.schema([pa.field("g", binary_type, metadata=geo_metadata)])
    binary_batch = pa.RecordBatch.from_arrays(
        [pa.array([{"srid": 4326, "wkb": wkb}, None], type=binary_type)],
        schema=binary_schema,
    )
    binary_rs = _make_rs(
        _FakeKernelHandle(binary_schema, [binary_batch]),
        disable_pandas=disable_pandas,
    )
    assert binary_rs.description[0][1] == "geometry"
    binary_rows = binary_rs.fetchall()
    assert isinstance(binary_rows[0][0], dict)
    assert isinstance(binary_rows[0][0]["srid"], int)
    assert isinstance(binary_rows[0][0]["wkb"], bytes)
    assert binary_rows[0][0] == {"srid": 4326, "wkb": wkb}
    assert binary_rows[1][0] is None


def test_fetchmany_arrow_slices_within_batch(int_schema):
    handle = _FakeKernelHandle(int_schema, [_batch(int_schema, [10, 20, 30, 40])])
    rs = _make_rs(handle)
    t1 = rs.fetchmany_arrow(2)
    assert t1.num_rows == 2 and t1.column(0).to_pylist() == [10, 20]
    t2 = rs.fetchmany_arrow(2)
    assert t2.num_rows == 2 and t2.column(0).to_pylist() == [30, 40]
    t3 = rs.fetchmany_arrow(2)
    assert t3.num_rows == 0


def test_fetchmany_arrow_spans_batch_boundary(int_schema):
    handle = _FakeKernelHandle(
        int_schema,
        [
            _batch(int_schema, [1, 2]),
            _batch(int_schema, [3, 4]),
            _batch(int_schema, [5, 6]),
        ],
    )
    rs = _make_rs(handle)
    t = rs.fetchmany_arrow(5)
    assert t.num_rows == 5
    assert t.column(0).to_pylist() == [1, 2, 3, 4, 5]
    t = rs.fetchmany_arrow(2)
    assert t.column(0).to_pylist() == [6]


def test_fetchone_returns_row_then_none(int_schema):
    handle = _FakeKernelHandle(int_schema, [_batch(int_schema, [42])])
    rs = _make_rs(handle)
    row = rs.fetchone()
    assert row is not None
    assert row[0] == 42
    assert rs.fetchone() is None


def test_fetchall_rows(int_schema):
    handle = _FakeKernelHandle(
        int_schema, [_batch(int_schema, [1, 2]), _batch(int_schema, [3])]
    )
    rs = _make_rs(handle)
    rows = rs.fetchall()
    assert [r[0] for r in rows] == [1, 2, 3]


def test_fetchmany_negative_raises(int_schema):
    rs = _make_rs(_FakeKernelHandle(int_schema, []))
    with pytest.raises(ValueError):
        rs.fetchmany(-1)
    with pytest.raises(ValueError):
        rs.fetchmany_arrow(-1)


def test_close_is_idempotent_and_calls_handle(int_schema):
    handle = _FakeKernelHandle(int_schema, [_batch(int_schema, [1])])
    rs = _make_rs(handle)
    rs.close()
    assert handle.closed is True
    assert rs.status == CommandState.CLOSED
    rs.close()  # second call is a no-op (kernel handle is None)


def test_empty_stream(int_schema):
    rs = _make_rs(_FakeKernelHandle(int_schema, []))
    assert rs.fetchone() is None
    assert rs.fetchall_arrow().num_rows == 0
    assert rs.status == CommandState.SUCCEEDED


def test_close_swallows_handle_close_failures(int_schema):
    """ResultSet.close() must not raise even if the kernel
    handle's close() fails — PEP 249 discourages exceptions from
    close paths (cursor/connection teardown depends on it)."""
    handle = _FakeKernelHandle(int_schema, [])
    handle.close = MagicMock(side_effect=RuntimeError("kernel boom"))
    rs = _make_rs(handle)
    rs.close()  # must not raise
    assert rs.status == CommandState.CLOSED


def test_close_skips_kernel_call_when_connection_already_closed(int_schema):
    """``__del__``-driven close arriving after the parent connection
    is already closed must not issue any kernel call (the kernel
    session is disposed). The result set still marks itself
    ``CLOSED`` locally so the close path stays idempotent."""
    handle = _FakeKernelHandle(int_schema, [])
    connection = MagicMock()
    connection.open = False
    backend = MagicMock()
    rs = KernelResultSet(
        connection=connection,
        backend=backend,
        kernel_handle=handle,
        command_id=CommandId.from_sea_statement_id("conn-closed-test"),
        arraysize=100,
        buffer_size_bytes=1024,
    )
    rs.close()
    # No kernel-side calls fired:
    assert handle.closed is False
    assert backend.close_command.called is False
    # …but local state is still terminal so __del__ is idempotent:
    assert rs.status == CommandState.CLOSED
    assert rs.has_been_closed_server_side is True


# ----- native row conversion (kernel rows_from_arrow) -----

_NAN = float("nan")
_INF = float("inf")
_PANDAS_3 = int(pandas.__version__.split(".")[0]) >= 3


@pytest.mark.parametrize("disable_pandas", [False, True])
def test_native_rows_routing_and_accounting(disable_pandas, monkeypatch):
    """Each row fetch hands the converter exactly the rows it takes, and
    fetchall converts one batch at a time instead of the whole result."""
    schema = pa.schema([("n", pa.int64()), ("x", pa.float64()), ("s", pa.string())])
    rows = [
        (n, None if n % 3 == 0 else (_NAN if n == 5 else n / 2), None if n % 4 else "s")
        for n in range(1, 15)
    ]
    batches = _row_batches(
        schema, rows[0:3], rows[3:5], rows[5:9], rows[9:11], rows[11:14]
    )
    calls = []

    def recorder(table, fields, nan_as_none):
        calls.append((table.column("n").to_pylist(), tuple(fields), nan_as_none))
        return rs._convert_arrow_table(table)

    monkeypatch.setattr(kernel_result_set, "_rows_from_arrow", recorder)
    rs = _make_rs(_FakeKernelHandle(schema, batches), disable_pandas=disable_pandas)

    assert rs.fetchone().n == 1
    assert rs.rownumber == 1
    assert [r.n for r in rs.fetchmany(4)] == [2, 3, 4, 5]
    assert rs.rownumber == 5
    assert rs.fetchone().n == 6
    assert rs.fetchmany_arrow(1).column("n").to_pylist() == [7]
    assert rs.fetchone().n == 8
    assert rs.rownumber == 8
    assert [r.n for r in rs.fetchall()] == list(range(9, 15))
    assert rs.rownumber == 14
    assert rs.has_more_rows is False
    assert rs.status == CommandState.SUCCEEDED
    assert rs.fetchall() == []
    assert rs.fetchone() is None

    fields = ("n", "x", "s")
    nan_as_none = disable_pandas is not True
    assert calls == [
        (taken, fields, nan_as_none)
        for taken in (
            [],  # schema probe, once per result set
            [1],
            [2, 3, 4, 5],
            [6],
            [8],
            [9],  # fetchall: rest of the partly read batch, then each batch
            [10, 11],
            [12, 13, 14],
        )
    ]


@pytest.mark.parametrize(
    "case",
    [
        "converter_absent",
        "schema_ineligible",
        pytest.param(
            "use_inf_as_na",
            marks=pytest.mark.skipif(
                _PANDAS_3, reason="pandas 3 removed mode.use_inf_as_na"
            ),
        ),
        "converter_raises",
    ],
)
def test_native_rows_fallback_and_errors(case, monkeypatch):
    """Without a usable converter, row fetches keep _convert_arrow_table and
    its output. A converter error surfaces as a PEP 249 exception."""
    if case == "schema_ineligible":
        schema = pa.schema([("n", pa.int64()), ("t", pa.timestamp("us"))])
        rows = [
            (1, datetime(2026, 12, 26, 1, 2, 3)),
            (None, None),
            (3, datetime(1, 1, 1)),
        ]
        expected = rows
    else:
        schema = pa.schema([("n", pa.int64()), ("x", pa.float64())])
        rows = [(1, _INF), (None, -_INF), (3, _NAN)]
        if case == "use_inf_as_na":
            expected = [(1, None), (None, None), (3, None)]
        else:
            expected = [(1, _INF), (None, -_INF), (3, None)]

    converted = []

    def converter(table, fields, nan_as_none):
        converted.append(table.num_rows)
        if case == "converter_raises" and table.num_rows:
            raise ValueError("native boom")
        return None if case == "schema_ineligible" else []

    monkeypatch.setattr(
        kernel_result_set,
        "_rows_from_arrow",
        None if case == "converter_absent" else converter,
    )
    legacy = []

    def legacy_spy(self, table):
        legacy.append(table.num_rows)
        return ResultSet._convert_arrow_table(self, table)

    monkeypatch.setattr(KernelResultSet, "_convert_arrow_table", legacy_spy)

    def result_set():
        batches = _row_batches(schema, rows[:2], rows[2:])
        return _make_rs(_FakeKernelHandle(schema, batches))

    if case == "converter_raises":
        for fetch in (lambda rs: rs.fetchone(), lambda rs: rs.fetchall()):
            with pytest.raises(OperationalError, match="rows_from_arrow.*native boom"):
                fetch(result_set())
        assert converted == [0, 1, 0, 2]
        assert legacy == []
        return

    inf_as_na = (
        pandas.option_context("mode.use_inf_as_na", True)
        if case == "use_inf_as_na"
        else contextlib.nullcontext()
    )
    # Setting and resetting the deprecated option warns; the fetches must not.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        inf_as_na.__enter__()
    try:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            rs = result_set()
            got = [rs.fetchone()] + rs.fetchmany(1) + rs.fetchall()
    finally:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", FutureWarning)
            inf_as_na.__exit__(None, None, None)

    assert not [w for w in caught if issubclass(w.category, FutureWarning)]
    assert [tuple(row) for row in got] == expected
    assert all(
        type(row) is Row and row.__fields__ == tuple(schema.names) for row in got
    )
    assert legacy == [1, 1, 1]
    assert converted == ([] if case == "converter_absent" else [0])


def _assert_rows_identical(got, want):
    assert len(got) == len(want)
    for got_row, want_row in zip(got, want):
        assert type(got_row) is Row
        assert got_row.__fields__ == want_row.__fields__
        assert len(got_row) == len(want_row)
        for a, b in zip(got_row, want_row):
            assert type(a) is type(b), (a, b)
            if isinstance(b, float):
                assert (math.isnan(a) and math.isnan(b)) or (
                    a == b and math.copysign(1, a) == math.copysign(1, b)
                ), (a, b)
            else:
                # str() also catches Decimal exponent (scale) drift.
                assert a == b and str(a) == str(b), (a, b)


@pytest.mark.realkernel
@pytest.mark.parametrize("disable_pandas", [False, True])
def test_native_rows_match_legacy_conversion(disable_pandas, monkeypatch):
    """The real kernel converter gives the same rows as _convert_arrow_table
    in both pandas modes, and its rows behave like legacy rows."""
    kernel = sys.modules.get("databricks_sql_kernel")
    assert getattr(
        kernel, "__file__", None
    ), "A fake module is shadowing the native kernel"
    real_converter = kernel_result_set._rows_from_arrow
    assert (
        real_converter is not None
    ), "This test requires the kernel source revision in KERNEL_REV"

    schema = pa.schema(
        [
            ("i8", pa.int8()),
            ("i16", pa.int16()),
            ("i32", pa.int32()),
            ("i64", pa.int64()),
            ("u64", pa.uint64()),
            ("b", pa.bool_()),
            ("f32", pa.float32()),
            ("f64", pa.float64()),
            ("d128", pa.decimal128(38, 10)),
            ("d256", pa.decimal256(76, 20)),
            ("dt", pa.date32()),
            ("s", pa.string()),
            ("ls", pa.large_string()),
            ("bin", pa.binary()),
        ]
    )
    d128 = Decimal("-1234567890123456789012345678.9012345678")
    d256 = Decimal("9" * 56 + "." + "1" * 20)
    # Unary minus rounds to the 28-digit decimal context; copy_negate is exact.
    rows = [
        (-128, -32768, -(2**31), -(2**63), 0, True, 1.5, -0.0)
        + (d128, d256.copy_negate(), date(1, 1, 1), "", "large", b""),
        (127, 32767, 2**31 - 1, 2**63 - 1, 2**64 - 1, False, _NAN, _NAN)
        + (Decimal("0E-10"), d256, date(9999, 12, 31), "h\u00e9llo \u4e16\u754c")
        + ("", b"\x00\xff"),
        (None,) * 14,
        (0, 1, 2, 2**53 + 1, 2**53 + 1, None, -_INF, _INF)
        + (None, Decimal("1E-20"), None, None, "x", None),
        (None, None, None, None, None, True, -0.0, -_INF)
        + (d128, None, date(2026, 12, 26), "s", None, b"b"),
        (1, None, 3, None, 5, False, _INF, -0.0) + (None, None, None, "", None, b""),
    ]
    batches = _row_batches(schema, rows[0:2], rows[2:5], rows[5:6])

    def fetch_sequence(rs):
        return [rs.fetchone()], rs.fetchmany(3), rs.fetchall()

    with monkeypatch.context() as m:
        m.setattr(kernel_result_set, "_rows_from_arrow", None)
        want = fetch_sequence(
            _make_rs(_FakeKernelHandle(schema, batches), disable_pandas=disable_pandas)
        )

    native_calls = []

    def spy(table, fields, nan_as_none):
        native_calls.append(table.num_rows)
        return real_converter(table, fields, nan_as_none)

    monkeypatch.setattr(kernel_result_set, "_rows_from_arrow", spy)
    got = fetch_sequence(
        _make_rs(_FakeKernelHandle(schema, batches), disable_pandas=disable_pandas)
    )
    assert native_calls == [0, 1, 3, 1, 1]
    for got_rows, want_rows in zip(got, want):
        _assert_rows_identical(got_rows, want_rows)

    # Row API on a native row with no NaN, against the legacy row.
    native, legacy = got[0][0], want[0][0]
    assert native.i64 == native["i64"] == native[3] == -(2**63)
    assert native.asDict() == legacy.asDict()
    assert repr(native) == repr(legacy)
    assert "i8" in native
    with pytest.raises(RuntimeError, match="read-only"):
        native.i8 = 1
    restored = pickle.loads(pickle.dumps(native))
    assert type(restored) is Row
    assert restored == legacy
    assert restored.__fields__ == legacy.__fields__
