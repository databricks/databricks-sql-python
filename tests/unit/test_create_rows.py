"""Tests for _create_rows and the result conversions that build rows with it."""

import gc
import math
import os
import pickle
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace

import numpy
import pandas
import pytest

try:
    import pyarrow as pa
except ImportError:
    pa = None

from databricks.sql import types as sql_types
from databricks.sql.backend.sea.result_set import SeaResultSet
from databricks.sql.result_set import ResultSet, ThriftResultSet
from databricks.sql.types import Row, _create_rows
from databricks.sql.utils import ColumnTable

FIELDS = Row("id", "name", "amount")

ROW_INPUTS = {
    "tuples": lambda: [(1, "a", Decimal("1.10")), (2, None, None)],
    "lists": lambda: [[1, "a", Decimal("1.10")], [2, None, None]],
    "numpy_object_rows": lambda: numpy.array(
        [[1, "a", Decimal("1.10")], [2, None, 3.5]], dtype="object"
    ),
    "generator": lambda: ([i, str(i), None] for i in range(3)),
    "fewer_values_than_fields": lambda: [(1,), (2, "b")],
    "no_rows": lambda: [],
}


def _outcome(function):
    try:
        return ("value", function())
    except Exception as error:
        return ("error", type(error))


def _assert_same_rows(expected, actual):
    assert len(actual) == len(expected)
    for want, got in zip(expected, actual):
        assert type(got) is Row
        assert tuple(got) == tuple(want)
        assert [type(value) for value in got] == [type(value) for value in want]
        assert got.__fields__ is want.__fields__
        assert repr(got) == repr(want)
        assert got.asDict() == want.asDict()
        assert got == want
        for name in want.__fields__:
            assert _outcome(lambda: getattr(got, name)) == _outcome(
                lambda: getattr(want, name)
            )
            assert _outcome(lambda: got[name]) == _outcome(lambda: want[name])
            assert (name in got) == (name in want)


@pytest.mark.parametrize("make_rows", ROW_INPUTS.values(), ids=ROW_INPUTS.keys())
def test_create_rows_matches_row_factory(make_rows):
    _assert_same_rows(
        [FIELDS(*values) for values in make_rows()], _create_rows(FIELDS, make_rows())
    )


def test_create_rows_pickles_like_row_factory():
    want = FIELDS(1, "a", None)
    (got,) = _create_rows(FIELDS, [(1, "a", None)])
    assert pickle.dumps(got) == pickle.dumps(want)
    restored = pickle.loads(pickle.dumps(got))
    assert restored == want
    assert restored.asDict() == want.asDict()


@pytest.mark.parametrize(
    "extra_row",
    [
        (1, "a", None, "extra"),
        [1, "a", None, "extra"],
        numpy.array([1, "a", None, "extra"], dtype="object"),
    ],
    ids=["tuple", "list", "numpy_object_row"],
)
def test_create_rows_rejects_more_values_than_fields_like_row_factory(extra_row):
    with pytest.raises(ValueError) as expected:
        FIELDS(*extra_row)
    with pytest.raises(ValueError) as actual:
        _create_rows(FIELDS, [(1, "a", None), extra_row])
    assert str(actual.value) == str(expected.value)


def test_create_rows_keeps_rows_read_only():
    (row,) = _create_rows(FIELDS, [(1, "a", None)])
    with pytest.raises(RuntimeError):
        row.id = 2


@pytest.fixture
def restore_gc_state():
    was_enabled = gc.isenabled()
    yield
    if was_enabled:
        gc.enable()
    else:
        gc.disable()


@pytest.fixture
def frozen_clock(monkeypatch):
    """Freezes the clock _paused_gc() reads; tests advance it through now[0]."""
    now = [100.0]
    monkeypatch.setattr(sql_types, "time", SimpleNamespace(monotonic=lambda: now[0]))
    return now


class _RowSourceError(Exception):
    pass


@pytest.mark.parametrize("outcome", ["ok", "too_many_values", "iterable_raises"])
@pytest.mark.parametrize(
    "gc_enabled_on_entry", [True, False], ids=["gc_enabled", "gc_disabled"]
)
def test_create_rows_gc_pause_is_scoped(restore_gc_state, gc_enabled_on_entry, outcome):
    if gc_enabled_on_entry:
        gc.enable()
    else:
        gc.disable()
    gc_enabled_while_building = []

    def rows():
        for values in [(1, "a", None), (2, "b", None)]:
            gc_enabled_while_building.append(gc.isenabled())
            yield values
        gc_enabled_while_building.append(gc.isenabled())
        if outcome == "too_many_values":
            yield (3, "c", None, "extra")
        elif outcome == "iterable_raises":
            raise _RowSourceError()

    if outcome == "ok":
        assert len(_create_rows(FIELDS, rows())) == 2
    else:
        error = ValueError if outcome == "too_many_values" else _RowSourceError
        with pytest.raises(error):
            _create_rows(FIELDS, rows())

    assert gc_enabled_while_building == [False, False, False]
    assert gc.isenabled() is gc_enabled_on_entry


@pytest.mark.parametrize(
    "gc_enabled_on_entry", [True, False], ids=["gc_enabled", "gc_disabled"]
)
def test_create_rows_overlapping_gc_pauses_restore_on_last_exit(
    restore_gc_state, frozen_clock, gc_enabled_on_entry
):
    # With the clock frozen, B joins A's pause however late its thread starts.
    if gc_enabled_on_entry:
        gc.enable()
    else:
        gc.disable()
    a_building, b_building, a_done = (threading.Event() for _ in range(3))
    gc_enabled_in_b_after_a_done = []

    def rows_a():
        yield (1, "a", None)
        a_building.set()
        assert b_building.wait(timeout=10)

    def rows_b():
        b_building.set()
        assert a_done.wait(timeout=10)
        gc_enabled_in_b_after_a_done.append(gc.isenabled())
        yield (2, "b", None)

    def build_b():
        assert a_building.wait(timeout=10)
        return _create_rows(FIELDS, rows_b())

    with ThreadPoolExecutor(max_workers=1) as pool:
        b_rows = pool.submit(build_b)
        try:
            # A starts first and finishes while B is still building.
            assert len(_create_rows(FIELDS, rows_a())) == 1
            assert not gc.isenabled()
        finally:
            a_done.set()
        assert len(b_rows.result(timeout=10)) == 1

    assert gc_enabled_in_b_after_a_done == [False]
    assert gc.isenabled() is gc_enabled_on_entry


@pytest.mark.parametrize(
    "gc_enabled_on_entry", [True, False], ids=["gc_enabled", "gc_disabled"]
)
def test_create_rows_late_caller_does_not_extend_gc_pause(
    restore_gc_state, monkeypatch, frozen_clock, gc_enabled_on_entry
):
    if gc_enabled_on_entry:
        gc.enable()
    else:
        gc.disable()
    # Restores the shared depth on teardown even if an assertion below fails.
    monkeypatch.setattr(sql_types, "_gc_pause_depth", 0)
    now = frozen_clock
    limit = sql_types._GC_PAUSE_JOIN_LIMIT_SECONDS
    first, joined, late = (sql_types._paused_gc() for _ in range(3))

    first.__enter__()
    now[0] += 0.5 * limit
    joined.__enter__()
    # Past the limit measured from the first entry, but not from the last join.
    now[0] += 0.75 * limit
    late.__enter__()
    assert not gc.isenabled()

    first.__exit__(None, None, None)
    assert not gc.isenabled()
    joined.__exit__(None, None, None)
    # The pause ended while the late caller is still inside.
    assert gc.isenabled() is gc_enabled_on_entry
    assert sql_types._gc_pause_depth == 0

    late.__exit__(None, None, None)
    assert gc.isenabled() is gc_enabled_on_entry
    assert sql_types._gc_pause_depth == 0


@pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork is not available")
@pytest.mark.filterwarnings(
    "ignore:This process .* is multi-threaded:DeprecationWarning"
)
def test_create_rows_gc_pause_ends_in_child_forked_during_pause(restore_gc_state):
    gc.enable()
    paused, release = threading.Event(), threading.Event()

    def hold_pause():
        with sql_types._paused_gc():
            paused.set()
            assert release.wait(timeout=10)

    holder = threading.Thread(target=hold_pause, daemon=True)
    holder.start()
    try:
        assert paused.wait(timeout=10)
        read_fd, write_fd = os.pipe()
        pid = os.fork()
        if pid == 0:
            # Only the forking thread survives, so the holder never exits here.
            try:
                os.close(read_fd)
                after_fork = gc.isenabled()
                with sql_types._paused_gc():
                    pass
                os.write(write_fd, f"{after_fork} {gc.isenabled()}".encode())
            finally:
                os._exit(0)
        os.close(write_fd)
        with os.fdopen(read_fd, "rb") as child_output:
            child_gc_enabled = child_output.read()
        os.waitpid(pid, 0)
    finally:
        release.set()
        holder.join(timeout=10)

    # GC is back on in the child right after fork, and after a later pause there.
    assert child_gc_enabled == b"True True"
    assert not holder.is_alive()
    assert gc.isenabled()


DESCRIPTION = [
    ("id", "bigint", None, None, None, None, None),
    ("name", "string", None, None, None, None, None),
]
EXPECTED_VALUES = [(1, "a"), (None, None), (3, "c")]


def _assert_rows_for_description(rows):
    expected = [Row("id", "name")(*values) for values in EXPECTED_VALUES]
    assert rows == expected
    assert all(type(row) is Row for row in rows)
    assert {id(row.__fields__) for row in rows} == {id(rows[0].__fields__)}
    assert rows[0].__fields__ == Row("id", "name")
    assert [row.name for row in rows] == ["a", None, "c"]


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
@pytest.mark.parametrize("disable_pandas", [False, True])
def test_convert_arrow_table_builds_rows(disable_pandas):
    table = pa.table(
        {
            "id": pa.array([1, None, 3], pa.int64()),
            "name": pa.array(["a", None, "c"], pa.string()),
        }
    )
    result_set = SimpleNamespace(
        description=DESCRIPTION,
        connection=SimpleNamespace(disable_pandas=disable_pandas),
    )
    _assert_rows_for_description(ResultSet._convert_arrow_table(result_set, table))


def _pandas_result_set(description):
    return SimpleNamespace(
        description=description, connection=SimpleNamespace(disable_pandas=False)
    )


def _reference_values(table):
    """Row values as _convert_arrow_table produced them before it rebuilt by column."""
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
        types_mapper=dtype_mapping.get, date_as_object=True, timestamp_as_object=True
    )
    return df.to_numpy(na_value=None, dtype="object").tolist()


def _mixed_table(num_rows):
    def cycle(values):
        return [values[i % len(values)] for i in range(num_rows)]

    floats = [None, float("nan"), float("inf"), float("-inf"), 1.5, -0.0]
    point = pa.struct([("x", pa.int64()), ("y", pa.string())])
    columns = [
        ("i8", pa.array(cycle([None, -128, 0, 127]), pa.int8())),
        ("i16", pa.array(cycle([None, -32768, 32767]), pa.int16())),
        ("i32", pa.array(cycle([None, -(2**31), 2**31 - 1]), pa.int32())),
        ("i64", pa.array(cycle([None, -(2**63), 2**63 - 1, 7]), pa.int64())),
        ("u8", pa.array(cycle([None, 0, 255]), pa.uint8())),
        ("u16", pa.array(cycle([None, 0, 65535]), pa.uint16())),
        ("u32", pa.array(cycle([None, 0, 2**32 - 1]), pa.uint32())),
        ("u64", pa.array(cycle([None, 0, 2**64 - 1]), pa.uint64())),
        ("f32", pa.array(cycle(floats), pa.float32())),
        ("f64", pa.array(cycle(floats), pa.float64())),
        ("flag", pa.array(cycle([None, True, False]), pa.bool_())),
        ("s", pa.array(cycle([None, "", "a", "\u00e9\U0001f600"]), pa.string())),
        ("ls", pa.array(cycle([None, "large"]), pa.large_string())),
        ("b", pa.array(cycle([None, b"", b"\x00\xff"]), pa.binary())),
        (
            "dec",
            pa.array(
                cycle([None, Decimal("1.10"), Decimal("-999.99"), Decimal("0.00")]),
                pa.decimal128(5, 2),
            ),
        ),
        (
            "d32",
            pa.array(
                cycle([None, date(1, 1, 1), date(1970, 1, 1), date(9999, 12, 31)]),
                pa.date32(),
            ),
        ),
        ("d64", pa.array(cycle([None, date(2020, 2, 29)]), pa.date64())),
        (
            "ts",
            pa.array(
                cycle([None, datetime(1, 1, 1), datetime(2020, 1, 1, 12, 30, 0, 9)]),
                pa.timestamp("us"),
            ),
        ),
        (
            "ts_utc",
            pa.array(
                cycle([None, datetime(2020, 1, 1, tzinfo=timezone.utc)]),
                pa.timestamp("us", tz="UTC"),
            ),
        ),
        ("l", pa.array(cycle([None, [], [1, 2]]), pa.list_(pa.int64()))),
        (
            "st",
            pa.array(cycle([None, {"x": 1, "y": "a"}, {"x": None, "y": None}]), point),
        ),
        (
            "m",
            pa.array(cycle([None, [], [("k", 1)]]), pa.map_(pa.string(), pa.int64())),
        ),
        ("nul", pa.nulls(num_rows)),
        # Duplicate names, with a distinct value per row to catch misaligned rows.
        ("i64", pa.array(range(num_rows), pa.int64())),
        ("s", pa.array([f"row-{i}" for i in range(num_rows)], pa.string())),
    ]
    return pa.Table.from_arrays(
        [array for _, array in columns], names=[name for name, _ in columns]
    )


def _assert_same_value(got, want):
    assert type(got) is type(want)
    if isinstance(want, numpy.ndarray):
        assert got.dtype == want.dtype
        assert numpy.array_equal(got, want)
    elif isinstance(want, dict):
        assert list(got) == list(want)
        for key in want:
            _assert_same_value(got[key], want[key])
    elif isinstance(want, (list, tuple)):
        assert len(got) == len(want)
        for got_item, want_item in zip(got, want):
            _assert_same_value(got_item, want_item)
    elif isinstance(want, float) and math.isnan(want):
        assert math.isnan(got)
    else:
        assert got == want


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
@pytest.mark.parametrize("num_rows", [0, 1, 1023, 1024, 1025, 2049])
def test_convert_arrow_table_matches_reference_rows(num_rows):
    table = _mixed_table(num_rows)
    fields = Row(*table.column_names)
    expected = [fields(*values) for values in _reference_values(table)]
    description = [(name, None, None, None, None, None, None) for name in fields]

    rows = ResultSet._convert_arrow_table(_pandas_result_set(description), table)

    assert len(rows) == len(expected) == num_rows
    for got, want in zip(rows, expected):
        assert type(got) is Row
        assert got.__fields__ == want.__fields__
        _assert_same_value(tuple(got), tuple(want))
    assert len({id(row.__fields__) for row in rows}) == min(num_rows, 1)


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
def test_convert_arrow_table_zero_columns_keeps_row_count():
    table = pa.table({"dropped": [1, 2, 3]}).select([])

    rows = ResultSet._convert_arrow_table(_pandas_result_set([]), table)

    assert [tuple(row) for row in rows] == [(), (), ()]
    assert all(type(row) is Row for row in rows)
    assert len({id(row.__fields__) for row in rows}) == 1


@pytest.mark.skipif(pa is None, reason="PyArrow is not installed")
def test_convert_arrow_table_rejects_more_columns_than_description():
    table = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "name": pa.array(["a", "b"], pa.string()),
            "extra": pa.array([10, 20], pa.int64()),
        }
    )
    with pytest.raises(ValueError) as expected:
        Row("id", "name")(*_reference_values(table)[0])

    with pytest.raises(ValueError) as actual:
        ResultSet._convert_arrow_table(_pandas_result_set(DESCRIPTION), table)

    assert str(actual.value) == str(expected.value)


def test_convert_columnar_table_builds_rows():
    table = ColumnTable([[1, None, 3], ["a", None, "c"]], ["id", "name"])
    result_set = SimpleNamespace(description=DESCRIPTION)
    _assert_rows_for_description(
        ThriftResultSet._convert_columnar_table(result_set, table)
    )


def test_create_json_table_builds_rows():
    result_set = SimpleNamespace(
        description=DESCRIPTION, _convert_json_types=lambda row: list(row)
    )
    _assert_rows_for_description(
        SeaResultSet._create_json_table(result_set, [list(v) for v in EXPECTED_VALUES])
    )
