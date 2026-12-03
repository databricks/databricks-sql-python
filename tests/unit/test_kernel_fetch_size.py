"""Hermetic tests for the cursor fetch-size knobs on the kernel backend.

Covers the maxRows (fetch size) parity criteria for ``use_kernel=True``:

- ``fetchmany(n)`` returns exactly ``n`` rows per call (except the last)
  even when the kernel's own Arrow batch boundaries are larger or
  smaller than ``n`` — arraysize only slices client-side;
- ``arraysize`` / ``buffer_size_bytes`` are accepted but never forwarded
  to the kernel statement: the kernel/SEA transport controls chunk size;
- ``row_limit`` is threaded to the kernel statement's ``set_row_limit``.

No network and no Rust extension dependency: a fake kernel module is
installed before import (same approach as ``test_kernel_client.py``) and
the result-set tests drive ``KernelResultSet`` with a fake handle.
"""

from __future__ import annotations

import sys
import types
from typing import Optional
from unittest.mock import MagicMock

import pytest

# pyarrow is an optional connector dep; both KernelResultSet and the
# kernel client import it eagerly, so this module must skip without it.
pa = pytest.importorskip("pyarrow")


# Install the same session-global fake ``databricks_sql_kernel`` stub
# used by test_kernel_client.py (client.py imports the extension at
# module import time). ``setdefault`` keeps it idempotent when both
# files run in one pytest session.
_fake_kernel_module = types.ModuleType("databricks_sql_kernel")


class _FakeKernelError(Exception):
    def __init__(self, code: str = "Unknown", message: str = "boom") -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.sql_state = None
        self.error_code = None
        self.vendor_code = None
        self.http_status = None
        self.retryable = False
        self.query_id = None
        self.diagnostic_info: Optional[str] = None
        self.display_message: Optional[str] = None
        self.error_details_json: Optional[str] = None


_fake_kernel_module.KernelError = _FakeKernelError  # type: ignore[attr-defined]
_fake_kernel_module.Session = MagicMock()  # type: ignore[attr-defined]
sys.modules.setdefault("databricks_sql_kernel", _fake_kernel_module)

from databricks.sql.auth.authenticators import AccessTokenAuthProvider
from databricks.sql.backend.kernel import client as kernel_client
from databricks.sql.backend.kernel.result_set import KernelResultSet
from databricks.sql.backend.types import CommandId

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class _CountingKernelHandle:
    """Fake kernel result handle that yields configured RecordBatches and
    counts how many times the kernel was actually pulled from."""

    def __init__(self, schema: pa.Schema, batches):
        self._schema = schema
        self._batches = list(batches)
        self.fetch_calls = 0
        self.arrow_calls = 0

    def arrow_schema(self) -> pa.Schema:
        self.arrow_calls += 1
        return self._schema

    def fetch_next_batch(self):
        self.fetch_calls += 1
        if not self._batches:
            return None
        return self._batches.pop(0)

    def close(self):
        pass


def _int_batch(n_rows: int) -> pa.RecordBatch:
    schema = pa.schema([("n", pa.int64())])
    return pa.RecordBatch.from_arrays(
        [pa.array(range(n_rows), type=pa.int64())], schema=schema
    )


def _make_kernel_client() -> kernel_client.KernelDatabricksClient:
    return kernel_client.KernelDatabricksClient(
        server_hostname="example.cloud.databricks.com",
        http_path="/sql/1.0/warehouses/abc",
        auth_provider=AccessTokenAuthProvider("dapi-test"),
        ssl_options=None,
    )


def _make_cursor(arraysize: int = 1000, buffer_size_bytes: int = 4096) -> MagicMock:
    cursor = MagicMock()
    cursor.arraysize = arraysize
    cursor.buffer_size_bytes = buffer_size_bytes
    return cursor


def _make_stmt() -> MagicMock:
    stmt = MagicMock()
    stmt.execute.return_value = MagicMock(
        statement_id="stmt-id",
        arrow_schema=MagicMock(return_value=pa.schema([("x", pa.int64())])),
    )
    return stmt


def _run_execute(c, cursor, stmt, **kwargs):
    c._kernel_session = MagicMock()
    c._kernel_session.statement.return_value = stmt
    args = dict(
        operation="SELECT id FROM range(100000)",
        session_id=MagicMock(),
        max_rows=cursor.arraysize,
        max_bytes=cursor.buffer_size_bytes,
        lz4_compression=False,
        cursor=cursor,
        use_cloud_fetch=False,
        parameters=[],
        async_op=False,
        enforce_embedded_schema_correctness=False,
    )
    args.update(kwargs)
    return c.execute_command(**args)


# ---------------------------------------------------------------------------
# AC-1: fetchmany(n) returns exactly n rows per call across kernel batches
# ---------------------------------------------------------------------------


def test_fetchmany_exact_over_kernel_batches():
    """A kernel result delivered as a 4096-row batch followed by a
    781-row batch (the real shapes seen on DBSQL / Reyden) must be
    re-sliced by ``fetchmany(1000)`` to exactly 1000 rows per call,
    1000, 1000, 1000, 1000 and a final 877 — with no extra kernel
    pulls while a batch is already buffered."""
    handle = _CountingKernelHandle(
        pa.schema([("n", pa.int64())]),
        [_int_batch(4096), _int_batch(781)],
    )
    rs = KernelResultSet(
        connection=MagicMock(),
        backend=MagicMock(),
        kernel_handle=handle,
        command_id=CommandId.from_sea_statement_id("fetch-size-test"),
        arraysize=1000,
        buffer_size_bytes=4096,
    )

    sizes = []
    total = 0
    while True:
        rows = rs.fetchmany(1000)
        if not rows:
            break
        sizes.append(len(rows))
        total += len(rows)

    assert sizes == [1000, 1000, 1000, 1000, 877]
    assert total == 4096 + 781
    # Two data batches plus one end-of-stream probe; no re-fetch while
    # rows were already buffered.
    assert handle.fetch_calls == 3
    assert rs.has_more_rows is False


def test_fetchmany_exact_smaller_than_kernel_batch():
    """Slicing *within* one kernel batch: every fetchmany(1000) on a
    single 4096-row batch returns 1000 rows until only 96 remain."""
    handle = _CountingKernelHandle(pa.schema([("n", pa.int64())]), [_int_batch(4096)])
    rs = KernelResultSet(
        connection=MagicMock(),
        backend=MagicMock(),
        kernel_handle=handle,
        command_id=CommandId.from_sea_statement_id("fetch-size-test"),
        arraysize=1000,
        buffer_size_bytes=4096,
    )
    sizes = [len(rs.fetchmany(1000)) for _ in range(5)]
    assert sizes == [1000, 1000, 1000, 1000, 96]
    assert handle.fetch_calls == 2  # one data batch + end-of-stream probe


# ---------------------------------------------------------------------------
# AC-3: arraysize / buffer_size_bytes are accepted but not forwarded
# ---------------------------------------------------------------------------


def test_arraysize_not_forwarded_to_kernel():
    """``Cursor.execute`` passes ``max_rows=cursor.arraysize`` /
    ``max_bytes=cursor.buffer_size_bytes`` into ``execute_command``, but
    the kernel backend must not forward either to the kernel statement:
    the kernel/SEA transport picks its own chunk size. The only
    statement-level setters that may fire are ``set_sql`` and
    ``set_row_limit`` (plus the internal canceller / execute)."""
    c = _make_kernel_client()
    cursor = _make_cursor(arraysize=1000, buffer_size_bytes=4096)
    stmt = _make_stmt()

    result_set = _run_execute(c, cursor, stmt)

    called_names = [name for name, _args, _kwargs in stmt.method_calls]
    allowed = {"set_sql", "set_row_limit", "canceller", "execute"}
    unexpected = [n for n in called_names if n not in allowed]
    assert unexpected == [], (
        f"kernel statement received unexpected calls (arraysize or "
        f"buffer_size_bytes must not reach the kernel): {unexpected}"
    )
    # No setter may smuggle the fetch-size knobs in under another name —
    # row_limit stays None regardless of arraysize.
    stmt.set_row_limit.assert_called_once_with(None)
    # arraysize is still honored client-side by the result set.
    assert result_set.arraysize == 1000
    assert result_set.buffer_size_bytes == 4096


# ---------------------------------------------------------------------------
# AC-4: row_limit is threaded to the kernel statement
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("row_limit", [None, 0, 500])
def test_execute_passes_row_limit_to_statement(row_limit):
    """``execute_command(row_limit=...)`` must reach the kernel
    statement as ``set_row_limit`` so the SEA request carries the
    result-row limit, independent of ``arraysize``."""
    c = _make_kernel_client()
    cursor = _make_cursor(arraysize=100000)
    stmt = _make_stmt()

    _run_execute(c, cursor, stmt, row_limit=row_limit)

    stmt.set_row_limit.assert_called_once_with(row_limit)
