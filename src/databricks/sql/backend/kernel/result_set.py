"""Streaming ``ResultSet`` over a kernel ``ExecutedStatement`` or
``ResultStream``.

The kernel surfaces two flavours of result-bearing handle:

- ``ExecutedStatement`` — returned by ``Statement.execute()``. Has a
  ``statement_id`` and a ``cancel()`` method.
- ``ResultStream`` — returned by ``Session.metadata().list_*`` and by
  ``ExecutedAsyncStatement.await_result()``. No statement id; no
  cancel.

Both implement the same three methods this class actually calls:
``arrow_schema() / fetch_next_batch() / close()``. ``KernelResultSet``
takes either via the ``kernel_handle`` parameter and treats them
uniformly — the connector's ``ResultSet`` contract doesn't need to
distinguish them.

Buffer shape mirrors the prior ADBC POC's ``AdbcResultSet``: a FIFO
of pyarrow ``RecordBatch``es, fed one batch at a time from the
kernel as the connector calls ``fetch*``. ``fetchmany(n)`` slices
within a batch when ``n`` is smaller than the kernel's natural
batch size; ``fetchall`` drains the whole stream.

Note: ``buffer_size_bytes`` is accepted by the constructor for
contract compatibility with the base ``ResultSet`` but is not
consulted — the kernel backend currently caps buffering by rows
pulled, not bytes. Memory ceilings should be controlled by the
kernel-side batch sizing.
"""

from __future__ import annotations

import logging
from collections import deque
from typing import Any, Deque, List, Optional, TYPE_CHECKING, cast

import pandas
import pyarrow

from databricks.sql.backend.kernel._errors import _kernel, wrap_kernel_exception
from databricks.sql.backend.kernel.type_mapping import description_from_arrow_schema
from databricks.sql.backend.types import CommandId, CommandState
from databricks.sql.result_set import ResultSet
from databricks.sql.types import Row

if TYPE_CHECKING:
    from databricks.sql.client import Connection
    from databricks.sql.backend.kernel.client import KernelDatabricksClient

logger = logging.getLogger(__name__)

# The kernel's native Arrow-to-Row converter. Kernel wheels that predate it
# leave this None, and row fetches keep ``ResultSet._convert_arrow_table``.
_rows_from_arrow = getattr(_kernel, "rows_from_arrow", None)

_INF = float("inf")


def _native_rows(
    table: pyarrow.Table, fields: Row, nan_as_none: bool
) -> Optional[List[Row]]:
    """Convert ``table`` to rows with the kernel's ``rows_from_arrow``.

    Returns None when the installed kernel has no converter or does not
    convert the table's schema.
    """
    if _rows_from_arrow is None:
        return None
    try:
        return _rows_from_arrow(table, fields, nan_as_none)
    except Exception as exc:
        raise wrap_kernel_exception("rows_from_arrow", exc) from exc


class KernelResultSet(ResultSet):
    """Streaming ``ResultSet`` over a kernel handle.

    The ``kernel_handle`` is duck-typed: it must implement
    ``arrow_schema() -> pyarrow.Schema``, ``fetch_next_batch() ->
    Optional[pyarrow.RecordBatch]``, and ``close() -> None``.
    Both ``databricks_sql_kernel.ExecutedStatement`` and
    ``databricks_sql_kernel.ResultStream`` satisfy that contract.
    """

    def __init__(
        self,
        connection: "Connection",
        backend: "KernelDatabricksClient",
        kernel_handle: Any,
        command_id: CommandId,
        arraysize: int,
        buffer_size_bytes: int,
    ):
        try:
            schema = kernel_handle.arrow_schema()
        except Exception as exc:
            raise wrap_kernel_exception("KernelResultSet.arrow_schema", exc) from exc
        super().__init__(
            connection=connection,
            backend=backend,
            arraysize=arraysize,
            buffer_size_bytes=buffer_size_bytes,
            command_id=command_id,
            status=CommandState.RUNNING,
            has_been_closed_server_side=False,
            has_more_rows=True,
            results_queue=None,
            description=description_from_arrow_schema(schema),
            is_staging_operation=False,
            lz4_compressed=False,
            arrow_schema_bytes=None,
        )
        self._kernel_handle = kernel_handle
        self._schema: pyarrow.Schema = schema
        # FIFO of record batches plus a per-head row offset, so
        # partial fetches (fetchmany(n) for n < batch_size) don't
        # re-fetch from the kernel.
        self._buffer: Deque[pyarrow.RecordBatch] = deque()
        self._buffer_offset: int = 0
        # Running count of rows currently buffered (sum of batch
        # sizes minus the head-batch offset). Maintained by
        # _pull_one_batch / _take_buffered / _drain so _buffered_rows
        # stays O(1) instead of walking the deque.
        self._buffered_count: int = 0
        self._exhausted: bool = False
        # Whether the kernel converts this result's schema to rows. Set on
        # the first row fetch, so Arrow-only fetches never probe.
        self._native_rows_eligible: Optional[bool] = None

    # ----- internal helpers -----

    def _pull_one_batch(self) -> bool:
        """Pull the next batch from the kernel into the local buffer.
        Returns True if a batch was added; False if the kernel side
        is exhausted."""
        if self._exhausted:
            return False
        try:
            batch = self._kernel_handle.fetch_next_batch()
        except Exception as exc:
            raise wrap_kernel_exception("fetch_next_batch", exc) from exc
        if batch is None:
            self._exhausted = True
            self.has_more_rows = False
            self.status = CommandState.SUCCEEDED
            return False
        if batch.num_rows > 0:
            self._buffer.append(batch)
            self._buffered_count += batch.num_rows
        return True

    def _ensure_buffered(self, n_rows: int) -> int:
        """Pull batches until ``n_rows`` are buffered or the kernel
        is exhausted. Returns total rows currently buffered."""
        while self._buffered_count < n_rows:
            if not self._pull_one_batch():
                break
        return self._buffered_count

    def _buffered_rows(self) -> int:
        return self._buffered_count

    def _take_buffered(self, n: int) -> pyarrow.Table:
        """Slice up to ``n`` rows out of the buffer; advances state."""
        slices: List[pyarrow.RecordBatch] = []
        remaining = n
        while remaining > 0 and self._buffer:
            head = self._buffer[0]
            avail = head.num_rows - self._buffer_offset
            take = min(avail, remaining)
            slices.append(head.slice(self._buffer_offset, take))
            self._buffer_offset += take
            remaining -= take
            if self._buffer_offset >= head.num_rows:
                self._buffer.popleft()
                self._buffer_offset = 0
        taken = n - remaining
        self._buffered_count -= taken
        self._next_row_index += taken
        if not slices:
            return pyarrow.Table.from_batches([], schema=self._schema)
        return pyarrow.Table.from_batches(slices, schema=self._schema)

    def _drain(self) -> pyarrow.Table:
        """Consume everything left in the buffer + kernel stream
        and return as a single Table."""
        chunks: List[pyarrow.RecordBatch] = []
        if self._buffer and self._buffer_offset > 0:
            head = self._buffer.popleft()
            chunks.append(
                head.slice(self._buffer_offset, head.num_rows - self._buffer_offset)
            )
            self._buffer_offset = 0
        while self._buffer:
            chunks.append(self._buffer.popleft())
        if not self._exhausted:
            while True:
                try:
                    batch = self._kernel_handle.fetch_next_batch()
                except Exception as exc:
                    raise wrap_kernel_exception("fetch_next_batch", exc) from exc
                if batch is None:
                    self._exhausted = True
                    self.has_more_rows = False
                    self.status = CommandState.SUCCEEDED
                    break
                if batch.num_rows > 0:
                    chunks.append(batch)
        rows = sum(c.num_rows for c in chunks)
        self._buffered_count = 0
        self._next_row_index += rows
        if not chunks:
            return pyarrow.Table.from_batches([], schema=self._schema)
        return pyarrow.Table.from_batches(chunks, schema=self._schema)

    def _row_fields(self) -> Row:
        return Row(*[c[0] for c in self.description])

    def _nan_as_none(self) -> bool:
        # The pandas conversion maps NaN to None; disable_pandas keeps NaN.
        return self.connection.disable_pandas is not True

    def _use_native_rows(self) -> bool:
        """Whether this row fetch converts with the kernel's
        ``rows_from_arrow`` instead of ``_convert_arrow_table``."""
        if self._native_rows_eligible is None:
            # Eligibility depends on the schema alone, so probe it once
            # with an empty table.
            self._native_rows_eligible = (
                _native_rows(
                    pyarrow.Table.from_batches([], schema=self._schema),
                    self._row_fields(),
                    self._nan_as_none(),
                )
                is not None
            )
        if not self._native_rows_eligible:
            return False
        # With pandas' deprecated mode.use_inf_as_na option on, the pandas
        # conversion also maps +/-inf to None. pandas 3 removed the option.
        return not (self._nan_as_none() and pandas.isna(_INF))

    def _convert_rows(self, table: pyarrow.Table) -> List[Row]:
        if not self._use_native_rows():
            return self._convert_arrow_table(table)
        return cast(
            List[Row], _native_rows(table, self._row_fields(), self._nan_as_none())
        )

    # ----- Arrow fetches -----

    def fetchall_arrow(self) -> pyarrow.Table:
        return self._drain()

    def fetchmany_arrow(self, size: int) -> pyarrow.Table:
        if size < 0:
            raise ValueError(f"fetchmany_arrow size must be >= 0, got {size}")
        if size == 0:
            return pyarrow.Table.from_batches([], schema=self._schema)
        self._ensure_buffered(size)
        return self._take_buffered(size)

    # ----- Row fetches -----

    def fetchone(self) -> Optional[Row]:
        self._ensure_buffered(1)
        if self._buffered_rows() == 0:
            return None
        table = self._take_buffered(1)
        rows = self._convert_rows(table)
        return rows[0] if rows else None

    def fetchmany(self, size: int) -> List[Row]:
        if size < 0:
            raise ValueError(f"fetchmany size must be >= 0, got {size}")
        if size == 0:
            return []
        self._ensure_buffered(size)
        table = self._take_buffered(size)
        return self._convert_rows(table)

    def fetchall(self) -> List[Row]:
        if not self._use_native_rows():
            return self._convert_arrow_table(self._drain())
        # Convert each batch as it is pulled, so the rest of the result is
        # never held as one Arrow table next to its rows.
        fields = self._row_fields()
        nan_as_none = self._nan_as_none()
        rows: List[Row] = []
        while self._ensure_buffered(1) > 0:
            batch_rows = _native_rows(
                self._take_buffered(self._buffered_count), fields, nan_as_none
            )
            rows += cast(List[Row], batch_rows)
        return rows

    def close(self) -> None:
        """Close the underlying kernel handle and notify the backend.

        Idempotent — the kernel's own ``close()`` is idempotent, and
        we guard against repeated calls so partially-drained streams
        don't double-decrement reference counts.

        Skipped entirely when the parent connection is already
        closed. A ``__del__``-driven close arriving after
        connection-close would otherwise issue a kernel call into an
        already-disposed session.
        """
        if self._kernel_handle is None:
            return
        if not self.connection.open:
            self._kernel_handle = None
            self._buffer.clear()
            self._buffered_count = 0
            self._exhausted = True
            self.has_been_closed_server_side = True
            self.status = CommandState.CLOSED
            return
        try:
            self._kernel_handle.close()
        except Exception as exc:
            # close() failures are not actionable at the connector
            # level; log and swallow so the cursor's __del__ /
            # connection close path stays clean.
            logger.warning("Error closing kernel handle: %s", exc)
        # Honor the base ``ResultSet`` contract: notify the backend.
        # For async results, ``backend.close_command`` drops the
        # retained owning handle and parent Statement. Sync-execute and
        # metadata paths never registered in ``_async_handles`` to begin
        # with, so this call is tolerant bookkeeping for them.
        backend = cast("KernelDatabricksClient", self.backend)
        try:
            backend.close_command(self.command_id)
        except Exception as exc:
            logger.warning(
                "backend.close_command from result-set close failed: %s", exc
            )
        self._buffer.clear()
        self._buffered_count = 0
        self._kernel_handle = None
        self._exhausted = True
        self.has_been_closed_server_side = True
        self.status = CommandState.CLOSED
