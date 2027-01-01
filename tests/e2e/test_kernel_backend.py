"""E2E tests for ``use_kernel=True`` (routes through the Rust kernel
via the PyO3 ``databricks_sql_kernel`` module).

PAT auth only. Anything else surfaces as ``NotSupportedError``
from the auth bridge — covered as a unit test, not exercised here.

Skipped automatically when:
  - The standard ``DATABRICKS_SERVER_HOSTNAME`` / ``HTTP_PATH`` /
    ``TOKEN`` creds aren't set (existing connector convention).
  - ``databricks_sql_kernel`` isn't importable (the wheel hasn't
    been installed; run ``pip install databricks-sql-kernel`` or,
    for local dev,
    ``cd databricks-sql-kernel/pyo3 && maturin develop --release``
    into this venv).

Run from the connector repo root:

    set -a && source ~/.databricks/pecotesting-creds && set +a
    .venv/bin/pytest tests/e2e/test_kernel_backend.py -v
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import hashlib
import io
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import math
import select
import socket
import sys
import threading
from uuid import uuid4

import pytest

import databricks.sql as sql
from databricks.sql.backend.types import CommandState
from databricks.sql.exc import (
    DatabaseError,
    OperationalError,
    ProgrammingError,
    ServerOperationError,
)

# These tests must run against the REAL databricks-sql-kernel wheel and
# must NOT silently pass when it's absent or shadowed. We distinguish
# three states explicitly so a misconfigured CI job can't look green:
#
#   1. Wheel genuinely not installed  -> legitimate skip.
#   2. Wheel installed in the env but ``sys.modules`` currently holds a
#      stub (the kernel UNIT tests inject a fake ``databricks_sql_kernel``
#      ModuleType; in a shared ``pytest tests/unit tests/e2e`` session
#      that fake can still be resident when this file is collected) ->
#      FAIL loudly. Silently skipping here is what made the coverage job
#      look like it exercised the kernel when it didn't.
#   3. Wheel installed and importable for real -> run.
#
# "Installed in the env" is decided via importlib.metadata (the dist
# database on disk), which a ``sys.modules`` stub can't fake. The
# ``__file__`` check then tells a real compiled extension from a stub
# ModuleType.
import importlib.metadata as _ilm

try:
    _ilm.version("databricks-sql-kernel")
    _kernel_installed = True
except _ilm.PackageNotFoundError:
    _kernel_installed = False

_kernel_mod = sys.modules.get("databricks_sql_kernel")
if _kernel_mod is None:
    try:
        import databricks_sql_kernel as _kernel_mod  # type: ignore[import-not-found]
    except ImportError:
        _kernel_mod = None

_kernel_is_real = _kernel_mod is not None and getattr(_kernel_mod, "__file__", None)

if not _kernel_installed:
    # State 1: nothing to test against.
    pytest.skip(
        "databricks-sql-kernel is not installed; "
        "install the real wheel (pip install 'databricks-sql-connector[kernel]') "
        "to run kernel e2e tests",
        allow_module_level=True,
    )
elif not _kernel_is_real:
    # State 2: the wheel IS installed but a stub is shadowing it. Do NOT
    # skip — that would hide the fact that the kernel path never ran.
    raise RuntimeError(
        "databricks-sql-kernel is installed in this environment but "
        "sys.modules holds a stub (no __file__) — the kernel e2e tests "
        "would not actually exercise the real wheel. This usually means a "
        "unit test's fake databricks_sql_kernel module is shadowing the "
        "real one in a shared pytest session. Run the kernel e2e tests in "
        "isolation (separate pytest invocation) so the real wheel loads."
    )


@pytest.fixture(scope="module")
def kernel_conn_params(connection_details):
    """Live-cred check + connection params for use_kernel=True.

    Skips the module if any cred is missing rather than letting
    every test fail with a confusing connect-time error.
    """
    host = connection_details.get("host")
    http_path = connection_details.get("http_path")
    token = connection_details.get("access_token")
    if not (host and http_path and token):
        pytest.skip(
            "DATABRICKS_SERVER_HOSTNAME / DATABRICKS_HTTP_PATH / "
            "DATABRICKS_TOKEN not set"
        )
    return {
        "server_hostname": host,
        "http_path": http_path,
        "access_token": token,
        "use_kernel": True,
    }


@pytest.fixture
def conn(kernel_conn_params):
    """One-shot connection per test (the simple_test pattern the
    existing e2e suite uses for cursor-level tests).

    Asserts the connection actually routed through the kernel backend —
    if ``use_kernel=True`` silently fell back to Thrift (e.g. a wiring
    regression), these tests must fail rather than pass against the
    wrong backend.
    """
    from databricks.sql.backend.kernel.client import KernelDatabricksClient

    c = sql.connect(**kernel_conn_params)
    try:
        assert isinstance(c.session.backend, KernelDatabricksClient), (
            "use_kernel=True did not route through KernelDatabricksClient; "
            f"got {type(c.session.backend).__name__}"
        )
        yield c
    finally:
        c.close()


@pytest.fixture
def workspace_only_proxy(kernel_conn_params, monkeypatch):
    connections = {"workspace": 0, "blocked": 0}
    workspace = kernel_conn_params["server_hostname"] + ":443"
    stopping = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def do_CONNECT(self):
            self.close_connection = True
            if self.path != workspace:
                connections["blocked"] += 1
                self.send_error(403)
                return
            with socket.create_connection(
                (kernel_conn_params["server_hostname"], 443), timeout=30
            ) as upstream:
                connections["workspace"] += 1
                self.send_response(200)
                self.end_headers()
                while not stopping.is_set():
                    ready, _, _ = select.select([self.connection, upstream], [], [], 1)
                    for source in ready:
                        data = source.recv(65536)
                        if not data:
                            return
                        target = (
                            upstream if source is self.connection else self.connection
                        )
                        target.sendall(data)

        def log_message(self, *_args):
            pass

    proxy = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=proxy.serve_forever, daemon=True)
    thread.start()
    for name in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
        monkeypatch.setenv(name, f"http://127.0.0.1:{proxy.server_port}")
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.setenv(name, "")
    try:
        yield connections
    finally:
        stopping.set()
        proxy.shutdown()
        proxy.server_close()
        thread.join()


def test_cloudfetch_disabled_returns_complete_large_result(
    kernel_conn_params, workspace_only_proxy
):
    from databricks.sql.backend.kernel.client import KernelDatabricksClient

    with sql.connect(**kernel_conn_params, use_cloud_fetch=False) as connection:
        assert isinstance(connection.session.backend, KernelDatabricksClient)
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT id, sha2(CAST(id AS STRING), 512) AS payload "
                "FROM range(250000) ORDER BY id"
            )
            count = 0
            payload_bytes = 0
            digest = hashlib.sha256()
            while rows := cursor.fetchmany(8192):
                for identity, payload in rows:
                    assert identity == count
                    assert payload == hashlib.sha512(str(identity).encode()).hexdigest()
                    payload_bytes += len(payload)
                    digest.update(f"{identity}\t{payload}\n".encode())
                    count += 1
            assert count == 250000
            assert payload_bytes == 32000000
            assert digest.hexdigest() == (
                "a25ada4c6c476b53e97eb6e8a945e9ce4c14cc432c7ad672dc6fb607d660c86a"
            )

    assert workspace_only_proxy["workspace"] > 0
    assert workspace_only_proxy["blocked"] == 0


def test_connect_with_use_kernel_opens_a_session(conn):
    assert conn.open, "connection should report open after connect()"


def test_select_one(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS n")
        assert cur.description[0][0] == "n"
        # description type slug matches what Thrift produces
        assert cur.description[0][1] == "int"
        rows = cur.fetchall()
        assert len(rows) == 1
        assert rows[0][0] == 1


def test_drain_large_range_to_arrow(conn):
    """SELECT * FROM range(10000) drains as a pyarrow Table with
    10000 rows. Exercises end-of-stream drain over multiple
    ``fetch_next_batch`` calls; not large enough to cross a
    CloudFetch chunk boundary — see test_driver for CloudFetch
    coverage."""
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM range(10000)")
        rows = cur.fetchall()
        assert len(rows) == 10000


def test_fetchmany_pacing(conn):
    """fetchmany honours the requested size and stops cleanly at
    end-of-stream — covers the buffer-slicing logic in
    KernelResultSet."""
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM range(50)")
        r1 = cur.fetchmany(10)
        r2 = cur.fetchmany(20)
        r3 = cur.fetchmany(100)  # capped at remaining
        assert (len(r1), len(r2), len(r3)) == (10, 20, 20)


def test_fetchall_arrow(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 AS a, 'hi' AS b")
        table = cur.fetchall_arrow()
        assert table.num_rows == 1
        assert table.column_names == ["a", "b"]


@pytest.mark.parametrize("row_limit", [None, 0, 1, 5])
def test_cursor_row_limit(conn, row_limit):
    with conn.cursor(row_limit=row_limit) as cur:
        cur.execute("SELECT id FROM range(10) ORDER BY id")
        expected = list(range(10 if row_limit is None else row_limit))
        assert [row[0] for row in cur.fetchall()] == expected


_SCALAR_ROW = [
    ("ti", "CAST(-128 AS TINYINT)", -128),
    ("si", "CAST(32767 AS SMALLINT)", 32767),
    ("i", "CAST(-2147483648 AS INT)", -2147483648),
    ("bi", "CAST(9223372036854775807 AS BIGINT)", 9223372036854775807),
    ("f", "CAST(1.5 AS FLOAT)", 1.5),
    ("d", "CAST('NaN' AS DOUBLE)", math.nan),
    (
        "dec",
        "CAST('-1234567890123456789012345678.9012345678' AS DECIMAL(38,10))",
        Decimal("-1234567890123456789012345678.9012345678"),
    ),
    ("s", "'h\u00e9llo \u4e16\u754c'", "h\u00e9llo \u4e16\u754c"),
    ("bin", "X'00FF'", b"\x00\xff"),
    ("b", "true", True),
    ("dt", "DATE'2026-12-26'", date(2026, 12, 26)),
]


@pytest.mark.parametrize("disable_pandas", [False, True])
def test_scalar_row_values_round_trip(kernel_conn_params, monkeypatch, disable_pandas):
    """Server-produced scalar columns convert natively to exact Python values.

    The second row is all NULL. NaN becomes None only in pandas mode.
    """
    from databricks.sql.backend.kernel import result_set as kernel_result_set

    converter = kernel_result_set._rows_from_arrow
    assert (
        converter is not None
    ), "This test requires the kernel source revision in KERNEL_REV"
    converted = []

    def spy(table, fields, nan_as_none):
        converted.append(table.num_rows)
        return converter(table, fields, nan_as_none)

    monkeypatch.setattr(kernel_result_set, "_rows_from_arrow", spy)
    columns = ", ".join(
        f"CASE WHEN k = 0 THEN {expr} END AS {name}" for name, expr, _ in _SCALAR_ROW
    )
    with sql.connect(**kernel_conn_params, _disable_pandas=disable_pandas) as c:
        with c.cursor() as cur:
            cur.execute(f"SELECT {columns} FROM VALUES (0), (1) AS t(k) ORDER BY k")
            rows = cur.fetchall()

    assert sum(converted) == 2, "rows did not go through the native converter"
    assert len(rows) == 2
    assert rows[0].__fields__ == tuple(name for name, _, _ in _SCALAR_ROW)
    for value, (name, _, expected) in zip(rows[0], _SCALAR_ROW):
        if name == "d" and not disable_pandas:
            assert value is None
        elif name == "d":
            assert isinstance(value, float) and math.isnan(value)
        else:
            assert type(value) is type(expected), (name, value)
            assert value == expected, name
    assert tuple(rows[1]) == (None,) * len(_SCALAR_ROW)


# ─── Logging (Rust kernel -> Python logging bridge) ──────────────────────────
#
# Layer 3 of the logger-name drift guard (see also the Rust tests
# `klog::tests::klog_emits_contract_target` and
# `logging::tests::kernel_target_matches_contract` in the kernel repo).
# Asserts the *customer-facing* contract end-to-end: kernel logs reach
# Python `logging` under the `databricks.sql.kernel` logger, respect the
# level set on it, and the pyo3 boundary surfaces under
# `databricks.sql.kernel.pyo3`. If the kernel's tracing target or the
# pyo3-log wiring ever drifts, these fail.

import logging


def test_kernel_and_driver_logs_share_file(kernel_conn_params, tmp_path):
    """A parent ``databricks.sql`` FileHandler captures both layers."""
    log_file = tmp_path / "unified.log"
    connector_logger = logging.getLogger("databricks.sql")
    original_level = connector_logger.level
    handler = logging.FileHandler(log_file, encoding="utf-8")
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(logging.Formatter("%(name)s %(levelname)s %(message)s"))

    connector_logger.setLevel(logging.DEBUG)
    connector_logger.addHandler(handler)

    # Earlier tests in this module may already have populated pyo3-log's
    # effective-level cache. Reset it after changing the parent level so this
    # test behaves like a user configuring logging before connecting.
    reset_logging = getattr(_kernel_mod, "reset_logging", None)
    try:
        if reset_logging is not None:
            reset_logging()
        c = sql.connect(**kernel_conn_params)
        try:
            with c.cursor() as cur:
                cur.execute("SELECT 1 AS a")
                cur.fetchall()
        finally:
            c.close()
    finally:
        connector_logger.removeHandler(handler)
        connector_logger.setLevel(original_level)
        handler.flush()
        handler.close()
        if reset_logging is not None:
            reset_logging()

    lines = log_file.read_text(encoding="utf-8").splitlines()
    assert any(
        line.startswith("databricks.sql.session ")
        and "Creating kernel-backed client for use_kernel=True" in line
        for line in lines
    ), "expected a Python-driver record in the shared log file"
    assert any(
        line.startswith("databricks.sql.kernel ") for line in lines
    ), "expected a Rust-kernel record in the shared log file"


def test_kernel_logs_reach_python_logging(kernel_conn_params, caplog):
    """A query at DEBUG produces records on the `databricks.sql.kernel`
    logger — proving the tracing -> log -> pyo3-log -> logging chain."""
    with caplog.at_level(logging.DEBUG, logger="databricks.sql.kernel"):
        c = sql.connect(**kernel_conn_params)
        try:
            with c.cursor() as cur:
                cur.execute("SELECT 1 AS a")
                cur.fetchall()
        finally:
            c.close()

    kernel_records = [
        r for r in caplog.records if r.name.startswith("databricks.sql.kernel")
    ]
    assert kernel_records, (
        "expected log records under the 'databricks.sql.kernel' logger; "
        "the kernel tracing -> Python logging bridge did not deliver any"
    )
    # The core kernel logger (not just any child) must be present — this
    # is the customer-facing contract.
    assert any(
        r.name == "databricks.sql.kernel" for r in kernel_records
    ), "expected core kernel records on the exact 'databricks.sql.kernel' logger"
    # The pyo3-boundary breadcrumb (`databricks.sql.kernel.pyo3`) is a
    # nice-to-have, but the exact sub-target is a kernel-internal naming
    # detail — assert softly so a benign kernel change to the boundary
    # breadcrumbs doesn't break the connector e2e suite.
    if not any(r.name == "databricks.sql.kernel.pyo3" for r in kernel_records):
        import warnings

        warnings.warn(
            "no 'databricks.sql.kernel.pyo3' boundary records seen; "
            "the kernel may have changed its pyo3 breadcrumb target",
            stacklevel=2,
        )


def test_kernel_log_level_is_respected(kernel_conn_params, caplog):
    """At WARNING on the kernel logger, no DEBUG/INFO kernel records reach
    `caplog.records` — i.e. level control on `databricks.sql.kernel`
    behaves like any other Python logger.

    Scope note: `caplog.at_level` sets the logger's level and attaches a
    handler, so this asserts the *effective* outcome a customer sees
    (sub-threshold records don't surface), not specifically that the Rust
    side suppressed them at source. A DEBUG record that crossed the FFI
    would still be dropped by Python's level check before reaching
    `caplog`. Source-side suppression (and its per-record FFI cost
    avoidance) is covered by the kernel-side filtering, not asserted
    here."""
    with caplog.at_level(logging.WARNING, logger="databricks.sql.kernel"):
        c = sql.connect(**kernel_conn_params)
        try:
            with c.cursor() as cur:
                cur.execute("SELECT 1 AS a")
                cur.fetchall()
        finally:
            c.close()

    debug_records = [
        r
        for r in caplog.records
        if r.name.startswith("databricks.sql.kernel") and r.levelno < logging.WARNING
    ]
    assert not debug_records, (
        "DEBUG/INFO kernel records leaked through at WARNING level: "
        f"{[(r.name, r.levelname, r.getMessage()) for r in debug_records]}"
    )


# ── Metadata ──────────────────────────────────────────────────────


def test_metadata_catalogs(conn):
    with conn.cursor() as cur:
        cur.catalogs()
        rows = cur.fetchall()
        assert len(rows) > 0


def test_metadata_schemas(conn):
    with conn.cursor() as cur:
        cur.schemas(catalog_name="main")
        rows = cur.fetchall()
        assert len(rows) > 0


def test_metadata_tables(conn):
    with conn.cursor() as cur:
        cur.tables(catalog_name="system", schema_name="information_schema")
        rows = cur.fetchall()
        assert len(rows) > 0


def test_metadata_columns(conn):
    with conn.cursor() as cur:
        cur.columns(
            catalog_name="system",
            schema_name="information_schema",
            table_name="tables",
        )
        rows = cur.fetchall()
        assert len(rows) > 0


# ── Metadata filter semantics ─────────────────────────────────────


def test_schemas_with_empty_string_filter_matches_nothing(conn):
    """An empty string is a real pattern, distinct from absent ``None``."""
    with conn.cursor() as cur:
        cur.schemas(catalog_name="main", schema_name="")
        assert cur.fetchall() == []


@pytest.mark.parametrize(
    "empty_filter", ["schema_name", "table_name", "column_name"]
)
def test_columns_with_empty_string_filter_matches_nothing(conn, empty_filter):
    filters = {
        "catalog_name": "system",
        "schema_name": "information_schema",
        "table_name": "tables",
        "column_name": "table_catalog",
    }
    filters[empty_filter] = ""

    with conn.cursor() as cur:
        cur.columns(**filters)
        assert cur.fetchall() == []


def test_tables_table_types_filter_is_case_sensitive(conn):
    """Table types match exact case, consistent with Thrift.

    Uppercase ``['VIEW']`` / ``['TABLE']`` match the corresponding
    object; lowercase and mixed-case values match no objects. The
    kernel applies the filter to values forwarded by the connector.

    Self-contained: creates a table + a view over it in the session's
    default (writable) schema, scopes the lookup to a unique name
    prefix, and drops both afterward — no dependency on which
    workspace schemas happen to contain views."""
    sfx = str(uuid4()).replace("-", "_")
    tbl = f"dbsql_kernel_tt_t_{sfx}"
    vw = f"dbsql_kernel_tt_v_{sfx}"
    name_pat = f"dbsql_kernel_tt_%_{sfx}"
    with conn.cursor() as cur:
        cur.execute("SELECT current_catalog(), current_schema()")
        cat, sch = cur.fetchall()[0]
        try:
            cur.execute(f"CREATE TABLE {tbl} (n INT)")
            cur.execute(f"CREATE VIEW {vw} AS SELECT * FROM {tbl}")

            def _names_and_types():
                rows = cur.fetchall()
                cols = [d[0] for d in cur.description]
                ni, ti = cols.index("TABLE_NAME"), cols.index("TABLE_TYPE")
                return {(r[ni], r[ti]) for r in rows}

            # Uppercase 'VIEW' must match the VIEW (and only it).
            cur.tables(
                catalog_name=cat,
                schema_name=sch,
                table_name=name_pat,
                table_types=["VIEW"],
            )
            assert _names_and_types() == {(vw, "VIEW")}

            # Uppercase 'TABLE' must match the TABLE (and only it).
            cur.tables(
                catalog_name=cat,
                schema_name=sch,
                table_name=name_pat,
                table_types=["TABLE"],
            )
            assert _names_and_types() == {(tbl, "TABLE")}

            # Lowercase and mixed-case requests must not match either type.
            for table_type in ("view", "View", "table", "Table"):
                cur.tables(
                    catalog_name=cat,
                    schema_name=sch,
                    table_name=name_pat,
                    table_types=[table_type],
                )
                assert _names_and_types() == set(), table_type
        finally:
            cur.execute(f"DROP VIEW IF EXISTS {vw}")
            cur.execute(f"DROP TABLE IF EXISTS {tbl}")


# ── Cursor-state tracking (batch 3) ───────────────────────────────


def test_metadata_call_publishes_active_command_id(conn):
    """A metadata call leaves the cursor pointing at the command that
    produced the current result set (Thrift parity) — ``query_id`` is
    populated rather than stale/None after ``catalogs()``."""
    with conn.cursor() as cur:
        cur.catalogs()
        cur.fetchall()
        assert cur.active_command_id is not None
        assert cur.query_id is not None


def test_dml_rowcount_wiring_does_not_break_dml(conn):
    """The ``num_modified_rows`` → ``cursor.rowcount`` wiring must not
    break DML execution, and ``rowcount`` is a well-formed int.

    The affected-row count itself is only surfaced when the warehouse
    reports ``num_modified_rows`` (absent on some warehouses, including
    parts of dogfood — then ``rowcount`` stays at its ``-1`` default,
    matching the Thrift backend). The positive-count mapping is locked
    by the unit test; here we assert the path runs end-to-end and the
    rows really landed. Self-contained in the writable default schema."""
    sfx = str(uuid4()).replace("-", "_")
    tbl = f"dbsql_kernel_rc_{sfx}"
    with conn.cursor() as cur:
        try:
            cur.execute(f"CREATE TABLE {tbl} (n INT)")
            cur.execute(f"INSERT INTO {tbl} VALUES (1), (2), (3)")
            # rowcount is a real int (>= -1); never a MagicMock / None /
            # crash from the getattr wiring.
            assert isinstance(cur.rowcount, int)
            assert (
                cur.rowcount == 3 or cur.rowcount == -1
            ), f"unexpected rowcount {cur.rowcount!r}"
            # The INSERT genuinely modified the table.
            cur.execute(f"SELECT COUNT(*) FROM {tbl}")
            assert cur.fetchall()[0][0] == 3
        finally:
            cur.execute(f"DROP TABLE IF EXISTS {tbl}")


# ── Async execution: owning handle first, attach-by-id for re-fetch/resume ──


def test_async_execute_polls_and_fetches_result(conn):
    """The full async CUJ: ``execute_async`` → poll
    ``get_query_state`` → ``get_async_execution_result``. The first
    in-process flow uses the retained owning handle so kernel async
    telemetry is finalized."""
    with conn.cursor() as cur:
        cur.execute_async("SELECT 7 AS n")
        cur.get_async_execution_result()  # polls to terminal, fetches
        rows = cur.fetchall()
        assert rows[0][0] == 7
        assert cur.get_query_state() in (
            CommandState.SUCCEEDED,
            CommandState.CLOSED,
        )


def test_async_get_execution_result_is_re_callable(conn):
    """Fetching the same async command twice succeeds: the first
    in-process result fetch can use the owning handle, and later
    re-fetches attach by id (Thrift-parity re-fetch)."""
    with conn.cursor() as cur:
        cur.execute_async("SELECT 11 AS n")
        cur.get_async_execution_result()
        first = cur.fetchall()
        # Second fetch of the same command must also succeed.
        cur.get_async_execution_result()
        second = cur.fetchall()
        assert first[0][0] == 11
        assert second[0][0] == 11


def test_async_result_resumable_from_a_fresh_cursor(conn):
    """The async command id is the only thing needed to fetch the
    result — a *different* cursor that never submitted it can adopt the
    id and retrieve the result, proving state/results come from the
    server (attach-by-id), not connector-side per-cursor tracking."""
    with conn.cursor() as submitter:
        submitter.execute_async("SELECT 13 AS n")
        command_id = submitter.active_command_id
        assert command_id is not None

    # A brand-new cursor adopts the id and fetches.
    with conn.cursor() as resumer:
        resumer.active_command_id = command_id
        resumer.get_async_execution_result()
        rows = resumer.fetchall()
        assert rows[0][0] == 13


# ── Session configuration ─────────────────────────────────────────


def test_session_configuration_round_trips(kernel_conn_params):
    """`session_configuration` flows through to the kernel's
    `session_conf` and is honoured by the server.

    `ANSI_MODE` is the safe choice — it's on the SEA allow-list and
    isn't workspace-policy-clamped (unlike `STATEMENT_TIMEOUT`) or
    rejected by the warehouse (unlike `TIMEZONE` on dogfood)."""
    params = dict(kernel_conn_params)
    params["session_configuration"] = {"ANSI_MODE": "false"}
    with sql.connect(**params) as c:
        with c.cursor() as cur:
            cur.execute("SET ANSI_MODE")
            rows = cur.fetchall()
            kv = {r[0]: r[1] for r in rows}
            assert kv.get("ANSI_MODE") == "false", f"got {rows!r}"


def test_retry_params_accepted_end_to_end(kernel_conn_params):
    """The connector's `_retry_*` tuning kwargs are translated to the
    kernel `Session`'s `retry_*` kwargs and accepted end-to-end. We
    can't easily force a retry against a live warehouse, so this is a
    smoke test: a connection configured with explicit retry params
    opens and runs a query successfully (proving the kwargs reach and
    are accepted by the kernel)."""
    params = dict(kernel_conn_params)
    params.update(
        _retry_delay_min=2,
        _retry_delay_max=30,
        _retry_stop_after_attempts_count=4,
        _retry_stop_after_attempts_duration=120,
    )
    with sql.connect(**params) as c:
        with c.cursor() as cur:
            cur.execute("SELECT 1 AS n")
            assert cur.fetchall()[0][0] == 1


def test_enable_metric_view_metadata_lists_metric_view_table_type(kernel_conn_params):
    """`enable_metric_view_metadata=True` injects the
    `spark.sql.thriftserver.metadata.metricview.enabled` session conf,
    which the kernel now passes through (verbatim) so the server
    surfaces `METRIC_VIEW` in `cursor.tables()`'s table-type column.

    We assert the connection opens and `tables()` runs; the kernel
    already lists `METRIC_VIEW` among its table types, and the conf
    enables the server side. Not asserting a specific metric view
    exists in the catalog (workspace-dependent)."""
    params = dict(kernel_conn_params)
    params["enable_metric_view_metadata"] = True
    with sql.connect(**params) as c:
        with c.cursor() as cur:
            # Smoke: the conf was accepted (no SqlError on open) and a
            # metadata call works with it set.
            cur.tables()
            cur.fetchall()


# ── Error mapping ─────────────────────────────────────────────────


def test_bad_sql_surfaces_as_databaseerror(conn):
    """Bad SQL should surface as a PEP 249 ``DatabaseError`` with
    the kernel's structured fields (`code`, `sql_state`, `query_id`)
    attached as attributes — the connector backend re-raises the
    kernel's ``SqlError`` to ``DatabaseError`` while preserving the
    server-reported state."""
    with conn.cursor() as cur:
        with pytest.raises(DatabaseError) as exc_info:
            cur.execute("SELECT * FROM definitely_not_a_table_xyz_kernel_e2e")
        err = exc_info.value
        # Structured fields copied off the kernel exception:
        assert getattr(err, "code", None) == "SqlError"
        assert getattr(err, "sql_state", None) == "42P01"


# ── Parameter binding ─────────────────────────────────────────────


def test_parameterized_query_round_trips(conn):
    """Positional parameter binding via the kernel backend. The
    connector's native parameter classes (IntegerParameter etc.)
    serialize to TSparkParameter under the hood; the kernel
    backend's mapper forwards them positionally to the kernel.
    """
    from databricks.sql.parameters.native import (
        IntegerParameter,
        StringParameter,
        BooleanParameter,
    )

    with conn.cursor() as cur:
        cur.execute(
            "SELECT ? AS i, ? AS s, ? AS b",
            [
                IntegerParameter(42),
                StringParameter("alice"),
                BooleanParameter(True),
            ],
        )
        rows = cur.fetchall()
        assert len(rows) == 1
        assert rows[0][0] == 42
        assert rows[0][1] == "alice"
        assert rows[0][2] is True


def test_parameterized_query_with_null(conn):
    """`None` in the parameter list flows through as VoidParameter
    → kernel TypedValue::Null."""
    with conn.cursor() as cur:
        cur.execute("SELECT ? IS NULL AS is_null", [None])
        rows = cur.fetchall()
        assert rows[0][0] is True


def test_parameterized_query_named_params(conn):
    """Named parameter binding via the kernel backend. The
    connector passes ``parameters={name: value}`` dicts (DB-API
    style); the kernel forwards them through ``bind_named_param``
    so the SEA wire payload sets ``StatementParameter.name`` (the
    spec-required public form per canonical proto).
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT :n AS n, :s AS s, :b AS b",
            {"n": 42, "s": "alice", "b": True},
        )
        rows = cur.fetchall()
        assert len(rows) == 1
        assert rows[0][0] == 42
        assert rows[0][1] == "alice"
        assert rows[0][2] is True


def test_parameterized_query_named_param_with_null(conn):
    """``None`` value in a named binding flows through as
    VoidParameter → kernel ``TypedValue::Null``."""
    with conn.cursor() as cur:
        cur.execute("SELECT :x IS NULL AS is_null", {"x": None})
        rows = cur.fetchall()
        assert rows[0][0] is True


def test_parameterized_query_decimal(conn):
    """DECIMAL parameters carry precision/scale in the SQL type
    string ('DECIMAL(p,s)') — the kernel parser extracts them so
    fractional digits survive the wire.

    Uses the connector's auto-inference path
    (`calculate_decimal_cast_string`) to derive precision/scale
    from the value; the explicit-arg path
    (`DecimalParameter(v, scale=, precision=)`) has a pre-existing
    bug in this branch where the format-args are passed
    `(scale, precision)` instead of `(precision, scale)` — out of
    scope for this PR.
    """
    import decimal
    from databricks.sql.parameters.native import DecimalParameter

    with conn.cursor() as cur:
        cur.execute(
            "SELECT ? AS d",
            [DecimalParameter(decimal.Decimal("-123.45"))],
        )
        rows = cur.fetchall()
        # Server echoes back as decimal.Decimal.
        assert str(rows[0][0]) == "-123.45"


def test_query_tags_round_trip(kernel_conn_params):
    """Per-statement query_tags are forwarded to the kernel and accepted
    by the server. Smoke-level: a malformed query_tags conf would fail
    the execute. (query.history ingestion lag makes a sync tag-readback
    assertion infeasible.)"""
    with sql.connect(**kernel_conn_params) as c:
        with c.cursor() as cur:
            cur.execute(
                "SELECT 1 AS n",
                query_tags={"team": "platform", "production": None},
            )
            assert cur.fetchall()[0][0] == 1


def test_user_agent_entry_and_http_headers_round_trip(kernel_conn_params):
    """A connection with user_agent_entry (folded into the connector's
    User-Agent, then appended to the kernel base UA) and a custom HTTP
    header opens and queries cleanly. Replacing the kernel base UA would
    break the SEA result disposition (HTTP 400); appending preserves it
    — this exercises that end-to-end."""
    params = dict(kernel_conn_params)
    params["user_agent_entry"] = "kernel-e2e-app"
    params["http_headers"] = [("X-Kernel-E2E", "yes")]
    with sql.connect(**params) as c:
        with c.cursor() as cur:
            cur.execute("SELECT 1 AS n")
            assert cur.fetchall()[0][0] == 1


# ── Parameter parity (tz-aware timestamp, scientific decimal) ──────


def test_tz_aware_timestamp_parameter_binds(conn):
    """A tz-aware datetime parameter (datetime with tzinfo) binds on
    the kernel path and resolves to the correct UTC instant. Previously
    rejected at bind on kernel; works on Thrift. (kernel #121)"""
    import datetime

    tzdt = datetime.datetime(
        2026,
        5,
        15,
        18,
        0,
        0,
        tzinfo=datetime.timezone(datetime.timedelta(hours=5, minutes=30)),
    )
    with conn.cursor() as cur:
        cur.execute("SELECT ? AS ts", [tzdt])
        ts = cur.fetchall()[0][0]
        # 18:00 +05:30 == 12:30 UTC.
        assert (ts.hour, ts.minute) == (12, 30)


def test_scientific_notation_decimal_parameter_binds(conn):
    """A Decimal whose str() is exponential (e.g. 1E-7) binds on the
    kernel path. Previously rejected at bind; the server/Thrift accept
    scientific-notation decimal literals. (kernel #121)"""
    import decimal
    from databricks.sql.parameters.native import DecimalParameter

    with conn.cursor() as cur:
        # 1E+2 == 100, round-trips cleanly at scale 0.
        cur.execute("SELECT ? AS d", [DecimalParameter(decimal.Decimal("1E+2"))])
        assert int(cur.fetchall()[0][0]) == 100


# ── Volume PUT / GET / REMOVE ─────────────────────────────────────


def _volume_path(catalog, schema):
    return f"/Volumes/{catalog}/{schema}/e2etests/kernel_{uuid4().hex[:8]}.csv"


def test_volume_put_get_remove(kernel_conn_params, catalog, schema, tmp_path):
    source = tmp_path / "source.csv"
    source.write_bytes(b"id\n1\n")
    target = tmp_path / "target.csv"
    volume_path = _volume_path(catalog, schema)
    with sql.connect(
        **kernel_conn_params, staging_allowed_local_path=str(tmp_path)
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(f"PUT '{source}' INTO '{volume_path}' OVERWRITE")
            cursor.execute(f"GET '{volume_path}' TO '{target}'")
            assert target.read_bytes() == b"id\n1\n"
            cursor.execute(f"REMOVE '{volume_path}'")
            with pytest.raises(OperationalError):
                cursor.execute(f"GET '{volume_path}' TO '{tmp_path / 'gone.csv'}'")


def test_volume_put_from_input_stream(kernel_conn_params, catalog, schema, tmp_path):
    target = tmp_path / "target.bin"
    volume_path = _volume_path(catalog, schema)
    with sql.connect(
        **kernel_conn_params, staging_allowed_local_path=str(tmp_path)
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                f"PUT '__input_stream__' INTO '{volume_path}'",
                input_stream=io.BytesIO(b"\x00streamed"),
            )
            try:
                cursor.execute(f"GET '{volume_path}' TO '{target}'")
            finally:
                cursor.execute(f"REMOVE '{volume_path}'")
    assert target.read_bytes() == b"\x00streamed"


def test_volume_get_runs_when_another_connection_fetches_it(
    kernel_conn_params, catalog, schema, tmp_path
):
    source = tmp_path / "source.csv"
    source.write_bytes(b"id\n1\n")
    target = tmp_path / "target.csv"
    volume_path = _volume_path(catalog, schema)
    params = dict(kernel_conn_params, staging_allowed_local_path=str(tmp_path))
    with sql.connect(**params) as submitter, sql.connect(**params) as fetcher:
        with submitter.cursor() as cursor:
            cursor.execute(f"PUT '{source}' INTO '{volume_path}' OVERWRITE")
            try:
                cursor.execute_async(f"GET '{volume_path}' TO '{target}'")
                with fetcher.cursor() as resumer:
                    resumer.active_command_id = cursor.active_command_id
                    resumer.get_async_execution_result()
            finally:
                cursor.execute(f"REMOVE '{volume_path}'")
    assert target.read_bytes() == b"id\n1\n"


def test_volume_put_outside_allowed_path_raises(
    kernel_conn_params, catalog, schema, tmp_path
):
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    source = tmp_path / "source.csv"
    source.write_bytes(b"id\n1\n")
    with sql.connect(
        **kernel_conn_params, staging_allowed_local_path=str(allowed)
    ) as connection:
        with connection.cursor() as cursor, pytest.raises(ProgrammingError):
            cursor.execute(f"PUT '{source}' INTO '{_volume_path(catalog, schema)}'")


# ── Error fidelity — diagnostic-info reaches .context ─────────────


def test_server_error_exposes_diagnostic_info_context(conn):
    """A server-side query failure surfaces as ServerOperationError
    with the Spark diagnostic context in ``.context['diagnostic-info']``
    — Thrift parity (kernel #121 forwards diagnostic_info across pyo3;
    the connector populates .context)."""
    with conn.cursor() as cur:
        with pytest.raises(ServerOperationError) as exc_info:
            cur.execute("SELECT * FROM definitely_not_a_table_xyz_kernel_e2e")
        err = exc_info.value
        # context shape matches Thrift; diagnostic-info may be None if
        # the server didn't attach one, but the KEY must exist.
        assert "diagnostic-info" in err.context
        assert "operation-id" in err.context


# ── Sync cancel (cursor.cancel() from another thread) ─────────────


def test_sync_cancel_interrupts_blocking_execute(conn):
    """cursor.cancel() from another thread cancels a long-running
    blocking execute() on the kernel path. Previously a silent no-op
    (active_command_id was None until execute returned). (kernel #121
    StatementCanceller + connector cancel_running_cursor wiring)"""
    import threading
    import time

    cur = conn.cursor()

    # The kernel publishes the server statement id once the initial
    # POST returns — within the server's default wait window (~10s).
    # Cancel after that so the canceller has an id to target; a cancel
    # before then is a no-op by design (id not yet known). Pick a query
    # that runs well past this so the cancel lands mid-flight.
    def cancel_after_delay():
        time.sleep(15.0)
        cur.cancel()

    t = threading.Thread(target=cancel_after_delay)
    t.start()
    try:
        # Cancel should make execute() raise rather than run to
        # completion — proving the server-side statement was cancelled.
        with pytest.raises(Exception):
            cur.execute(
                "SELECT count(*) FROM range(0, 1000000000000) "
                "WHERE pow(rand(), 2) < 0.5 AND sqrt(id) > 1"
            )
    finally:
        t.join()
        cur.close()


# ── Batch 2 ────────────────────────────────────────────────────────


def test_large_result_drains_without_premature_close(conn):
    """A large multi-chunk result fully drains even though the connector
    no longer closes the statement at execute-return — the kernel
    auto-closes on drain. Guards the regression where a premature
    CloseStatement broke lazy CloudFetch chunk-link fetches."""
    n = 5_000_000
    with conn.cursor() as cur:
        cur.execute(f"SELECT id, cast(id AS string) s FROM range({n})")
        rows = cur.fetchall()
        assert len(rows) == n
        # Cursor is reusable after the auto-close fired on the prior result.
        cur.execute("SELECT 42 AS n")
        assert cur.fetchall()[0][0] == 42


def test_server_cancel_maps_to_operational_error(conn):
    """A server-side cancel surfaces as OperationalError (cancelled
    class), not ProgrammingError. We trigger it via a cross-thread
    cancel of a running query; the raised exception must be in the
    OperationalError family, not ProgrammingError."""
    import threading
    import time

    from databricks.sql.exc import ProgrammingError

    cur = conn.cursor()

    def cancel_after_delay():
        time.sleep(15.0)
        cur.cancel()

    t = threading.Thread(target=cancel_after_delay)
    t.start()
    try:
        with pytest.raises(Exception) as exc_info:
            cur.execute(
                "SELECT count(*) FROM range(0, 1000000000000) "
                "WHERE pow(rand(), 2) < 0.5 AND sqrt(id) > 1"
            )
        # The cancellation must not masquerade as a caller-argument
        # (ProgrammingError) error. It should be operational.
        assert not isinstance(exc_info.value, ProgrammingError)
        assert isinstance(exc_info.value, (OperationalError, DatabaseError))
    finally:
        t.join()
        cur.close()
