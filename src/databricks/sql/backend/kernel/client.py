"""``DatabricksClient`` backed by the Rust kernel via PyO3.

Routed when ``use_kernel=True``. Constructor takes the connector's
already-built ``auth_provider`` and forwards everything else to the
kernel's ``Session``. Every kernel call goes through this thin
wrapper; this module is the single seam between the connector's
``DatabricksClient`` contract and the kernel's Python surface.

Errors map cleanly: ``KernelError`` from the kernel is inspected
for its ``code`` attribute and re-raised as the appropriate PEP
249 exception (``DatabaseError``, ``OperationalError``,
``ProgrammingError``, etc.). Connector callers see standard
exception types, never the underlying kernel error.

Phase 1 gaps documented in the integration design:

- ``query_tags`` on execute is not supported (kernel exposes
  ``statement_conf`` but PyO3 doesn't surface it).
"""

from __future__ import annotations

import functools
import inspect
import logging
import os
import threading
import urllib.parse
import urllib.request
import uuid
from typing import (
    Any,
    BinaryIO,
    Dict,
    FrozenSet,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    TYPE_CHECKING,
    Union,
)

from databricks.sql.backend.databricks_client import DatabricksClient
from databricks.sql.backend.kernel._errors import (
    _kernel,
    reraise_kernel_error as _reraise_kernel_error,
    wrap_kernel_exception as _wrap_kernel_exception,
)
from databricks.sql.backend.kernel.auth_bridge import kernel_auth_kwargs
from databricks.sql.backend.kernel.result_set import KernelResultSet
from databricks.sql.backend.kernel.type_mapping import bind_tspark_params
from databricks.sql.backend.types import (
    BackendType,
    CommandId,
    CommandState,
    SessionId,
)
from databricks.sql.common.http_utils import detect_proxy, negotiate_proxy_token
from databricks.sql.exc import (
    InterfaceError,
    NotSupportedError,
    ProgrammingError,
)
from databricks.sql.telemetry.telemetry_client import TelemetryHelper
from databricks.sql.utils import escape_metadata_catalog_name

if TYPE_CHECKING:
    from databricks.sql.client import Cursor
    from databricks.sql.result_set import ResultSet
    from databricks.sql.types import SSLOptions

    # Type-annotation-only import (deferred by ``from __future__ import
    # annotations``). ``execute_command`` accepts the Thrift-shaped
    # ``TSparkParameter`` for interface compatibility and forwards it to
    # ``bind_tspark_params``, which only reads its attributes; the kernel
    # backend never imports the Apache Thrift ``thrift`` package. See
    # ``test_lazy_thrift_import``.
    from databricks.sql.thrift_api.TCLIService import ttypes

logger = logging.getLogger(__name__)

# Headers the kernel manages itself and that the connector must NOT
# forward via ``http_headers`` (lower-cased for case-insensitive match):
# ``authorization`` (the kernel applies the auth provider's token) and
# ``x-databricks-org-id`` (the kernel re-derives it from the ``?o=`` in
# http_path). Forwarding either is redundant and trips the kernel's
# per-request skip-and-warn.
_KERNEL_MANAGED_HEADERS = frozenset({"authorization", "x-databricks-org-id"})


def _is_not_found(exc: BaseException) -> bool:
    """True iff ``exc`` is a kernel ``NotFound`` error (HTTP 404 /
    ``STATEMENT_NOT_FOUND``).

    Used by ``get_query_state`` to recognise an async statement the
    server no longer knows about (closed and aged out of the result TTL,
    or never a server statement) and treat it as terminal, rather than
    surfacing a raw error. Keyed on the kernel ``ErrorCode`` string
    (``"NotFound"``) — verified live against a SEA warehouse: an
    unknown/expired statement id returns 404 which the kernel maps to
    ``ErrorCode::NotFound`` (``retryable=False``), distinct from a
    transient 5xx (retryable) or a malformed-id 400."""
    return (
        isinstance(exc, _kernel.KernelError)
        and getattr(exc, "code", None) == "NotFound"
    )


def _async_statement_reader(owner: Any) -> Any:
    reader = getattr(owner, "reader", None)
    if not callable(reader):
        raise NotSupportedError(
            "Independent async reads require a newer databricks-sql-kernel "
            "wheel that exposes ExecutedAsyncStatement.reader()."
        )
    return reader()


def _catalog_or_none(value: Optional[str]) -> Optional[str]:
    """Map supported all-catalog wildcards to the kernel's unset filter."""
    if value is None or value in ("%", "*"):
        return None
    return value


def _allowed_paths(staging_allowed_local_path: object) -> List[Any]:
    if isinstance(staging_allowed_local_path, (str, os.PathLike)):
        return [staging_allowed_local_path]
    if isinstance(staging_allowed_local_path, list):
        return staging_allowed_local_path
    return []


class _KernelSessionParameterSupport(NamedTuple):
    session_type: Any
    parameters: FrozenSet[str]
    accepts_kwargs: bool


_KERNEL_SESSION_PARAMETER_SUPPORT: Optional[_KernelSessionParameterSupport] = None
_KERNEL_SESSION_PARAMETER_SUPPORT_LOCK = threading.Lock()


def _kernel_session_accepts_kwarg(name: str) -> bool:
    """True iff the installed ``databricks_sql_kernel.Session`` constructor
    declares keyword ``name``.

    The kernel ``Session`` is a PyO3 class with a **fixed** signature (no
    ``**kwargs`` catch-all), so forwarding a kwarg it doesn't declare raises
    ``TypeError`` at construction, so we gate kwargs on what the installed
    wheel supports. Falls **closed** (returns ``False``) when the signature
    can't be introspected because omitting an accepted optional kwarg is safer
    than forwarding an unsupported one.
    """
    global _KERNEL_SESSION_PARAMETER_SUPPORT
    session_type = _kernel.Session
    support = _KERNEL_SESSION_PARAMETER_SUPPORT
    if support is None or support.session_type is not session_type:
        with _KERNEL_SESSION_PARAMETER_SUPPORT_LOCK:
            session_type = _kernel.Session
            support = _KERNEL_SESSION_PARAMETER_SUPPORT
            if support is None or support.session_type is not session_type:
                try:
                    params = inspect.signature(session_type).parameters
                except (TypeError, ValueError):
                    support = _KernelSessionParameterSupport(
                        session_type, frozenset(), False
                    )
                else:
                    support = _KernelSessionParameterSupport(
                        session_type,
                        frozenset(params),
                        any(
                            p.kind is inspect.Parameter.VAR_KEYWORD
                            for p in params.values()
                        ),
                    )
                _KERNEL_SESSION_PARAMETER_SUPPORT = support
    return support.accepts_kwargs or name in support.parameters


# (Session object the result was probed against, supports fractional secs)
_FRACTIONAL_RETRY_SECS_SUPPORT: Optional[Tuple[Any, bool]] = None
_FRACTIONAL_RETRY_SECS_SUPPORT_LOCK = threading.Lock()


def _kernel_session_accepts_fractional_retry_secs() -> bool:
    """True iff the installed ``databricks_sql_kernel.Session`` accepts
    fractional seconds for its ``retry_min_wait_secs`` /
    ``retry_max_wait_secs`` / ``retry_overall_timeout_secs`` kwargs.

    Published wheels through 1.5.0 declare these as whole-second
    integers, where a fractional value fails at argument conversion with
    ``TypeError`` — and PyO3 converts arguments *before* any constructor
    logic runs (on 1.5.0 an ``int`` value passes conversion and reaches
    the missing-auth check, while a ``float`` fails immediately). So the
    capability is probed by constructing a throwaway no-auth ``Session``
    with a fractional value: cheap, offline, and on a fractional-capable
    wheel the probe fails later on the missing auth instead. The probe
    result is cached per ``Session`` object so test doubles re-probe.
    """
    global _FRACTIONAL_RETRY_SECS_SUPPORT
    session = _kernel.Session
    support = _FRACTIONAL_RETRY_SECS_SUPPORT
    if support is None or support[0] is not session:
        with _FRACTIONAL_RETRY_SECS_SUPPORT_LOCK:
            session = _kernel.Session
            support = _FRACTIONAL_RETRY_SECS_SUPPORT
            if support is None or support[0] is not session:
                try:
                    session(host="127.0.0.1", http_path="/", retry_min_wait_secs=0.5)
                except TypeError:
                    # Argument conversion rejected the float — the
                    # binding takes whole seconds only.
                    result = False
                except Exception:
                    # The float was accepted; this failure is later
                    # (e.g. the missing-auth check) and unrelated.
                    result = True
                else:
                    # The wheel accepted the float outright.
                    result = True
                support = (session, result)
                _FRACTIONAL_RETRY_SECS_SUPPORT = support
    return support[1]


def _kernel_geospatial_kwargs(value: bool) -> Dict[str, bool]:
    """Build the explicit native geospatial-support kwarg.

    The value is always passed explicitly so the driver and kernel contracts
    cannot drift. Older kernel wheels do not declare
    ``enable_geospatial_support`` and must fail clearly rather than silently
    return a different public value shape.
    """
    if not isinstance(value, bool):
        raise ValueError(
            "enable_geospatial_support must be a bool; " f"got {type(value).__name__}"
        )
    if not _kernel_session_accepts_kwarg("enable_geospatial_support"):
        raise NotSupportedError(
            "enable_geospatial_support requires a newer databricks-sql-kernel "
            "wheel that exposes geospatial result representation support."
        )
    return {"enable_geospatial_support": value}


def _kernel_proxy_kwargs(host: str, proxy_auth_method: Optional[str]) -> Dict[str, Any]:
    """Build the kernel proxy kwargs for ``_proxy_auth_method="negotiate"``.

    The proxy is looked up with ``getproxies()`` by scheme, with the bypass
    check skipped; unlike Thrift, ``ALL_PROXY`` is used when no
    scheme-specific proxy is set. The kernel applies ``NO_PROXY`` per
    request, so CloudFetch downloads from a bypassed host still reach the
    proxy with a token while the workspace host itself bypasses it. When a
    proxy applies, the kernel gets its URL, the ``NO_PROXY`` list (plus the
    workspace host when ``proxy_bypass()`` matches it, as on Thrift, so the
    macOS and Windows system lists cover it) and a callable that creates a
    fresh token for ``HTTP@<proxy host>``. The kernel calls it for every new
    proxy connection and fails that connection if it raises. No proxy,
    unset, empty and ``basic`` pass nothing, so the kernel keeps its
    environment-proxy behavior. Any other value raises ``ValueError`` once a
    proxy is found, as on Thrift.
    """
    if not proxy_auth_method or proxy_auth_method == "basic":
        return {}
    # A ``_connection_uri`` host is ``scheme://host[:port]``; look the proxy up by
    # its scheme and bare hostname, as Thrift does.
    target = urllib.parse.urlsplit(host if "://" in host else f"https://{host}")
    proxy = detect_proxy(target.scheme, target.hostname, skip_bypass=True)
    if not proxy:
        # With only ALL_PROXY set the kernel still uses it.
        proxy = urllib.request.getproxies().get("all")
    if not proxy:
        return {}
    if proxy_auth_method != "negotiate":
        raise ValueError(f"Unsupported proxy_auth_method: {proxy_auth_method}")
    if not _kernel_session_accepts_kwarg("proxy_negotiate_token"):
        raise NotSupportedError(
            "_proxy_auth_method='negotiate' requires a newer databricks-sql-kernel "
            "wheel that supports Negotiate proxy authentication."
        )
    parsed = urllib.parse.urlparse(proxy)
    # Negotiate replaces Basic, so drop any user:password@ from the URL.
    kwargs: Dict[str, Any] = {
        "proxy_url": parsed._replace(netloc=parsed.netloc.rpartition("@")[2]).geturl(),
        "proxy_negotiate_token": functools.partial(
            negotiate_proxy_token, parsed.hostname
        ),
    }
    bypass = urllib.request.getproxies().get("no")
    # A macOS or Windows system proxy brings no "no" entry, so add the
    # workspace host when the system bypass list matches it, as Thrift does.
    if target.hostname and urllib.request.proxy_bypass(target.hostname):
        bypass = f"{bypass},{target.hostname}" if bypass else target.hostname
    if bypass:
        kwargs["proxy_bypass_hosts"] = bypass
    return kwargs


def _validate_telemetry_flush_interval_ms(value: Any) -> None:
    # PyO3 would accept True as 1ms and report other bad values without
    # naming the option, so reject them before the kernel sees them.
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int) or value <= 0
    ):
        raise ValueError(
            f"telemetry_flush_interval_ms must be a positive int; got {value!r}"
        )


def _kernel_telemetry_kwargs(options: Dict[str, Any]) -> Dict[str, Any]:
    """Build phase-7 telemetry/system kwargs for ``databricks_sql_kernel.Session``.

    Only kwargs the installed ``Session`` constructor actually accepts are
    returned, preventing ``TypeError`` when the binding lacks an option.
    """
    system = TelemetryHelper.get_driver_system_configuration()
    candidates: Dict[str, Any] = {
        "driver_name": system.driver_name,
        "driver_version": system.driver_version,
        "runtime_name": system.runtime_name,
        "runtime_version": system.runtime_version,
        "runtime_vendor": system.runtime_vendor,
        "os_name": system.os_name,
        "os_version": system.os_version,
        "os_arch": system.os_arch,
        "client_app_name": system.client_app_name,
        "locale_name": system.locale_name,
        "char_set_encoding": system.char_set_encoding,
        # The Python telemetry model does not currently track process
        # name; omit it and let the kernel fill what it can derive.
        "process_name": None,
    }
    if options.get("enable_telemetry") is not None:
        candidates["telemetry_enabled"] = bool(options["enable_telemetry"])
    if options.get("telemetry_batch_size") is not None:
        candidates["telemetry_batch_size"] = options["telemetry_batch_size"]
    if options.get("telemetry_flush_interval_ms") is not None:
        candidates["telemetry_flush_interval_ms"] = options[
            "telemetry_flush_interval_ms"
        ]
    if options.get("telemetry_circuit_breaker_enabled") is not None:
        candidates["telemetry_circuit_breaker_enabled"] = options[
            "telemetry_circuit_breaker_enabled"
        ]
    return {
        name: value
        for name, value in candidates.items()
        if _kernel_session_accepts_kwarg(name)
    }


# ─── Client ─────────────────────────────────────────────────────────────────


class KernelDatabricksClient(DatabricksClient):
    """``DatabricksClient`` that delegates to the Rust kernel.

    Owns one ``databricks_sql_kernel.Session`` per ``open_session``
    call. Async-execute handles (from ``submit()``) live in a dict
    keyed on ``CommandId`` so the connector's polling APIs
    (``get_query_state`` / ``get_execution_result`` /
    ``cancel_command`` / ``close_command``) can find them again.
    """

    def __init__(
        self,
        server_hostname: str,
        http_path: str,
        auth_provider,
        ssl_options,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
        http_headers=None,
        http_client=None,
        **kwargs,
    ):
        # ``ssl_options`` is translated to the kernel's ``tls_*``
        # Session kwargs in ``open_session`` (custom CA, verify
        # toggles, mTLS client cert/key). ``http_headers`` is forwarded
        # to the kernel as custom request headers (it carries the
        # connector's composed ``User-Agent`` + any caller headers + the
        # SPOG ``x-databricks-org-id``). ``port`` (the resolved ``_port``,
        # or ``None``) is forwarded as the kernel's ``port`` kwarg, which
        # the kernel applies to ``server_hostname``. ``http_client`` is
        # accept-and-ignore — the kernel manages its own HTTP stack.
        self._server_hostname = server_hostname
        self._port: Any = kwargs.get("port")
        self._http_path = http_path
        self._auth_provider = auth_provider
        self._ssl_options = ssl_options
        # Caller / connector HTTP headers (list of (name, value) pairs).
        # Forwarded to the kernel Session in ``open_session``.
        self._http_headers = http_headers or []
        # Raw auth-relevant connect() kwargs (auth_type,
        # oauth_client_id/secret, redirect port, credentials_provider,
        # identity_federation_client_id).
        # The kernel auth bridge needs these to build OAuth kwargs — the
        # OAuth secret is consumed during ``auth_provider`` construction
        # and isn't recoverable from the built provider.
        self._auth_options = kwargs.get("auth_options") or {}
        # Connector retry-tuning kwargs (the ``_retry_*`` family),
        # forwarded so the kernel's own retry loop honours them. Mapped
        # to the kernel ``Session``'s ``retry_*`` kwargs here, as Thrift
        # validates them in its constructor: a min > max ``ValueError``
        # surfaces unwrapped and clamp warnings are logged once.
        self._retry_options = kwargs.get("retry_options") or {}
        self._retry_kwargs = _kernel_retry_kwargs(self._retry_options)
        # The kernel binding owns type and range validation.
        self._request_timeout_secs = kwargs.get("request_timeout_secs")
        self._max_connections = kwargs.get("max_connections")
        self._staging_allowed_local_path = kwargs.get("staging_allowed_local_path")
        self._use_cloud_fetch = kwargs.get("use_cloud_fetch", True)
        self._max_download_threads = kwargs.get("max_download_threads", 16)
        if (
            isinstance(self._max_download_threads, bool)
            or not isinstance(self._max_download_threads, int)
            or self._max_download_threads <= 0
        ):
            raise ValueError("max_download_threads must be a positive integer")
        # Opt-in native GEOMETRY / GEOGRAPHY support. True requests
        # the canonical Arrow struct and surfaces as ``{"srid": int, "wkb":
        # bytes}`` through pyarrow; False requests WKT / EWKT strings. This is
        # intentionally separate from ``session_configuration``: it is never
        # forwarded to SEA.
        self._enable_geospatial_support = kwargs.get("enable_geospatial_support", False)
        # Kernel telemetry phase 7 adds binding/runtime identity and
        # telemetry config kwargs directly to ``databricks_sql_kernel.Session``.
        self._telemetry_options = kwargs.get("telemetry_options") or {}
        # Only "negotiate" changes the kernel's proxy handling.
        self._proxy_auth_method = kwargs.get("proxy_auth_method")
        _validate_telemetry_flush_interval_ms(
            self._telemetry_options.get("telemetry_flush_interval_ms")
        )
        self._catalog = catalog
        self._schema = schema
        self._escape_catalog_name = kwargs.get("escape_catalog_name", False)
        # ``_use_arrow_native_complex_types`` is the connector-side
        # toggle for whether complex columns (ARRAY / MAP / STRUCT)
        # are surfaced as native Arrow shapes or as compact JSON
        # strings. The Thrift backend forwards it server-side
        # (``complexTypesAsArrow``); the kernel doesn't have a wire
        # equivalent, so we flip the kernel's client-side
        # ``complex_types_as_json`` post-processor to match. Default
        # ``True`` mirrors the connector's existing default.
        self._use_arrow_native_complex_types = kwargs.get(
            "_use_arrow_native_complex_types", True
        )
        # NB: don't call ``kernel_auth_kwargs`` here. That call
        # materialises the bearer token in-process; keeping a
        # cleartext copy on a long-lived connector object that may
        # never have ``open_session`` invoked (test paths, error
        # paths, lazy retries) widens the window where a debugger
        # dump or accidental pickle could capture the credential.
        # Resolved inside ``open_session`` instead, then immediately
        # cleared once the kernel ``Session`` owns it.
        #
        # Open ``databricks_sql_kernel.Session`` lazily in
        # ``open_session`` so the Session lifecycle gates the
        # underlying connection setup — same shape as Thrift's
        # ``TOpenSession``.
        self._kernel_session: Optional[Any] = None
        self._session_id: Optional[SessionId] = None
        # Async-exec handles keyed by CommandId.guid. Populated by
        # ``execute_command(async_op=True)``; drained by ``close_command``
        # / ``close_session``. Guarded by ``_async_handles_lock`` so
        # concurrent cursors on the same connection don't race on submit /
        # close / close-session.
        #
        # This is primarily a KEEP-ALIVE registry: the
        # submitting ``ExecutedAsyncStatement``'s ``Drop`` fires a
        # fire-and-forget ``close_statement``, which would kill the
        # still-running async query the moment the handle is dropped. We
        # retain it (and its parent ``Statement``) here so the live query
        # survives until an explicit close. ``get_query_state`` and
        # ``get_execution_result`` use this owning handle before result
        # streaming starts so kernel async statement telemetry is
        # finalized on the original ``ExecuteStatementAsync`` telemetry
        # object, then use derived readers for re-fetch and attach-by-id
        # for cross-process cases.
        self._async_handles: Dict[str, Any] = {}
        self._async_result_stream_started: Set[str] = set()
        # Async ids whose owning-handle ``status()`` poll is currently in
        # flight. A second concurrent poll of the same id (before result
        # streaming is claimed) is routed to a reader derived from the owner so
        # it gets a fresh kernel handle instead of racing ``status()`` on
        # the shared owning handle. Guarded by ``_async_handles_lock``;
        # each entry is transient (added before the poll, discarded in a
        # ``finally``).
        self._async_status_in_flight: Set[str] = set()
        # Parent ``Statement`` objects kept alive alongside async handles.
        # On the kernel, ``Statement.close()`` flips the validity flag on
        # the produced executed handle (see kernel
        # ``statement::mutable::close``), so we cannot close the
        # Statement immediately after ``submit()`` as we do for sync
        # ``execute()``. Instead retain it here and close it in
        # ``close_command`` / ``close_session`` after the async handle
        # has finished its work.
        self._async_statements: Dict[str, Any] = {}
        self._async_handles_lock = threading.RLock()
        # Sync-execute cancellers keyed by ``id(cursor)``. A blocking
        # ``execute()`` sets ``cursor.active_command_id`` only AFTER it
        # returns, so a concurrent ``cursor.cancel()`` (the documented
        # cross-thread PEP-249 shape) has no command id to target while
        # the query runs. We register a detached kernel
        # ``StatementCanceller`` here just before the blocking call and
        # drop it after; ``cancel_running_cursor`` (invoked by
        # ``Cursor.cancel`` when there's no command id yet) fires it.
        # Guarded by its own lock — cancel can race execute teardown.
        self._sync_cancellers: Dict[int, Any] = {}
        self._sync_cancellers_lock = threading.RLock()

    # ── Session lifecycle ──────────────────────────────────────────

    def open_session(
        self,
        session_configuration: Optional[Dict[str, Any]],
        catalog: Optional[str],
        schema: Optional[str],
    ) -> SessionId:
        if self._kernel_session is not None:
            raise InterfaceError("KernelDatabricksClient already has an open session.")
        # The kernel consumes client settings locally before forwarding server parameters.
        session_conf = {k: str(v) for k, v in (session_configuration or {}).items()}
        if not any(
            k.lower() == "cloudfetch_max_chunks_in_memory" for k in session_conf
        ):
            session_conf["cloudfetch_max_chunks_in_memory"] = str(
                min(self._max_download_threads, 256)
            )
        if not self._use_cloud_fetch:
            session_conf["cloudfetch_enabled"] = "false"
        # The kwarg builds run INSIDE the try so the ``finally`` scrub
        # below always fires — including when ``kernel_auth_kwargs``
        # itself raises mid-build (e.g. an OAuth token-exchange failure
        # while the M2M secret is in hand). Pre-declared empty so the
        # ``finally`` can reference them unconditionally even on an early
        # raise. Building here (not in ``__init__``) keeps the bearer
        # token's in-process lifetime as short as possible.
        auth_kwargs: Dict[str, Any] = {}
        tls_kwargs: Dict[str, Any] = {}
        # Built outside the try so an unsupported ``_proxy_auth_method`` raises
        # a plain ``ValueError``, as on Thrift, rather than an OperationalError.
        proxy_kwargs = _kernel_proxy_kwargs(
            self._server_hostname, self._proxy_auth_method
        )
        try:
            auth_kwargs = kernel_auth_kwargs(
                self._auth_provider,
                self._auth_options,
            )
            if "header_provider" in auth_kwargs and not (
                _kernel_session_accepts_kwarg("header_provider")
            ):
                raise NotSupportedError(
                    "credentials_provider requires a newer databricks-sql-kernel "
                    "wheel that accepts a header provider."
                )
            # Translate the connector's SSLOptions into the kernel's
            # ``tls_*`` Session kwargs. Empty when TLS is at defaults.
            tls_kwargs = _kernel_tls_kwargs(self._ssl_options)
            # The kernel's ``retry_*`` kwargs, built in ``__init__``: the
            # tuned four (Thrift defaults when unset) plus any of the new
            # knobs the caller supplied.
            retry_kwargs = self._retry_kwargs
            # The retry-policy kwargs added with retry fine-tuning
            # (dangerous codes, the Retry-After gate, the redirect
            # limit) are newer than some installed kernel wheels; fail
            # clearly instead of dropping the caller's setting.
            for connector_name, retry_name in (
                ("_retry_dangerous_codes", "retry_dangerous_codes"),
                ("_respect_server_retry_after_header", "retry_require_retry_after"),
                ("_retry_max_redirects", "retry_max_redirects"),
            ):
                if retry_name in retry_kwargs and not _kernel_session_accepts_kwarg(
                    retry_name
                ):
                    raise NotSupportedError(
                        f"{connector_name} requires a newer "
                        "databricks-sql-kernel wheel that accepts "
                        f"{retry_name}."
                    )
            # Published bindings through 1.5.0 declare the retry
            # delay/duration kwargs as whole-second integers, so
            # ``_kernel_retry_kwargs`` narrows integral values to ``int``.
            # A genuinely fractional value on such a binding would die as
            # an opaque kernel ``TypeError``; fail clearly instead.
            for retry_name in (
                "retry_min_wait_secs",
                "retry_max_wait_secs",
                "retry_overall_timeout_secs",
            ):
                value = retry_kwargs.get(retry_name)
                if (
                    isinstance(value, float)
                    and not value.is_integer()
                    and not _kernel_session_accepts_fractional_retry_secs()
                ):
                    raise NotSupportedError(
                        f"{retry_name}={value} requires a newer "
                        "databricks-sql-kernel wheel that accepts "
                        "fractional-second retry values; whole-second "
                        "values are supported on the installed wheel."
                    )
            telemetry_kwargs = _kernel_telemetry_kwargs(self._telemetry_options)
            geospatial_kwargs = _kernel_geospatial_kwargs(
                self._enable_geospatial_support
            )
            # The kernel validates the port and applies it to the host; unset sends nothing.
            port_kwargs: Dict[str, Any] = {}
            if self._port is not None:
                if not _kernel_session_accepts_kwarg("port"):
                    raise NotSupportedError(
                        "_port requires a newer databricks-sql-kernel wheel "
                        "that accepts a connection port."
                    )
                port_kwargs["port"] = self._port
            max_connections_kwargs: Dict[str, Any] = {}
            if _kernel_session_accepts_kwarg("max_connections"):
                max_connections_kwargs["max_connections"] = self._max_connections
            # Volume transfers, including those of statements another connection
            # submitted, use these directories; an empty list still runs a REMOVE
            # and a PUT from input_stream.
            volume_kwargs: Dict[str, Any] = {}
            if _kernel_session_accepts_kwarg("volume_allowed_paths"):
                volume_kwargs["volume_allowed_paths"] = _allowed_paths(
                    self._staging_allowed_local_path
                )
            # Forward caller / connector HTTP headers. The kernel applies
            # them on every request; a caller ``User-Agent`` is appended
            # to the kernel's base UA. Only pass the kwarg when there's
            # something to send.
            #
            # We drop ``Authorization`` and ``x-databricks-org-id`` here,
            # before they reach the kernel, for two reasons: (1) the
            # kernel manages both itself (auth from the provider; org-id
            # re-derived from the ``?o=`` in http_path), so forwarding
            # them is redundant; (2) the kernel skips-and-warns those two
            # names on every request, so forwarding the SPOG org-id the
            # connector always injects would spam a warning per request.
            # This double-walls the kernel's own reserved-name skip.
            http_headers_kwargs: Dict[str, Any] = {}
            if self._http_headers:
                forwarded = [
                    (str(k), str(v))
                    for k, v in self._http_headers
                    if str(k).lower() not in _KERNEL_MANAGED_HEADERS
                ]
                if forwarded:
                    http_headers_kwargs["http_headers"] = forwarded
            self._kernel_session = _kernel.Session(
                host=self._server_hostname,
                http_path=self._http_path,
                catalog=catalog or self._catalog,
                schema=schema or self._schema,
                session_conf=session_conf,
                complex_types_as_json=not self._use_arrow_native_complex_types,
                # Pyarrow's Python bindings cannot decode Arrow's
                # ``month_interval`` type at all (id 21 — raises
                # ``KeyError`` from ``.as_py``, ``to_pylist``,
                # ``cast(string)``, and ``to_pandas``). Ask the kernel
                # to stringify INTERVAL / DURATION columns server-side
                # so result sets containing interval columns are
                # decodable on the Python side. Matches the Thrift
                # backend's surface (interval columns arrive as
                # strings).
                intervals_as_string=True,
                request_timeout_secs=self._request_timeout_secs,
                **auth_kwargs,
                **tls_kwargs,
                **retry_kwargs,
                **telemetry_kwargs,
                **geospatial_kwargs,
                **port_kwargs,
                **max_connections_kwargs,
                **volume_kwargs,
                **http_headers_kwargs,
                **proxy_kwargs,
            )
        except Exception as exc:
            raise _wrap_kernel_exception("open_session", exc) from exc
        finally:
            # Best-effort scrub of the local dicts before they go out
            # of scope. The kernel ``Session`` (if construction
            # succeeded) now owns its own copies. ``access_token``
            # (PAT), ``client_secret`` (M2M), and the mTLS client key
            # bytes are all credential material.
            auth_kwargs.pop("access_token", None)
            auth_kwargs.pop("client_secret", None)
            tls_kwargs.pop("tls_client_key", None)
            # Also scrub the long-lived copy. ``self._auth_options``
            # outlives this method (it's set in ``__init__`` and the
            # connector object can live for the whole connection), so a
            # retained ``oauth_client_secret`` would be exposed to
            # ``vars(conn)`` / pickle / a debugger dump for far longer
            # than the credential needs to exist. The kernel now owns
            # the secret, so drop ours.
            self._auth_options.pop("oauth_client_secret", None)

        # Use the kernel's real server-issued session id, not a
        # synthetic UUID. Matches what the native SEA backend does.
        # ``session_id`` is a PyO3 attribute access — also wrapped so
        # any conversion error surfaces as a mapped PEP 249 exception
        # instead of bubbling raw from the boundary.
        try:
            session_id = SessionId.from_sea_session_id(self._kernel_session.session_id)
        except Exception as exc:
            raise _wrap_kernel_exception("open_session", exc) from exc
        self._session_id = session_id
        logger.info("Opened kernel-backed session %s", session_id)
        return session_id

    def close_session(self, session_id: SessionId) -> None:
        if self._kernel_session is None:
            return
        # Close any tracked async handles first so they fire their
        # server-side CloseStatement before the session goes away.
        with self._async_handles_lock:
            tracked = list(self._async_handles.items())
            tracked_stmts = list(self._async_statements.items())
            self._async_handles.clear()
            self._async_statements.clear()
            self._async_result_stream_started.clear()
            self._async_status_in_flight.clear()
        for _, handle in tracked:
            # Per-handle close errors are non-fatal — PEP 249
            # discourages raising from session close — so log and
            # move on. Any non-KernelError that crosses the PyO3
            # boundary also gets caught here for the same reason.
            try:
                handle.close()
            except Exception as exc:
                logger.warning(
                    "Error closing async handle during session close: %s", exc
                )
        # Now drop the parent Statements that were keeping those handles
        # alive. Same non-fatal close semantics — close errors are not
        # actionable at session-close time.
        for _, stmt in tracked_stmts:
            try:
                stmt.close()
            except Exception as exc:
                logger.warning(
                    "Error closing async statement during session close: %s", exc
                )
        try:
            self._kernel_session.close()
        except Exception as exc:
            # Surface as a non-fatal warning — the kernel's Drop
            # impl will retry the close fire-and-forget. PEP 249
            # discourages raising from connection.close().
            logger.warning("Error closing kernel session: %s", exc)
        self._kernel_session = None
        self._session_id = None

    # ── Query execution ────────────────────────────────────────────

    def execute_command(
        self,
        operation: str,
        session_id: SessionId,
        max_rows: int,
        max_bytes: int,
        lz4_compression: bool,
        cursor: "Cursor",
        use_cloud_fetch: bool,
        parameters: List[ttypes.TSparkParameter],
        async_op: bool,
        enforce_embedded_schema_correctness: bool,
        row_limit: Optional[int] = None,
        query_tags: Optional[Dict[str, Optional[str]]] = None,
        input_stream: Optional[BinaryIO] = None,
    ) -> Union["ResultSet", None]:
        if self._kernel_session is None:
            raise InterfaceError("Cannot execute_command without an open session.")

        input_position = None
        try:
            stmt = self._kernel_session.statement()
        except Exception as exc:
            raise _wrap_kernel_exception("execute_command", exc) from exc
        # ``async_op`` keeps ``stmt`` alive (tracked in
        # ``_async_statements`` and closed by ``close_command``); the sync
        # path drops it in finally. ``close_stmt`` is the post-success
        # decision flag — it stays True on sync, flips to False on async.
        close_stmt = True
        try:
            try:
                stmt.set_sql(operation)
                stmt.set_row_limit(row_limit)
                stmt.set_lz4_compression(bool(lz4_compression))
                if query_tags:
                    # Per-statement query tags. The kernel serialises the
                    # dict (None value -> bare key) into the SEA
                    # `query_tags` statement conf. ``query_tags`` is
                    # already ``Dict[str, Optional[str]]`` from the
                    # connector, which the kernel accepts directly.
                    stmt.set_query_tags(query_tags)
                if parameters:
                    bind_tspark_params(stmt, parameters)
                # As on Thrift, only a stream PUT reads input_stream. The
                # kernel needs the bytes before the statement runs, so a
                # failure seeks the stream back for a retry.
                if input_stream is not None and "__input_stream__" in operation:
                    seekable = getattr(input_stream, "seekable", None)
                    if seekable is not None and seekable():
                        input_position = input_stream.tell()
                    input_bytes = input_stream.read()
                    if isinstance(input_bytes, str):
                        input_bytes = input_bytes.encode("utf-8")
                    stmt.set_volume_input(input_bytes)
                if async_op:
                    async_exec = stmt.submit()
                    command_id = CommandId.from_sea_statement_id(
                        async_exec.statement_id
                    )
                    cursor.active_command_id = command_id
                    with self._async_handles_lock:
                        self._async_handles[command_id.guid] = async_exec
                        # Closing the kernel ``Statement`` invalidates the
                        # async handle (see kernel validity flag). Retain
                        # the Statement here and close it on
                        # ``close_command`` / ``close_session``.
                        self._async_statements[command_id.guid] = stmt
                    close_stmt = False
                    return None
                # Register a detached canceller BEFORE the blocking
                # execute so a concurrent ``cursor.cancel()`` can reach
                # the running statement (its server id is populated mid-
                # execute). Keyed by ``id(cursor)`` since no command id
                # exists yet. Dropped in the finally.
                try:
                    with self._sync_cancellers_lock:
                        self._sync_cancellers[id(cursor)] = stmt.canceller()
                except Exception:
                    # Canceller is best-effort; never block execute on it.
                    pass
                executed = stmt.execute()
                # Execute succeeded: the kernel now owns the statement
                # lifecycle. It auto-closes the server statement when the
                # result stream is fully drained (``ExecutedStatement::
                # next_batch`` end-of-stream), with the executed handle's
                # ``Drop`` as the backstop for partial/abandoned reads.
                # So we must NOT close ``stmt`` here: a premature
                # ``CloseStatement`` at execute-return broke lazy
                # CloudFetch chunk-link fetches (``get_result_chunks``
                # against the live statement) for large paginated-link
                # results. Closing here is left ONLY for the error path
                # below, where no executed handle / result set was
                # produced to reap it.
                close_stmt = False
            except Exception as exc:
                if input_stream is not None and input_position is not None:
                    try:
                        input_stream.seek(input_position)
                    except Exception:
                        pass
                # Failed sync execute: publish the server-issued
                # statement id (observed mid-execute via the canceller's
                # inflight slot, still registered here — the finally pops
                # it) so the cursor's query_id reflects the FAILED query,
                # matching the Thrift backend which sets active_command_id
                # on every execute regardless of outcome. statement_id()
                # is None for a pre-id failure (transport error on the
                # initial POST) — then leave active_command_id untouched.
                # Best-effort; never mask the original failure.
                try:
                    with self._sync_cancellers_lock:
                        canceller = self._sync_cancellers.get(id(cursor))
                    stmt_id = (
                        canceller.statement_id() if canceller is not None else None
                    )
                    if stmt_id:
                        cursor.active_command_id = CommandId.from_sea_statement_id(
                            stmt_id
                        )
                except Exception:
                    pass
                raise _wrap_kernel_exception("execute_command", exc) from exc
        finally:
            with self._sync_cancellers_lock:
                self._sync_cancellers.pop(id(cursor), None)
            if close_stmt:
                # Reached only when ``stmt.execute()`` did not succeed
                # (or async, which flipped the flag earlier): no executed
                # handle owns the statement, so close it here to avoid a
                # leak. Swallow close errors — not actionable.
                try:
                    stmt.close()
                except Exception:
                    pass

        command_id = CommandId.from_sea_statement_id(executed.statement_id)
        # Surface the affected-row count for DML (INSERT/UPDATE/DELETE/
        # MERGE) as ``cursor.rowcount`` instead of the hardcoded ``-1``.
        # ``num_modified_rows`` is ``None`` for SELECT (and warehouses
        # that don't report it) → leave ``rowcount`` at its ``-1``
        # default. ``getattr`` guards against an older kernel wheel that
        # predates the pyo3 getter. NB the Thrift backend also hardcodes
        # ``-1`` here, so this makes the kernel path *exceed* Thrift.
        try:
            modified = getattr(executed, "num_modified_rows", None)
            if callable(modified):
                modified = modified()
        except Exception:
            modified = None
        if modified is not None:
            cursor.rowcount = modified
        # ``KernelResultSet.__init__`` calls ``arrow_schema()`` which
        # can itself raise ``KernelError`` (or, in principle, a PyO3
        # native exception) — wrap the construction so callers see a
        # mapped PEP 249 exception.
        try:
            return self._make_result_set(executed, cursor, command_id)
        except Exception as exc:
            raise _wrap_kernel_exception("execute_command", exc) from exc

    def cancel_command(self, command_id: CommandId) -> None:
        with self._async_handles_lock:
            handle = self._async_handles.get(command_id.guid)
        if handle is None:
            # Sync-execute paths fully materialise the result before
            # ``execute_command`` returns, so by the time
            # cancel_command can fire there's nothing in flight.
            # Match the Thrift backend's tolerant behaviour.
            logger.debug("cancel_command: no in-flight async handle for %s", command_id)
            return
        try:
            handle.cancel()
        except Exception as exc:
            raise _wrap_kernel_exception("cancel_command", exc) from exc

    def cancel_running_cursor(self, cursor: "Cursor") -> bool:
        """Cancel an in-flight SYNC ``execute()`` on ``cursor``.

        Invoked by ``Cursor.cancel()`` when ``active_command_id`` is
        still ``None`` — i.e. a blocking ``execute()`` hasn't returned,
        so the command id isn't set yet but the server statement may be
        running. Fires the detached ``StatementCanceller`` registered in
        ``execute_command`` before the blocking call.

        Returns ``True`` if a canceller was found and fired (the
        statement was in flight), ``False`` otherwise so ``Cursor`` can
        emit its "no executing command" warning. Safe to call from
        another thread.

        Tolerant by design: ``cursor.cancel()`` is a best-effort
        PEP-249 method (callers don't expect it to raise), so a cancel
        failure is logged and swallowed rather than propagated. This
        also covers the early-cancel window — a cancel arriving before
        the kernel has observed the server statement id is a no-op in
        the kernel canceller, but if it ever raised (e.g. a transport
        hiccup on the cancel RPC) we must not surface that out of
        ``cancel()``. We still return ``True`` (a canceller was present
        and we attempted it) so ``Cursor`` doesn't emit the misleading
        "no executing command" warning.
        """
        with self._sync_cancellers_lock:
            canceller = self._sync_cancellers.get(id(cursor))
        if canceller is None:
            return False
        try:
            canceller.cancel()
        except Exception:
            logger.warning(
                "cancel_running_cursor: best-effort cancel of in-flight "
                "sync statement failed; swallowing (cursor.cancel() is "
                "tolerant by PEP-249 contract)",
                exc_info=True,
            )
        return True

    def close_command(self, command_id: CommandId) -> None:
        with self._async_handles_lock:
            handle = self._async_handles.pop(command_id.guid, None)
            stmt = self._async_statements.pop(command_id.guid, None)
            self._async_result_stream_started.discard(command_id.guid)
            self._async_status_in_flight.discard(command_id.guid)
        # Closing the handle below fires the server-side CloseStatement.
        # A subsequent ``get_query_state`` re-attaches by id and reads
        # ``CLOSED`` straight from the server — no connector-side
        # closed-state bookkeeping needed.
        if handle is None:
            logger.debug("close_command: no tracked handle for %s", command_id)
            # Still drop the parent Statement if somehow tracked without
            # the handle — keeps the invariant clean even on bookkeeping
            # races.
            if stmt is not None:
                try:
                    stmt.close()
                except Exception:
                    pass
            return
        try:
            handle.close()
        except Exception as exc:
            raise _wrap_kernel_exception("close_command", exc) from exc
        finally:
            # Now safe to close the parent Statement — the executed
            # handle has finished its lifecycle.
            if stmt is not None:
                try:
                    stmt.close()
                except Exception:
                    pass

    def get_query_state(self, command_id: CommandId) -> CommandState:
        # Server is the source of truth for async command state. Use the
        # retained owning handle before result streaming starts so kernel
        # async statement telemetry is finalized on the original
        # ExecuteStatementAsync telemetry object. The owning-handle path
        # is per-connection, not per-cursor: any cursor on the submitting
        # connection (including a fresh cursor resuming the id) resolves
        # the same owning handle until result streaming is claimed — see
        # the concurrency note below for the limits that places on
        # concurrent polling. Once result streaming has been claimed,
        # derive a reader from the retained owner. If this connector never
        # held the owner (a cross-process / restarted-process resume),
        # attach by statement id. CLOSED comes straight from the server: after a
        # statement is closed (DELETE) the server still returns 200
        # state=CLOSED until the result TTL elapses.
        if self._kernel_session is None:
            raise InterfaceError("get_query_state requires an open session.")
        # Concurrency note: the lock guards the _async_handles /
        # _async_result_stream_started / _async_status_in_flight bookkeeping only.
        # The retained owning handle it returns is a shared object, and
        # handle.status() below runs OUTSIDE the lock, so it is not safe to invoke
        # status() on one owning handle from two threads at once. Rather than leave
        # concurrent in-process polling of a single async id "unsupported" and
        # undefined, we reserve the owning handle for the first poller via
        # _async_status_in_flight: a second concurrent poll of the same id (before
        # result streaming is claimed) sees the id already in flight and falls
        # through to a reader derived from the owner. The reservation is transient
        # (discarded in the finally below), so serial polls still take the
        # telemetry-preserving owning-handle path.
        with self._async_handles_lock:
            owner = self._async_handles.get(command_id.guid)
            handle = (
                None
                if (
                    command_id.guid in self._async_result_stream_started
                    or command_id.guid in self._async_status_in_flight
                )
                else owner
            )
            reserved_owning_handle = handle is not None
            if reserved_owning_handle:
                self._async_status_in_flight.add(command_id.guid)
        try:
            if handle is None:
                handle = (
                    _async_statement_reader(owner)
                    if owner is not None
                    else self._kernel_session.attach_async_statement(command_id.guid)
                )
            state, failure = handle.status()
        except Exception as exc:
            if _is_not_found(exc):
                # The server doesn't recognise the id (404). Two cases,
                # disambiguated by whether we ever tracked it as async:
                #   * still in _async_handles -> a live async command the
                #     server lost? Shouldn't happen; fall through to the
                #     not-tracked answer below.
                #   * not (or no longer) tracked async -> either a sync
                #     command (its id was never a standalone server
                #     statement; terminal-by-construction since the result
                #     was materialised before execute_command returned) or
                #     an async command that was closed and has since aged
                #     out of the server's result TTL.
                # A closed async command reports CLOSED via the 200 path
                # above for as long as it's queryable; once it 404s it's
                # genuinely gone. SUCCEEDED is the truthful terminal answer
                # for the sync case and a harmless one for an aged-out
                # closed command (a client polling a closed command saw
                # CLOSED while it was live). Matches the prior
                # sync-fall-through behaviour.
                return CommandState.SUCCEEDED
            raise _wrap_kernel_exception("get_query_state", exc) from exc
        finally:
            # Release the owning-handle reservation once this poll's
            # status() has completed (or raised). Only the reserver clears
            # it, so a concurrent poll that used a derived reader
            # never touches another poller's reservation.
            if reserved_owning_handle:
                with self._async_handles_lock:
                    self._async_status_in_flight.discard(command_id.guid)
        if state == "Failed" and failure is not None:
            # Surface server-reported failure as a database error so
            # the cursor's polling loop terminates with the right
            # exception class — matches the Thrift backend's
            # behaviour on TOperationState::ERROR_STATE. Routed
            # through ``_wrap_kernel_exception`` rather than
            # ``_reraise_kernel_error`` directly so a non-
            # ``KernelError``-shaped ``failure`` (kernel API drift —
            # struct, dict, etc.) still produces a mapped PEP 249
            # exception instead of a confusing
            # ``TypeError: exception causes must derive from
            # BaseException`` from the ``from`` clause.
            if isinstance(failure, BaseException):
                raise _wrap_kernel_exception("get_query_state", failure) from failure
            raise _wrap_kernel_exception("get_query_state", Exception(repr(failure)))
        return _STATE_TO_COMMAND_STATE.get(state, CommandState.FAILED)

    def get_execution_result(
        self,
        command_id: CommandId,
        cursor: "Cursor",
    ) -> "ResultSet":
        # Prefer the original owning async handle for the first
        # in-process result stream. The kernel attaches the real
        # ExecuteStatementAsync telemetry to that handle; attached
        # handles intentionally use no-op telemetry, so always
        # re-attaching loses the SEA async statement row when the result
        # is drained. After the owning result stream has been started,
        # derive a reader for re-fetch. This preserves the Thrift-parity
        # behavior where results remain re-callable until explicit close.
        #
        # Concurrency: the owning handle is shared, and ``await_result()``
        # below runs OUTSIDE the lock, so it must not run on the same
        # handle a concurrent ``get_query_state`` poll is already using
        # for ``status()``. Mirror that method's guard here — if a status
        # poll has the owning handle reserved (guid in
        # ``_async_status_in_flight``), derive an independent reader,
        # exactly as an in-flight peer poll
        # does. In the normal serial flow (poll to terminal, then fetch)
        # the reservation is already discarded, so the fetch still takes
        # the telemetry-preserving owning-handle path.
        #
        # If this connection does not hold the owning handle,
        # ``attach_async_statement`` issues a
        # GetStatementStatus to seed the handle; a 404 (unknown / aged-out
        # id) surfaces as a NotFound KernelError mapped to
        # ``ProgrammingError`` below via ``_wrap_kernel_exception``.
        if self._kernel_session is None:
            raise InterfaceError("get_execution_result requires an open session.")
        with self._async_handles_lock:
            owner = self._async_handles.get(command_id.guid)
            handle = (
                None
                if (
                    command_id.guid in self._async_result_stream_started
                    or command_id.guid in self._async_status_in_flight
                )
                else owner
            )
            uses_owning_handle = handle is not None
            if uses_owning_handle:
                self._async_result_stream_started.add(command_id.guid)
        try:
            if handle is None:
                handle = (
                    _async_statement_reader(owner)
                    if owner is not None
                    else self._kernel_session.attach_async_statement(command_id.guid)
                )
            stream = handle.await_result()
        except Exception as exc:
            if uses_owning_handle:
                with self._async_handles_lock:
                    self._async_result_stream_started.discard(command_id.guid)
            raise _wrap_kernel_exception("get_execution_result", exc) from exc
        # ``KernelResultSet.__init__`` calls ``arrow_schema()`` which
        # can raise — map that to PEP 249 too.
        #
        # Unlike the ``await_result()`` failure above, we deliberately do
        # NOT discard the ``_async_result_stream_started`` marker here.
        # By this point ``await_result()`` has already succeeded, so the
        # owning handle's result stream has been started (and may be
        # partially consumed); re-awaiting that same handle on a retry is
        # not safe. Leaving the marker set routes any retry through the
        # reader fallback, which re-materialises a fresh stream.
        # The trade-off is that such a retry loses the async-statement
        # telemetry — an accepted, narrow gap limited to the case where
        # result-set construction fails after a successful await.
        try:
            result_set = self._make_result_set(stream, cursor, command_id)
            result_set.num_modified_rows = handle.num_modified_rows
            return result_set
        except Exception as exc:
            raise _wrap_kernel_exception("get_execution_result", exc) from exc

    # ── Metadata ───────────────────────────────────────────────────

    def _make_result_set(
        self,
        kernel_handle: Any,
        cursor: "Cursor",
        command_id: CommandId,
    ) -> "ResultSet":
        """Build a ``KernelResultSet`` from any kernel handle. Used
        by sync execute, ``get_execution_result``, and all metadata
        paths to keep construction in one place.

        Sets ``cursor.active_command_id`` here so every result-producing
        path — sync execute, async fetch, AND metadata — leaves the
        cursor pointing at the command that produced the current result
        set. This matches the Thrift backend, which sets it
        unconditionally in ``_handle_execute_response``. Without it,
        ``cursor.query_id`` / ``get_query_state`` would stay pinned to a
        prior query after a metadata call (the metadata methods mint a
        synthetic command id but previously never published it)."""
        cursor.active_command_id = command_id
        return KernelResultSet(
            connection=cursor.connection,
            backend=self,
            kernel_handle=kernel_handle,
            command_id=command_id,
            arraysize=cursor.arraysize,
            buffer_size_bytes=cursor.buffer_size_bytes,
        )

    def _synthetic_command_id(self) -> CommandId:
        """Metadata calls don't produce a server statement id; mint
        a synthetic UUID so the ``ResultSet`` still has a stable
        identifier the cursor can attribute logs to.

        Plain ``uuid.uuid4().hex`` (no prefix) — anything that
        consumes ``cursor.query_id`` downstream (telemetry, log
        ingestion) sees a UUID-shaped string rather than a
        connector-internal magic prefix it cannot parse."""
        return CommandId.from_sea_statement_id(uuid.uuid4().hex)

    def get_catalogs(
        self,
        session_id: SessionId,
        max_rows: int,
        max_bytes: int,
        cursor: "Cursor",
    ) -> "ResultSet":
        if self._kernel_session is None:
            raise InterfaceError("get_catalogs requires an open session.")
        try:
            stream = self._kernel_session.metadata().list_catalogs()
            return self._make_result_set(stream, cursor, self._synthetic_command_id())
        except Exception as exc:
            raise _wrap_kernel_exception("get_catalogs", exc) from exc

    def get_schemas(
        self,
        session_id: SessionId,
        max_rows: int,
        max_bytes: int,
        cursor: "Cursor",
        catalog_name: Optional[str] = None,
        schema_name: Optional[str] = None,
    ) -> "ResultSet":
        if self._kernel_session is None:
            raise InterfaceError("get_schemas requires an open session.")
        try:
            stream = self._kernel_session.metadata().list_schemas(
                catalog=_catalog_or_none(catalog_name),
                schema_pattern=schema_name,
            )
            return self._make_result_set(stream, cursor, self._synthetic_command_id())
        except Exception as exc:
            raise _wrap_kernel_exception("get_schemas", exc) from exc

    def get_tables(
        self,
        session_id: SessionId,
        max_rows: int,
        max_bytes: int,
        cursor: "Cursor",
        catalog_name: Optional[str] = None,
        schema_name: Optional[str] = None,
        table_name: Optional[str] = None,
        table_types: Optional[List[str]] = None,
    ) -> "ResultSet":
        if self._kernel_session is None:
            raise InterfaceError("get_tables requires an open session.")
        try:
            # The kernel filters ``table_types`` with case-sensitive
            # matching for Thrift parity. Forward the values unchanged
            # to preserve those semantics and streaming for large schemas.
            stream = self._kernel_session.metadata().list_tables(
                catalog=escape_metadata_catalog_name(
                    _catalog_or_none(catalog_name), self._escape_catalog_name
                ),
                schema_pattern=schema_name,
                table_pattern=table_name,
                table_types=table_types if table_types else None,
            )
            return self._make_result_set(stream, cursor, self._synthetic_command_id())
        except Exception as exc:
            raise _wrap_kernel_exception("get_tables", exc) from exc

    def get_columns(
        self,
        session_id: SessionId,
        max_rows: int,
        max_bytes: int,
        cursor: "Cursor",
        catalog_name: Optional[str] = None,
        schema_name: Optional[str] = None,
        table_name: Optional[str] = None,
        column_name: Optional[str] = None,
    ) -> "ResultSet":
        if self._kernel_session is None:
            raise InterfaceError("get_columns requires an open session.")
        try:
            # `catalog_name=None` is supported: the kernel issues
            # `SHOW COLUMNS IN ALL CATALOGS` server-side and the
            # response carries `catalogName` per row, so each result
            # row's `TABLE_CAT` is correctly attributed. Matches the
            # Thrift backend's `getColumns(null, …)` behaviour from
            # the user's perspective.
            stream = self._kernel_session.metadata().list_columns(
                catalog=_catalog_or_none(catalog_name),
                schema_pattern=schema_name,
                table_pattern=table_name,
                column_pattern=column_name,
            )
            return self._make_result_set(stream, cursor, self._synthetic_command_id())
        except Exception as exc:
            raise _wrap_kernel_exception("get_columns", exc) from exc

    # ── Misc ───────────────────────────────────────────────────────

    @property
    def max_download_threads(self) -> int:
        return self._max_download_threads


_STATE_TO_COMMAND_STATE: Dict[str, CommandState] = {
    "Pending": CommandState.PENDING,
    "Running": CommandState.RUNNING,
    "Succeeded": CommandState.SUCCEEDED,
    "Failed": CommandState.FAILED,
    "Cancelled": CommandState.CANCELLED,
    "Closed": CommandState.CLOSED,
}


def _kernel_tls_kwargs(ssl_options: Optional[SSLOptions]) -> Dict[str, Any]:
    """Translate the connector's ``SSLOptions`` into the kernel
    ``Session``'s ``tls_*`` kwargs.

    Only non-default settings are emitted, so a stock TLS config
    produces an empty dict (kernel keeps its secure default: validate
    the system trust store, verify chain + hostname).

    Mappings (note the inverted booleans — the connector expresses
    *verify*, the kernel expresses *skip*):

    - ``tls_verify=False``          → ``tls_skip_verify=True`` **and**
      ``tls_skip_hostname_verify=True``
    - ``tls_verify_hostname=False`` → ``tls_skip_hostname_verify=True``
    - ``tls_trusted_ca_file``       → ``tls_ca_cert`` (PEM bytes)
    - ``tls_client_cert_file`` (+ key file) → ``tls_client_cert`` /
      ``tls_client_key`` (PEM bytes) for mutual TLS.

    The connector's certificate files are read into bytes here because
    the kernel's pyo3 surface takes in-memory PEM, not paths.
    """
    if ssl_options is None:
        return {}

    # The kernel rejects an in-memory key without a certificate, but a lone key file
    # used to be dropped here before it could reach that validation. Reject the
    # incomplete connector configuration directly instead.
    ssl_options.validate_client_identity()

    kwargs: Dict[str, Any] = {}

    # Inverted booleans. Emit only the insecure (skip) direction so the
    # default secure path stays implicit. ``tls_verify=False`` disables
    # all chain validation, which subsumes hostname verification — so we
    # also emit ``tls_skip_hostname_verify`` to match ``SSLOptions``'s
    # own semantics (``create_ssl_context`` sets ``check_hostname=False``
    # whenever ``tls_verify`` is False). Without this the kernel could
    # still attempt a hostname check the connector considers disabled.
    if ssl_options.tls_verify is False:
        kwargs["tls_skip_verify"] = True
        kwargs["tls_skip_hostname_verify"] = True
    elif ssl_options.tls_verify_hostname is False:
        kwargs["tls_skip_hostname_verify"] = True

    ca_file = ssl_options.tls_trusted_ca_file
    if ca_file:
        kwargs["tls_ca_cert"] = _read_pem_bytes(ca_file, "tls_trusted_ca_file")

    cert_file = ssl_options.tls_client_cert_file
    key_file = ssl_options.tls_client_cert_key_file
    if cert_file:
        # The kernel pairs cert + key for mutual TLS; a cert without a
        # key (or vice versa) is rejected kernel-side. The connector's
        # SSLOptions allows a combined cert+key file (key_file None), so
        # fall back to the cert file for the key in that case.
        kwargs["tls_client_cert"] = _read_pem_bytes(cert_file, "tls_client_cert_file")
        kwargs["tls_client_key"] = _read_pem_bytes(
            key_file or cert_file, "tls_client_cert_key_file"
        )
        # The kernel has no surface for an encrypted client key today.
        # Reject loudly rather than hand the kernel a key it can't
        # decrypt (which would fail with an opaque TLS parse error).
        if ssl_options.tls_client_cert_key_password:
            raise NotSupportedError(
                "use_kernel=True does not support a password-protected mTLS "
                "client key (tls_client_cert_key_password). Provide an "
                "unencrypted PEM key, or use the Thrift backend (default)."
            )

    return kwargs


def _kernel_secs(value: Union[int, float]) -> Union[int, float]:
    """Express a retry delay/duration in the kernel binding's units.

    Published wheels through 1.5.0 declare the retry delay/duration
    kwargs as whole-second integers, so an integral value (``1.0``) is
    narrowed to ``int`` — the binding would reject the float as
    ``TypeError``. Fractional values keep their ``float`` precision;
    ``open_session`` fails clearly when the installed wheel cannot take
    them. A fractional-capable binding accepts the narrowed ``int`` too.
    """
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _kernel_retry_kwargs(retry_options: Dict[str, Any]) -> Dict[str, Any]:
    """Translate the connector's ``_retry_*`` tuning into the kernel
    ``Session``'s ``retry_*`` kwargs.

    The kernel path applies the **Thrift** defaults, bounds and
    validation (measured Thrift semantics), so an untuned
    ``use_kernel=True`` connection sends 30 retries after the first
    attempt, 1s/60s backoff bounds and a 900s budget — matching the
    Thrift backend rather than the kernel's own 5-retry default.

    Mappings (connector → kernel):

    - ``retry_delay_min`` (float secs) → ``retry_min_wait_secs``
      (integral values as ``int`` for the whole-second bindings through
      1.5.0, fractional values as ``float`` — gated in ``open_session``)
    - ``retry_delay_max`` (float secs) → ``retry_max_wait_secs``
    - ``retry_stop_after_attempts_count`` (int; on Thrift this counts
      **retries after the first request**, i.e. ``n`` allows at most
      ``n + 1`` requests) → ``retry_max_attempts`` = ``count + 1``
      (the kernel binding takes total attempts)
    - ``retry_stop_after_attempts_duration`` (float secs) →
      ``retry_overall_timeout_secs``
    - ``retry_dangerous_codes`` (iterable of int) →
      ``retry_dangerous_codes`` (extra codes ExecuteStatement retries)
    - ``respect_server_retry_after_header`` (bool) →
      ``retry_require_retry_after``
    - ``retry_max_redirects`` (int) → ``retry_max_redirects``

    Out-of-range values are clamped to the same bounds with the same
    warning as Thrift, and ``retry_delay_min > retry_delay_max`` raises
    the same ``ValueError``. A negative ``_retry_max_redirects`` also
    raises ``ValueError``, because the kernel takes an unsigned count.
    ``_retry_delay_default`` has no kernel counterpart; ``session.py``
    warns when it is supplied.
    """
    # Mirrors thrift_backend's ``_retry_policy`` so the two paths share
    # defaults/bounds. Duplicated here because the kernel backend must
    # not import the (thrift-importing) thrift_backend module. The
    # ``_retry_delay_default`` row is Thrift-only and has no kernel
    # counterpart, so it is deliberately absent.
    policy = {  # given key -> (type, default, min, max)
        "retry_delay_min": (float, 1, 0.1, 60),
        "retry_delay_max": (float, 60, 5, 3600),
        "retry_stop_after_attempts_count": (int, 30, 1, 60),
        "retry_stop_after_attempts_duration": (float, 900, 1, 86400),
    }

    kwargs: Dict[str, Any] = {}
    bounded: Dict[str, Any] = {}
    for key, (type_, default, min_, max_) in policy.items():
        given = retry_options.get(key)
        if given is None:
            bounded[key] = default
            continue
        coerced = type_(given)
        value = min(max_, max(min_, coerced))
        if value != coerced:
            logger.warning(
                "Override out of policy retry parameter: "
                + "{} given {}, restricted to {}".format("_" + key, coerced, value)
            )
        bounded[key] = value

    # Fail on retry delay min > max, exactly as the Thrift backend does.
    if (
        bounded["retry_stop_after_attempts_count"] > 1
        and bounded["retry_delay_min"] > bounded["retry_delay_max"]
    ):
        raise ValueError(
            "Invalid configuration enables retries with retry delay min(={}) > max(={})".format(
                bounded["retry_delay_min"], bounded["retry_delay_max"]
            )
        )

    # The four tuned values are always sent so the kernel path carries
    # the Thrift defaults rather than the kernel's own.
    # Published bindings through 1.5.0 declare the delay/duration kwargs
    # as whole-second integers, so integral values are narrowed to
    # ``int`` — a ``1.0`` float would die as ``TypeError`` there.
    # Fractional values keep their ``float`` precision; ``open_session``
    # fails clearly when the installed wheel cannot take them.
    kwargs["retry_min_wait_secs"] = _kernel_secs(bounded["retry_delay_min"])
    kwargs["retry_max_wait_secs"] = _kernel_secs(bounded["retry_delay_max"])
    # Thrift's count is retries after the first request (count 2 makes
    # at most 3 requests); the kernel binding takes total attempts.
    kwargs["retry_max_attempts"] = bounded["retry_stop_after_attempts_count"] + 1
    kwargs["retry_overall_timeout_secs"] = _kernel_secs(
        bounded["retry_stop_after_attempts_duration"]
    )

    dangerous_codes = retry_options.get("retry_dangerous_codes")
    if dangerous_codes:
        kwargs["retry_dangerous_codes"] = [int(code) for code in dangerous_codes]

    if retry_options.get("respect_server_retry_after_header"):
        kwargs["retry_require_retry_after"] = True

    # Thrift ignores a falsy limit (``if _max_redirects:``), so 0 keeps
    # the default redirect handling here too. The kernel binding takes an
    # unsigned count, so a negative value is rejected instead of overflowing.
    max_redirects = retry_options.get("retry_max_redirects")
    if max_redirects:
        if int(max_redirects) < 0:
            raise ValueError(
                "_retry_max_redirects must be >= 0 on the kernel backend; "
                "got {}".format(max_redirects)
            )
        kwargs["retry_max_redirects"] = int(max_redirects)

    return kwargs


def _read_pem_bytes(path: str, label: str) -> bytes:
    """Read a PEM file into bytes, mapping IO errors to a clear
    ``ProgrammingError`` that names the offending TLS option. An empty
    file is rejected here too — otherwise it reaches the kernel as
    empty PEM and surfaces as a cryptic ``no certificates found`` /
    parse error far from the misconfigured path."""
    try:
        with open(path, "rb") as f:
            data = f.read()
    except OSError as exc:
        raise ProgrammingError(
            f"Failed to read {label} '{path}' for the kernel TLS config: {exc}"
        ) from exc
    if not data.strip():
        raise ProgrammingError(
            f"{label} '{path}' is empty; expected PEM-encoded content for the "
            "kernel TLS config."
        )
    return data
