"""Unit tests for the kernel backend's auth bridge.

Tests verify:
  - PAT routes through ``auth_type='pat'``.
  - ``TokenFederationProvider``-wrapped PAT also routes through
    PAT (every provider built by ``get_python_sql_connector_auth_provider``
    is federation-wrapped, so the naive isinstance check has to
    look through the wrapper).
  - OAuth M2M (``oauth_client_id`` + ``oauth_client_secret``) routes
    through ``auth_type='oauth-m2m'`` with the raw creds forwarded.
  - OAuth U2M (``auth_type='databricks-oauth'`` or ``'azure-oauth'``)
    routes through ``auth_type='oauth-u2m'``; on the kernel path
    ``azure-oauth`` is an alias for ``databricks-oauth`` (the in-house
    workspace-federated flow serves Azure workspaces too) (PECOBLR-4120).
  - A custom ``credentials_provider`` routes through ``auth_type='external'``
    with the connector's provider chain as the ``header_provider``, and wins
    over ``access_token`` / ``auth_type`` as on Thrift.
  - Any other non-PAT shape raises ``NotSupportedError`` with a clear,
    actionable message.
"""

from __future__ import annotations

import json
from unittest.mock import Mock

import pytest

# auth_bridge.py itself has no pyarrow or kernel-wheel deps. The
# `databricks.sql.backend.kernel` package's __init__.py deliberately
# does *not* eagerly re-export from .client either (which would
# require the kernel wheel). So this test can run on the
# default-deps CI matrix without any extras. No importorskip needed.

from databricks.sql.auth.auth import (
    PYSQL_OAUTH_CLIENT_ID,
    PYSQL_OAUTH_SCOPES,
    PYSQL_OAUTH_REDIRECT_PORT_RANGE,
)
from databricks.sql.auth.authenticators import (
    AccessTokenAuthProvider,
    AuthProvider,
)
from databricks.sql.backend.kernel.auth_bridge import (
    _extract_bearer_token,
    _KernelTokenStore,
    kernel_auth_kwargs,
)
from databricks.sql.exc import NotSupportedError, ProgrammingError
from databricks.sql.experimental.oauth_persistence import (
    OAuthPersistence,
    OAuthPersistenceCache,
    OAuthToken,
)


class _FakeOAuthProvider(AuthProvider):
    """Stand-in for any non-PAT provider. The bridge should reject
    these with NotSupportedError."""

    def add_headers(self, request_headers):
        request_headers["Authorization"] = "Bearer oauth-token-xyz"


class _MalformedProvider(AuthProvider):
    """Provider that returns a non-Bearer Authorization header."""

    def add_headers(self, request_headers):
        request_headers["Authorization"] = "Basic dXNlcjpwYXNz"


class _SilentProvider(AuthProvider):
    """Provider that writes nothing — misconfigured auth."""

    def add_headers(self, request_headers):
        pass


class TestExtractBearerToken:
    def test_pat_provider_returns_token(self):
        p = AccessTokenAuthProvider("dapi-abc-123")
        assert _extract_bearer_token(p) == "dapi-abc-123"

    def test_non_bearer_auth_returns_none(self):
        assert _extract_bearer_token(_MalformedProvider()) is None

    def test_silent_provider_returns_none(self):
        assert _extract_bearer_token(_SilentProvider()) is None


class TestKernelAuthKwargs:
    def test_pat_routes_to_kernel_pat(self):
        kwargs = kernel_auth_kwargs(AccessTokenAuthProvider("dapi-xyz"))
        assert kwargs == {"auth_type": "pat", "access_token": "dapi-xyz"}

    @pytest.mark.parametrize(
        "scheme",
        ["Bearer ", "bearer ", "BEARER ", "BeArEr "],
        ids=["title", "lower", "upper", "mixed"],
    )
    def test_bearer_prefix_is_case_insensitive(self, scheme):
        """RFC 6750 §2.1: the Authorization scheme is case-insensitive.
        A provider that emits ``bearer`` (lower) or ``BEARER`` (upper)
        must route through PAT, not fall through to a confusing
        ``ProgrammingError`` from the missing-header check."""

        class _CustomCaseProvider(AccessTokenAuthProvider):
            def add_headers(self, request_headers):
                request_headers["Authorization"] = f"{scheme}dapi-xyz"

        kwargs = kernel_auth_kwargs(_CustomCaseProvider("dapi-xyz"))
        assert kwargs == {"auth_type": "pat", "access_token": "dapi-xyz"}

    @pytest.mark.parametrize(
        "bad_token",
        [
            "dapi\x00null",  # NUL
            "dapi\rfoo",  # CR
            "dapi\nfoo",  # LF
            "dapi\x7fdel",  # DEL
            "dapi has space",  # space inside token
            "dapi\tfoo",  # tab
        ],
        ids=["nul", "cr", "lf", "del", "space", "tab"],
    )
    def test_token_with_control_chars_or_whitespace_rejected(self, bad_token):
        """Defense-in-depth: a Bearer token containing CR/LF/NUL would
        let a misbehaving HTTP stack split or terminate the
        Authorization header line. Space/tab are also rejected
        because RFC 6750 forbids whitespace inside the credential
        token. Surface as ``ProgrammingError`` at bridge-build time."""

        class _BadTokenProvider(AccessTokenAuthProvider):
            def add_headers(self, request_headers):
                request_headers["Authorization"] = f"Bearer {bad_token}"

        with pytest.raises(ProgrammingError, match="control characters or whitespace"):
            kernel_auth_kwargs(_BadTokenProvider("ignored"))

    def test_federation_wrapped_pat_routes_to_kernel_pat(self):
        """``get_python_sql_connector_auth_provider`` always wraps
        the base provider in a ``TokenFederationProvider``, so the
        PAT case never reaches us unwrapped in practice. The bridge
        must look through the federation wrapper to find the
        underlying ``AccessTokenAuthProvider``.

        Construct a real ``TokenFederationProvider`` (with a mock
        http_client — `_exchange_token` never fires for a plain
        ``dapi-…`` PAT because it isn't a JWT, so the mock is never
        called). This exercises the real ``add_headers`` path the
        bridge sees in production.
        """
        from databricks.sql.auth.token_federation import TokenFederationProvider

        base = AccessTokenAuthProvider("dapi-abc")
        federated = TokenFederationProvider(
            hostname="https://example.cloud.databricks.com",
            external_provider=base,
            http_client=Mock(),
        )
        kwargs = kernel_auth_kwargs(federated)
        assert kwargs == {"auth_type": "pat", "access_token": "dapi-abc"}

    def test_pat_with_silent_provider_raises_programming_error(self):
        """An AccessTokenAuthProvider that produces no Authorization
        header is misconfigured; surface that at bridge-build time,
        not on the first kernel HTTP request. ``ProgrammingError`` so
        the bridge's error surface is uniformly PEP 249."""
        broken = AccessTokenAuthProvider("dapi-x")
        broken.add_headers = lambda h: None  # type: ignore[method-assign]
        with pytest.raises(ProgrammingError, match="Bearer"):
            kernel_auth_kwargs(broken)

    def test_generic_oauth_provider_raises_not_supported(self):
        # No auth_options → a non-PAT provider with no M2M/U2M signal
        # falls through to the generic "other auth flows" rejection.
        with pytest.raises(NotSupportedError, match="Use the Thrift backend"):
            kernel_auth_kwargs(_FakeOAuthProvider())

    def test_silent_non_pat_provider_also_raises_not_supported(self):
        """Even if a non-PAT provider produces no header, the bridge
        rejects the type itself — we don't try to extract a token
        from something we already know is unsupported."""
        with pytest.raises(NotSupportedError):
            kernel_auth_kwargs(_SilentProvider())


class TestKernelOAuthM2M:
    def test_m2m_forwards_raw_client_credentials(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {"oauth_client_id": "sp-uuid", "oauth_client_secret": "shh"},
        )
        assert kwargs == {
            "auth_type": "oauth-m2m",
            "client_id": "sp-uuid",
            "client_secret": "shh",
        }

    def test_m2m_includes_scopes_when_provided(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp-uuid",
                "oauth_client_secret": "shh",
                "oauth_scopes": ["all-apis", "sql"],
            },
        )
        assert kwargs["oauth_scopes"] == ["all-apis", "sql"]

    def test_m2m_forwards_token_url(self):
        # token_url is an auth-agnostic token-endpoint override (JDBC parity),
        # so the shared-secret M2M path forwards it too — not just JWT.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp-uuid",
                "oauth_client_secret": "shh",
                "token_url": "https://login.microsoftonline.com/t/oauth2/v2.0/token",
            },
        )
        assert (
            kwargs["token_url"]
            == "https://login.microsoftonline.com/t/oauth2/v2.0/token"
        )

    def test_m2m_normalizes_space_delimited_scopes(self):
        # DatabricksOAuthProvider stores scopes as a single
        # space-delimited string; the bridge splits it to a list.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp",
                "oauth_client_secret": "s",
                "oauth_scopes": "all-apis sql",
            },
        )
        assert kwargs["oauth_scopes"] == ["all-apis", "sql"]

    def test_m2m_takes_precedence_over_pat(self):
        # A workload passing both a token and M2M creds resolves to the
        # refreshing M2M path, not the static token.
        kwargs = kernel_auth_kwargs(
            AccessTokenAuthProvider("dapi-xyz"),
            {"oauth_client_id": "id", "oauth_client_secret": "sec"},
        )
        assert kwargs["auth_type"] == "oauth-m2m"

    def test_client_id_without_secret_does_not_trigger_m2m(self):
        # Only oauth_client_id (the U2M custom-client case) must NOT be
        # mistaken for M2M; with a PAT provider it routes to PAT.
        kwargs = kernel_auth_kwargs(
            AccessTokenAuthProvider("dapi-xyz"),
            {"oauth_client_id": "id"},
        )
        assert kwargs == {"auth_type": "pat", "access_token": "dapi-xyz"}


class TestKernelOAuthM2MJwt:
    """JWT private-key M2M (RFC 7523 client assertion) → the kernel's
    ``oauth-m2m-jwt``. Driven by ``oauth_jwt_key_file`` (unambiguous
    private-key intent); requires ``oauth_client_id`` + ``oauth_jwt_kid``."""

    def test_full_kwargs_route_to_oauth_m2m_jwt(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp-uuid",
                "oauth_jwt_key_file": "/keys/jwt.pem",
                "oauth_jwt_kid": "kid-1",
                "oauth_jwt_passphrase": "pw",
                "oauth_jwt_algorithm": "ES256",
                "token_url": "https://login.microsoftonline.com/t/oauth2/v2.0/token",
                "oauth_scopes": ["2ff814a6-.../.default"],
            },
        )
        assert kwargs == {
            "auth_type": "oauth-m2m-jwt",
            "client_id": "sp-uuid",
            "jwt_key_file": "/keys/jwt.pem",
            "jwt_kid": "kid-1",
            "jwt_passphrase": "pw",
            "jwt_algorithm": "ES256",
            "token_url": "https://login.microsoftonline.com/t/oauth2/v2.0/token",
            "oauth_scopes": ["2ff814a6-.../.default"],
        }

    def test_minimal_kwargs_omit_optionals(self):
        # Only the three required fields; the kernel fills the rest
        # (RS256 algorithm, all-apis scope, OIDC discovery).
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp-uuid",
                "oauth_jwt_key_file": "/keys/jwt.pem",
                "oauth_jwt_kid": "kid-1",
            },
        )
        assert kwargs == {
            "auth_type": "oauth-m2m-jwt",
            "client_id": "sp-uuid",
            "jwt_key_file": "/keys/jwt.pem",
            "jwt_kid": "kid-1",
        }

    def test_normalizes_space_delimited_scopes(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp",
                "oauth_jwt_key_file": "/k.pem",
                "oauth_jwt_kid": "k",
                "oauth_scopes": "all-apis sql",
            },
        )
        assert kwargs["oauth_scopes"] == ["all-apis", "sql"]

    def test_takes_precedence_over_pat(self):
        # A private key alongside an ambient PAT resolves to the
        # (refreshing) JWT M2M path, not the static token.
        kwargs = kernel_auth_kwargs(
            AccessTokenAuthProvider("dapi-xyz"),
            {
                "oauth_client_id": "sp",
                "oauth_jwt_key_file": "/k.pem",
                "oauth_jwt_kid": "k",
            },
        )
        assert kwargs["auth_type"] == "oauth-m2m-jwt"

    def test_missing_client_id_raises_programming_error(self):
        with pytest.raises(ProgrammingError, match="oauth_client_id"):
            kernel_auth_kwargs(
                None,
                {"oauth_jwt_key_file": "/k.pem", "oauth_jwt_kid": "k"},
            )

    def test_missing_kid_raises_programming_error(self):
        with pytest.raises(ProgrammingError, match="oauth_jwt_kid"):
            kernel_auth_kwargs(
                None,
                {"oauth_client_id": "sp", "oauth_jwt_key_file": "/k.pem"},
            )

    def test_jwt_plus_client_secret_is_rejected(self):
        with pytest.raises(NotSupportedError, match="oauth_client_secret"):
            kernel_auth_kwargs(
                None,
                {
                    "oauth_client_id": "sp",
                    "oauth_jwt_key_file": "/k.pem",
                    "oauth_jwt_kid": "k",
                    "oauth_client_secret": "shh",
                },
            )

    def test_jwt_plus_credentials_provider_is_rejected(self):
        with pytest.raises(NotSupportedError, match="credentials_provider"):
            kernel_auth_kwargs(
                None,
                {
                    "oauth_client_id": "sp",
                    "oauth_jwt_key_file": "/k.pem",
                    "oauth_jwt_kid": "k",
                    "credentials_provider": object(),
                },
            )

    @pytest.mark.parametrize("u2m_auth_type", ["databricks-oauth", "azure-oauth"])
    def test_jwt_plus_u2m_auth_type_is_rejected(self, u2m_auth_type):
        # A U2M auth_type signals browser-flow intent; a private key alongside
        # it is ambiguous (mirrors the shared-secret M2M + U2M guard). Both U2M
        # types must trip it — azure-oauth is a U2M type on the kernel path.
        with pytest.raises(NotSupportedError, match="oauth_jwt_key_file"):
            kernel_auth_kwargs(
                None,
                {
                    "oauth_client_id": "sp",
                    "oauth_jwt_key_file": "/k.pem",
                    "oauth_jwt_kid": "k",
                    "auth_type": u2m_auth_type,
                },
            )

    def test_federation_client_id_forwarded(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp",
                "oauth_jwt_key_file": "/k.pem",
                "oauth_jwt_kid": "k",
                "identity_federation_client_id": "fed",
            },
        )
        assert kwargs["identity_federation_client_id"] == "fed"


class TestKernelOAuthU2M:
    """``databricks-oauth`` and ``azure-oauth`` both route to the kernel's U2M.

    The kernel core default U2M app is ``databricks-sql-connector`` /
    ``sql offline_access`` / port 8030 (see PECOBLR-4039). The Python
    connector is an OVERRIDE: on the kernel path it forwards its OWN
    coupled ``client_id`` + ``redirect_ports`` bundle (the full registered
    port list, for busy-port fallback) so it authenticates as
    ``databricks-sql-python`` rather than the kernel default. A caller
    may override ``oauth_scopes``; absent one, ``PYSQL_OAUTH_SCOPES`` is
    forwarded as the default.

    ``azure-oauth`` (Azure AD U2M) resolves identically to ``databricks-oauth``
    on the kernel path: the kernel runs the in-house workspace-federated flow
    (which Azure workspaces support), not Thrift's direct-Entra flow — see
    ``test_azure_oauth_maps_to_in_house_u2m`` (PECOBLR-4120)."""

    def test_bare_databricks_oauth_forwards_full_python_bundle(self):
        # No overrides → forward the databricks-sql-python bundle in full
        # so the kernel does NOT fall back to its databricks-sql-connector
        # default. This is the parity-with-Thrift acceptance criterion.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {"auth_type": "databricks-oauth"},
        )
        assert kwargs == {
            "auth_type": "oauth-u2m",
            "client_id": PYSQL_OAUTH_CLIENT_ID,
            # Full registered port list → the kernel binds the first free one.
            "redirect_ports": list(PYSQL_OAUTH_REDIRECT_PORT_RANGE),
            "oauth_scopes": list(PYSQL_OAUTH_SCOPES),
            # token_cache_enabled defaults to False (disable-by-default).
            "token_cache_enabled": False,
        }

    def test_azure_oauth_maps_to_in_house_u2m(self):
        # azure-oauth (Azure AD U2M) routes to the kernel's oauth-u2m exactly
        # like databricks-oauth: the kernel runs the in-house workspace-federated
        # browser flow (the workspace federates login to Entra), which Azure
        # workspaces support. It forwards the same databricks-sql-python bundle
        # — NOT the Thrift Azure app (96eecda7 / port 8030), which is registered
        # for the direct-Entra flow the kernel does not perform. PECOBLR-4120.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {"auth_type": "azure-oauth"},
        )
        assert kwargs == {
            "auth_type": "oauth-u2m",
            "client_id": PYSQL_OAUTH_CLIENT_ID,
            "redirect_ports": list(PYSQL_OAUTH_REDIRECT_PORT_RANGE),
            "oauth_scopes": list(PYSQL_OAUTH_SCOPES),
            # token_cache_enabled defaults to False (disable-by-default).
            "token_cache_enabled": False,
        }

    def test_azure_oauth_honors_custom_client_id_port_and_scopes(self):
        # The same caller overrides available to databricks-oauth work for
        # azure-oauth (they share the U2M branch).
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "azure-oauth",
                "oauth_client_id": "custom-client",
                "oauth_scopes": ["custom-scope", "offline_access"],
                "oauth_redirect_port": 9999,
            },
        )
        assert kwargs == {
            "auth_type": "oauth-u2m",
            "client_id": "custom-client",
            "redirect_ports": [9999],
            "oauth_scopes": ["custom-scope", "offline_access"],
            # token_cache_enabled defaults to False (disable-by-default).
            "token_cache_enabled": False,
        }

    def test_u2m_custom_client_id_port_and_scopes_honored(self):
        # A caller may override the coupled client_id + redirect port and the
        # oauth_scopes. The single custom port is forwarded as a one-element
        # redirect_ports list; all three are forwarded as supplied.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_client_id": "custom-client",
                "oauth_scopes": ["custom-scope", "offline_access"],
                "oauth_redirect_port": 9999,
            },
        )
        assert kwargs == {
            "auth_type": "oauth-u2m",
            "client_id": "custom-client",
            "redirect_ports": [9999],
            "oauth_scopes": ["custom-scope", "offline_access"],
            # token_cache_enabled defaults to False (disable-by-default).
            "token_cache_enabled": False,
        }

    def test_u2m_custom_client_id_only_falls_back_to_connector_defaults(self):
        # A custom client_id without explicit scopes/port fills the
        # remaining two from the connector defaults — a custom client_id
        # still uses PYSQL_OAUTH_SCOPES and the default redirect-port list.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_client_id": "custom-client",
            },
        )
        assert kwargs == {
            "auth_type": "oauth-u2m",
            "client_id": "custom-client",
            "redirect_ports": list(PYSQL_OAUTH_REDIRECT_PORT_RANGE),
            "oauth_scopes": list(PYSQL_OAUTH_SCOPES),
            # token_cache_enabled defaults to False (disable-by-default).
            "token_cache_enabled": False,
        }

    def test_u2m_redirect_port_coerced_to_int(self):
        # oauth_redirect_port may arrive as a string (e.g. from a DSN);
        # the kernel binding wants an int. The port override is coupled to
        # an explicit client_id (see the coupling test below), so supply
        # one here to exercise the coercion path.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_client_id": "custom-client",
                "oauth_redirect_port": "8021",
            },
        )
        assert kwargs["redirect_ports"] == [8021]
        assert isinstance(kwargs["redirect_ports"][0], int)

    def test_u2m_redirect_port_non_numeric_raises_programming_error(self):
        # A garbled oauth_redirect_port is a caller error of the same class
        # as a malformed oauth_scopes, so it must surface as a PEP 249
        # ProgrammingError (not a bare ValueError from int()) for a
        # consistent, actionable exception type.
        with pytest.raises(ProgrammingError, match="oauth_redirect_port must be"):
            kernel_auth_kwargs(
                _FakeOAuthProvider(),
                {
                    "auth_type": "databricks-oauth",
                    "oauth_client_id": "custom-client",
                    "oauth_redirect_port": "not-a-port",
                },
            )

    def test_u2m_redirect_port_ignored_without_client_id(self):
        # A bare oauth_redirect_port (no explicit client_id) must NOT replace
        # the default list: it would be paired with the default
        # databricks-sql-python app, so we keep forwarding that app's full
        # registered port list. This mirrors the Thrift path's coupling, where
        # oauth_redirect_port_range is only overridden when both
        # oauth_client_id and oauth_redirect_port are supplied.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {"auth_type": "databricks-oauth", "oauth_redirect_port": 9999},
        )
        assert kwargs["redirect_ports"] == list(PYSQL_OAUTH_REDIRECT_PORT_RANGE)

    def test_u2m_honors_custom_scopes(self):
        # A caller-supplied oauth_scopes is forwarded to the kernel, even
        # without an explicit client_id. Absent one, PYSQL_OAUTH_SCOPES is
        # forwarded as the default (see the bare-bundle test above).
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_scopes": ["all-apis", "offline_access"],
            },
        )
        assert kwargs["oauth_scopes"] == ["all-apis", "offline_access"]

    def test_u2m_normalizes_space_delimited_scopes(self):
        # A space-delimited oauth_scopes string is normalized to a list,
        # mirroring the M2M path.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_scopes": "all-apis offline_access",
            },
        )
        assert kwargs["oauth_scopes"] == ["all-apis", "offline_access"]

    def test_u2m_token_cache_enabled_unset_defaults_to_false(self):
        # When oauth_token_cache_enabled is omitted, the kernel U2M kwargs
        # must include token_cache_enabled=False (disable-by-default) so the
        # kernel does not silently start persisting tokens to disk.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {"auth_type": "databricks-oauth"},
        )
        assert kwargs["token_cache_enabled"] is False

    def test_u2m_token_cache_enabled_false_forwarded(self):
        # When oauth_token_cache_enabled=False, forward token_cache_enabled=False.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_token_cache_enabled": False,
            },
        )
        assert kwargs["token_cache_enabled"] is False

    def test_u2m_token_cache_enabled_true_forwarded(self):
        # When oauth_token_cache_enabled=True, forward token_cache_enabled=True.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_token_cache_enabled": True,
            },
        )
        assert kwargs["token_cache_enabled"] is True

    @pytest.mark.parametrize(
        "raw_value",
        ["True", "true", "1", "yes", "on", "False", "false", "0", "", 1, 0],
    )
    def test_u2m_token_cache_enabled_non_bool_never_enables(self, raw_value):
        # oauth_token_cache_enabled is a typed Optional[bool] (like the
        # connector's other boolean options); only a real ``True`` enables
        # on-disk persistence. Any non-bool value (e.g. a stray string from a
        # DSN) fails safe to disabled rather than silently enabling.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": "databricks-oauth",
                "oauth_token_cache_enabled": raw_value,
            },
        )
        assert kwargs["token_cache_enabled"] is False

    @pytest.mark.parametrize("u2m_auth_type", ["databricks-oauth", "azure-oauth"])
    def test_u2m_token_cache_enabled_both_auth_types(self, u2m_auth_type):
        # token_cache_enabled applies to both databricks-oauth and azure-oauth U2M types.
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": u2m_auth_type,
                "oauth_token_cache_enabled": True,
            },
        )
        assert kwargs["token_cache_enabled"] is True

    def test_token_cache_enabled_not_forwarded_to_m2m(self):
        # oauth_token_cache_enabled should NOT be forwarded on the M2M path
        # (M2M handles its own token lifecycle independently).
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "sp-uuid",
                "oauth_client_secret": "shh",
                "oauth_token_cache_enabled": True,
            },
        )
        # On the M2M path, token_cache_enabled should NOT be present.
        assert "token_cache_enabled" not in kwargs
        assert kwargs["auth_type"] == "oauth-m2m"

    def test_token_cache_enabled_not_forwarded_to_pat(self):
        # oauth_token_cache_enabled should NOT be forwarded on the PAT path
        # (PAT is a static token with no refresh/cache mechanism).
        kwargs = kernel_auth_kwargs(
            AccessTokenAuthProvider("dapi-xyz"),
            {"oauth_token_cache_enabled": True},
        )
        # On the PAT path, token_cache_enabled should NOT be present.
        assert "token_cache_enabled" not in kwargs
        assert kwargs["auth_type"] == "pat"


class TestKernelIdentityFederationClientId:
    @pytest.mark.parametrize(
        "auth_provider,auth_options",
        [
            pytest.param(AccessTokenAuthProvider("dapi-xyz"), {}, id="pat"),
            pytest.param(
                _FakeOAuthProvider(),
                {"oauth_client_id": "sp-uuid", "oauth_client_secret": "shh"},
                id="m2m",
            ),
            pytest.param(
                _FakeOAuthProvider(),
                {"auth_type": "databricks-oauth"},
                id="u2m",
            ),
        ],
    )
    @pytest.mark.parametrize(
        "federation_client_id",
        [
            pytest.param(None, id="omitted"),
            pytest.param("", id="empty"),
            pytest.param("federation-client", id="supplied"),
        ],
    )
    def test_forwards_only_non_empty_value(
        self, auth_provider, auth_options, federation_client_id
    ):
        options = dict(auth_options)
        if federation_client_id is not None:
            options["identity_federation_client_id"] = federation_client_id

        kwargs = kernel_auth_kwargs(auth_provider, options)

        if federation_client_id:
            assert kwargs["identity_federation_client_id"] == federation_client_id
        else:
            assert "identity_federation_client_id" not in kwargs


class TestKernelAuthAmbiguity:
    """Conflicting auth signals must fail loudly at session-open rather
    than silently resolving to one flow (which would surface later as a
    confusing 401 against the wrong principal)."""

    def test_credentials_provider_plus_m2m_is_rejected(self):
        def _creds_provider():
            return lambda: {"Authorization": "Bearer x"}

        with pytest.raises(NotSupportedError, match="Ambiguous auth"):
            kernel_auth_kwargs(
                _FakeOAuthProvider(),
                {
                    "oauth_client_id": "id",
                    "oauth_client_secret": "sec",
                    "credentials_provider": _creds_provider,
                },
            )

    @pytest.mark.parametrize("u2m_auth_type", ["databricks-oauth", "azure-oauth"])
    def test_u2m_auth_type_plus_client_secret_is_rejected(self, u2m_auth_type):
        # User asked for U2M (browser) but also passed a secret (M2M). Don't
        # silently route M2M against the wrong principal. Both U2M auth types
        # (databricks-oauth and azure-oauth) must trip the ambiguity guard —
        # azure-oauth is a U2M type on the kernel path, so without the guard it
        # would fall through to the M2M branch (oauth_client_id + secret).
        with pytest.raises(NotSupportedError, match="Ambiguous auth"):
            kernel_auth_kwargs(
                _FakeOAuthProvider(),
                {
                    "auth_type": u2m_auth_type,
                    "oauth_client_id": "id",
                    "oauth_client_secret": "sec",
                },
            )


class TestKernelAzureSpM2M:
    """``azure-sp-m2m`` (Azure service-principal, client-credentials) forwards
    the Azure SP credentials to the KERNEL, which owns Azure resolution: it
    builds the Entra token endpoint + ``{app_id}/.default`` scope and
    auto-discovers the tenant from the workspace when ``azure_tenant_id`` is
    omitted (Thrift parity). The binding stays thin — it does not construct
    endpoints or scopes. PECOBLR-4141."""

    _CREDS = {
        "auth_type": "azure-sp-m2m",
        "azure_client_id": "azure-sp",
        "azure_client_secret": "azure-secret",
        "azure_tenant_id": "tenant-123",
    }

    def test_azure_sp_m2m_forwards_creds_to_kernel(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            dict(self._CREDS),
        )
        # Thin forwarding: the kernel owns endpoint/scope resolution, so no
        # token_url / oauth_scopes are constructed here.
        assert kwargs == {
            "auth_type": "azure-sp-m2m",
            "azure_client_id": "azure-sp",
            "azure_client_secret": "azure-secret",
            "azure_tenant_id": "tenant-123",
        }

    def test_azure_sp_m2m_tenant_optional_kernel_autodiscovers(self):
        # Unlike the earlier kernel slice, the kernel now auto-discovers the
        # tenant from the workspace's /aad/auth redirect (Thrift parity), so
        # omitting azure_tenant_id must NOT raise — the key is simply absent.
        opts = {
            "auth_type": "azure-sp-m2m",
            "azure_client_id": "azure-sp",
            "azure_client_secret": "azure-secret",
        }
        kwargs = kernel_auth_kwargs(_FakeOAuthProvider(), opts)
        assert kwargs == {
            "auth_type": "azure-sp-m2m",
            "azure_client_id": "azure-sp",
            "azure_client_secret": "azure-secret",
        }
        assert "azure_tenant_id" not in kwargs

    def test_azure_sp_m2m_forwards_workspace_resource_id(self):
        # The kernel always sends the Azure SP management token and, when
        # azure_workspace_resource_id is set, adds the resource-id header (for an
        # RBAC-only SP) — so the bridge forwards it rather than dropping it.
        opts = dict(
            self._CREDS,
            azure_workspace_resource_id="/subscriptions/s/resourceGroups/rg/workspace/w",
        )
        kwargs = kernel_auth_kwargs(_FakeOAuthProvider(), opts)
        assert (
            kwargs["azure_workspace_resource_id"]
            == "/subscriptions/s/resourceGroups/rg/workspace/w"
        )

    def test_azure_sp_m2m_omits_workspace_resource_id_when_absent(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            dict(self._CREDS),
        )
        assert "azure_workspace_resource_id" not in kwargs

    def test_azure_sp_m2m_requires_client_id_and_secret(self):
        with pytest.raises(ProgrammingError, match="azure_client_id"):
            kernel_auth_kwargs(
                _FakeOAuthProvider(),
                {"auth_type": "azure-sp-m2m", "azure_tenant_id": "t"},
            )

    def test_azure_sp_m2m_forwards_federation_client_id(self):
        opts = dict(self._CREDS, identity_federation_client_id="fed-client")
        kwargs = kernel_auth_kwargs(_FakeOAuthProvider(), opts)
        assert kwargs["identity_federation_client_id"] == "fed-client"

    @pytest.mark.parametrize(
        "conflicting_signal",
        [
            {"oauth_client_secret": "oauth-secret"},
            {"oauth_jwt_key_file": "/tmp/key.pem"},
        ],
    )
    def test_azure_sp_m2m_ignores_conflicting_oauth_signal(self, conflicting_signal):
        # Intentional asymmetry: every OTHER flow treats a conflicting credential
        # signal as a hard "Ambiguous auth" error, but an explicit azure-sp-m2m
        # selector carries its creds in the azure_* namespace, so a stray
        # oauth_* value is NOT a routing collision — it is
        # silently ignored (logger.warning breadcrumb only) and the Azure SP flow
        # still wins. This guards against a refactor accidentally promoting the
        # ignored signal to an error (see the routing note in auth_bridge.py).
        opts = dict(self._CREDS, **conflicting_signal)
        kwargs = kernel_auth_kwargs(_FakeOAuthProvider(), opts)
        # Does NOT raise, and routes to the Azure SP flow with only azure kwargs.
        assert kwargs == {
            "auth_type": "azure-sp-m2m",
            "azure_client_id": "azure-sp",
            "azure_client_secret": "azure-secret",
            "azure_tenant_id": "tenant-123",
        }


def _thrift_chain(header_factory):
    """The provider chain Thrift builds for ``credentials_provider``."""
    from databricks.sql.auth.authenticators import ExternalAuthProvider
    from databricks.sql.auth.token_federation import TokenFederationProvider

    return TokenFederationProvider(
        hostname="https://example.cloud.databricks.com",
        external_provider=ExternalAuthProvider(lambda: header_factory),
        http_client=Mock(),
    )


class TestKernelCredentialsProvider:
    """A custom ``credentials_provider`` maps to the kernel's
    ``auth_type='external'``: the connector's own provider chain becomes the
    per-request ``header_provider``, so caching, header handling and token
    federation stay identical to Thrift."""

    @pytest.mark.parametrize(
        "extra_options",
        [
            pytest.param({}, id="alone"),
            pytest.param({"access_token": "pat#1"}, id="with-access-token"),
            pytest.param({"auth_type": "databricks-oauth"}, id="with-u2m"),
            pytest.param({"auth_type": "azure-oauth"}, id="with-azure-u2m"),
            pytest.param(
                {
                    "auth_type": "azure-sp-m2m",
                    "azure_client_id": "azure-sp",
                    "azure_client_secret": "azure-secret",
                },
                id="with-azure-sp-m2m",
            ),
            pytest.param({"oauth_client_id": "id"}, id="with-client-id-only"),
            pytest.param(
                {"identity_federation_client_id": "fed-client"},
                id="with-federation-client-id",
            ),
        ],
    )
    def test_provider_takes_precedence_and_routes_to_external(self, extra_options):
        chain = _thrift_chain(lambda: {"Authorization": "Bearer prov#1"})
        opts = dict(extra_options, credentials_provider=object())

        kwargs = kernel_auth_kwargs(chain, opts)

        # Federation runs in the connector's chain, so nothing else is
        # forwarded (no PAT snapshot, no kernel-side federation client id).
        assert set(kwargs) == {"auth_type", "header_provider"}
        assert kwargs["auth_type"] == "external"
        assert kwargs["header_provider"]() == {"Authorization": "Bearer prov#1"}

    _AZURE_SP = {
        "auth_type": "azure-sp-m2m",
        "azure_client_id": "azure-sp",
        "azure_client_secret": "azure-secret",
    }

    @pytest.mark.parametrize(
        "extra_options",
        [
            pytest.param({"oauth_client_secret": "s"}, id="with-secret"),
            pytest.param({"oauth_jwt_key_file": "/tmp/key.pem"}, id="with-jwt"),
            pytest.param(
                dict(_AZURE_SP, oauth_client_secret="s"), id="azure-sp-with-secret"
            ),
            pytest.param(
                dict(_AZURE_SP, oauth_jwt_key_file="/tmp/key.pem"),
                id="azure-sp-with-jwt",
            ),
        ],
    )
    def test_provider_with_kernel_m2m_kwargs_fails_loudly(self, extra_options):
        # A provider is never silently dropped for another principal: paired
        # with kernel-managed M2M kwargs it is rejected before any flow (the
        # Azure SP one included) is chosen.
        opts = dict(extra_options, credentials_provider=object())
        with pytest.raises(NotSupportedError, match="credentials_provider"):
            kernel_auth_kwargs(_thrift_chain(lambda: {}), opts)

    @pytest.mark.parametrize(
        "factory_headers, expected, factory_calls",
        [
            # Thrift parity: with Authorization present the federation wrapper
            # forwards only Authorization and caches it (1 factory call).
            pytest.param(
                {"Authorization": "Bearer prov#1", "X-Ddf-Probe": "1"},
                {"Authorization": "Bearer prov#1"},
                1,
                id="auth-and-extra",
            ),
            # Without Authorization the headers pass through, uncached.
            pytest.param(
                {"X-Custom-Auth": "c#1"}, {"X-Custom-Auth": "c#1"}, 3, id="extra-only"
            ),
        ],
    )
    def test_header_provider_matches_thrift_chain(
        self, factory_headers, expected, factory_calls
    ):
        calls = []

        def factory():
            calls.append(1)
            return dict(factory_headers)

        header_provider = kernel_auth_kwargs(
            _thrift_chain(factory), {"credentials_provider": object()}
        )["header_provider"]

        assert [header_provider() for _ in range(3)] == [expected] * 3
        assert len(calls) == factory_calls

    def test_header_factory_error_propagates(self):
        def factory():
            raise RuntimeError("ddf header factory failure")

        header_provider = kernel_auth_kwargs(
            _thrift_chain(factory), {"credentials_provider": object()}
        )["header_provider"]

        with pytest.raises(RuntimeError, match="ddf header factory failure"):
            header_provider()

    def test_header_provider_calls_are_serialized(self):
        # Event-driven (per review): nothing here depends on thread
        # scheduling. The first call blocks inside add_headers until
        # released, so the second call provably cannot enter add_headers
        # while the first is still in it — the test fails deterministically
        # if the serialization lock is removed.
        import threading

        first_entered = threading.Event()
        release = threading.Event()
        second_entered = threading.Event()
        calls = []

        class _BlockingProvider(AuthProvider):
            def add_headers(self, request_headers):
                if not calls:
                    calls.append(1)
                    first_entered.set()
                    release.wait(5)
                else:
                    second_entered.set()
                request_headers["Authorization"] = "Bearer prov#1"

        header_provider = kernel_auth_kwargs(
            _BlockingProvider(), {"credentials_provider": object()}
        )["header_provider"]

        t1 = threading.Thread(target=header_provider)
        t1.start()
        assert first_entered.wait(5)
        t2 = threading.Thread(target=header_provider)
        t2.start()
        # While the first call is blocked inside add_headers, the second
        # call must still be held by the lock.
        assert not second_entered.wait(0.3)
        release.set()
        t1.join(5)
        t2.join(5)
        assert not t1.is_alive()
        assert not t2.is_alive()
        assert second_entered.is_set()

    def test_provider_without_built_auth_provider_raises(self):
        with pytest.raises(ProgrammingError, match="credentials_provider"):
            kernel_auth_kwargs(None, {"credentials_provider": object()})


class TestKernelScopesNormalization:
    def test_unknown_scope_type_raises(self):
        # A non-str/list/tuple oauth_scopes is a caller error; fail loudly
        # rather than silently dropping to default scopes.
        with pytest.raises(ProgrammingError, match="oauth_scopes must be"):
            kernel_auth_kwargs(
                _FakeOAuthProvider(),
                {
                    "oauth_client_id": "id",
                    "oauth_client_secret": "sec",
                    "oauth_scopes": 123,
                },
            )


class _RecordingPersistence(OAuthPersistence):
    """Holds one token and records every hostname it is asked for."""

    def __init__(self, token=None):
        self.token = token
        self.reads = []
        self.persisted = []

    def read(self, hostname):
        self.reads.append(hostname)
        return self.token

    def persist(self, hostname, oauth_token):
        self.persisted.append((hostname, oauth_token))
        self.token = oauth_token


class TestKernelTokenStoreForwarding:
    """``experimental_oauth_persistence`` on the kernel's U2M branch becomes the
    kernel ``token_store``. Other auth types ignore it, as Thrift does."""

    @pytest.mark.parametrize("auth_type", ["databricks-oauth", "azure-oauth"])
    def test_u2m_forwards_persistence_as_token_store(self, auth_type):
        persistence = OAuthPersistenceCache()
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "auth_type": auth_type,
                "experimental_oauth_persistence": persistence,
                "oauth_persistence_hostname": "https://dbc.example.com/",
            },
        )
        store = kwargs.pop("token_store")
        assert isinstance(store, _KernelTokenStore)
        assert store._persistence is persistence
        assert store._hostname == "https://dbc.example.com/"
        assert kwargs["auth_type"] == "oauth-u2m"

    def test_u2m_without_persistence_has_no_token_store(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(), {"auth_type": "databricks-oauth"}
        )
        assert "token_store" not in kwargs

    def test_m2m_ignores_persistence_as_on_thrift(self):
        kwargs = kernel_auth_kwargs(
            _FakeOAuthProvider(),
            {
                "oauth_client_id": "id",
                "oauth_client_secret": "sec",
                "experimental_oauth_persistence": OAuthPersistenceCache(),
            },
        )
        assert kwargs["auth_type"] == "oauth-m2m"
        assert "token_store" not in kwargs


class TestKernelTokenStoreAdapter:
    """The adapter maps the kernel's token JSON onto ``OAuthPersistence``. Only
    the access and refresh tokens are stored, under the connector's hostname key
    (the same key Thrift uses), never the kernel's host argument."""

    HOST = "dbc-12345.cloud.databricks.com"
    KEY = "https://dbc-12345.cloud.databricks.com/"

    def _store(self, persistence):
        return _KernelTokenStore(persistence, self.KEY)

    def test_load_returns_access_and_refresh_tokens_as_kernel_json(self):
        store = self._store(_RecordingPersistence(OAuthToken("access", "refresh")))
        loaded = store.load(f"https://{self.HOST}", "client", ["sql"])
        assert json.loads(loaded) == {
            "access_token": "access",
            "refresh_token": "refresh",
        }

    def test_load_miss_returns_none(self):
        store = self._store(_RecordingPersistence())
        assert store.load(f"https://{self.HOST}", "client", ["sql"]) is None

    def test_load_sends_null_when_there_is_no_refresh_token(self):
        store = self._store(_RecordingPersistence(OAuthToken("access", None)))
        loaded = json.loads(store.load(f"https://{self.HOST}", "client", ["sql"]))
        assert loaded == {"access_token": "access", "refresh_token": None}

    def test_save_persists_only_access_and_refresh_tokens(self):
        persistence = _RecordingPersistence()
        store = self._store(persistence)
        # The kernel's full token: the extra fields must not reach the store.
        kernel_token = {
            "access_token": "access",
            "token_type": "Bearer",
            "refresh_token": "refresh",
            "expires_at": "2026-12-21T12:00:00Z",
            "scopes": ["sql", "offline_access"],
            "stale_threshold_seconds": 600,
        }
        store.save(f"https://{self.HOST}", "client", ["sql"], json.dumps(kernel_token))

        hostname, token = persistence.persisted[0]
        assert hostname == self.KEY
        assert isinstance(token, OAuthToken)
        assert (token.access_token, token.refresh_token) == ("access", "refresh")

    def test_save_then_load_round_trips_the_tokens(self):
        store = self._store(OAuthPersistenceCache())
        store.save(
            f"https://{self.HOST}",
            "client",
            ["sql"],
            json.dumps({"access_token": "a", "refresh_token": "r"}),
        )
        loaded = json.loads(store.load(f"https://{self.HOST}", "client", ["sql"]))
        assert loaded == {"access_token": "a", "refresh_token": "r"}

    @pytest.mark.parametrize(
        "kernel_host",
        [
            f"https://{HOST}",
            f"https://{HOST}:8443",  # _port
            "https://other.example.com",  # _connection_uri to another host
            "http://127.0.0.1:1234",
        ],
    )
    def test_kernel_host_argument_is_ignored(self, kernel_host):
        persistence = _RecordingPersistence(OAuthToken("a", "r"))
        store = self._store(persistence)
        store.load(kernel_host, "client", ["sql"])
        store.save(kernel_host, "client", ["sql"], json.dumps({"access_token": "a"}))
        assert persistence.reads == [self.KEY]
        assert [hostname for hostname, _ in persistence.persisted] == [self.KEY]

    def test_token_persisted_by_thrift_is_loaded_by_the_kernel(self):
        from databricks.sql.auth.auth import normalize_host_name

        cache = OAuthPersistenceCache()
        cache.persist(normalize_host_name(self.HOST), OAuthToken("a", "r"))
        loaded = json.loads(
            self._store(cache).load(f"https://{self.HOST}", "client", ["sql"])
        )
        assert loaded == {"access_token": "a", "refresh_token": "r"}
