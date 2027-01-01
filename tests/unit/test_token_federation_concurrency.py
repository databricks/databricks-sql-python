import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from unittest.mock import Mock

import jwt
import pytest

from databricks.sql.auth.token_federation import Token, TokenFederationProvider


@pytest.mark.parametrize("expired_cache", [False, True], ids=["cold", "expired"])
def test_concurrent_requests_share_token_exchange(expired_cache):
    workers = 16
    barrier = threading.Barrier(workers)
    all_exchanges = threading.Event()
    release_exchange = threading.Event()
    count_lock = threading.Lock()
    exchange_count = 0
    external_count = 0
    external_token = jwt.encode(
        {
            "iss": "https://external.example",
            "exp": int((datetime.now() + timedelta(hours=1)).timestamp()),
        },
        "x" * 32,
        algorithm="HS256",
    )
    external_provider = Mock()
    http_client = Mock()

    def external_headers(headers):
        nonlocal external_count
        with count_lock:
            external_count += 1
        headers["Authorization"] = f"Bearer {external_token}"

    def exchange(*args, **kwargs):
        nonlocal exchange_count
        with count_lock:
            exchange_count += 1
            if exchange_count == workers:
                all_exchanges.set()
        assert release_exchange.wait(5), "test did not release token exchange"
        return Mock(data=json.dumps({"access_token": "exchanged-token"}).encode())

    external_provider.add_headers.side_effect = external_headers
    http_client.request.side_effect = exchange
    provider = TokenFederationProvider(
        "workspace.example", external_provider, http_client
    )
    if expired_cache:
        provider._cached_token = Token("expired-token")
        provider._cached_token.expiry_time = datetime.now() - timedelta(seconds=1)

    def authenticate(index):
        headers = {"X-Request-ID": str(index)}
        barrier.wait(timeout=5)
        provider.add_headers(headers)
        return headers

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(authenticate, i) for i in range(workers)]
        try:
            # Keep refresh in flight so competing callers overlap. A correctly
            # coalesced refresh will not signal all_exchanges.
            all_exchanges.wait(timeout=0.5)
        finally:
            release_exchange.set()
        results = [future.result(timeout=5) for future in futures]

    assert results == [
        {"X-Request-ID": str(i), "Authorization": "Bearer exchanged-token"}
        for i in range(workers)
    ]
    print(f"external provider calls={external_count}; token exchanges={exchange_count}")
    assert exchange_count == 1
    assert external_count == 1
    warm_headers = {}
    provider.add_headers(warm_headers)
    assert warm_headers["Authorization"] == "Bearer exchanged-token"
    assert exchange_count == 1


def test_external_provider_failure_does_not_block_next_request():
    external_provider = Mock()
    http_client = Mock()
    provider = TokenFederationProvider(
        "workspace.example", external_provider, http_client
    )
    external_provider.add_headers.side_effect = RuntimeError("temporary failure")
    with pytest.raises(RuntimeError, match="temporary failure"):
        provider.add_headers({})
    external_provider.add_headers.side_effect = lambda headers: headers.update(
        {"X-External": "passthrough"}
    )
    headers = {}
    provider.add_headers(headers)
    assert headers == {"X-External": "passthrough"}
    http_client.request.assert_not_called()
