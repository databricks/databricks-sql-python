from unittest.mock import MagicMock, patch

import pytest

from databricks.sql.common.feature_flag import FeatureFlagsContextFactory


@pytest.mark.parametrize("warm_cache", [False, True])
@pytest.mark.parametrize("failure", ["status", "exception", "malformed"])
def test_refresh_failure_is_throttled_and_recovers(warm_cache, failure):
    host = "refresh-retry.example"
    http = MagicMock()
    auth = MagicMock()
    good_response = MagicMock(
        status=200, data=b'{"flags":[{"name":"limit","value":"42"}],"ttl_seconds":60}'
    )
    recovered_response = MagicMock(
        status=200, data=b'{"flags":[{"name":"limit","value":"43"}],"ttl_seconds":60}'
    )
    now = [1000.0]
    try:
        with patch(
            "databricks.sql.common.feature_flag.time.monotonic",
            side_effect=lambda: now[0],
        ):
            ctx = FeatureFlagsContextFactory.get_instance(host, http, auth, "test")
            if warm_cache:
                http.request.return_value = good_response
                assert ctx.get_int32("limit") == 42
                now[0] += 51
            if failure == "status":
                http.request.return_value = MagicMock(status=503)
            elif failure == "exception":
                http.request.side_effect = OSError("offline")
            else:
                http.request.return_value = MagicMock(status=200, data=b"not JSON")

            expected = 42 if warm_cache else None

            def read(context):
                value = context.get_int32("limit")
                pending = context._state.refresh
                if pending is not None:
                    pending.result(timeout=5)
                return value

            assert read(ctx) == expected
            before = http.request.call_count
            # A second connection shares the same workspace cache and cooldown.
            other = FeatureFlagsContextFactory.get_instance(host, http, auth, "test")
            for _ in range(100):
                assert read(other) == expected
            assert http.request.call_count == before

            # Check the boundary immediately before and at the retry deadline.
            now[0] += 29
            assert read(ctx) == expected
            assert http.request.call_count == before
            now[0] += 1
            http.request.side_effect = None
            http.request.return_value = recovered_response
            assert read(ctx) == expected
            assert http.request.call_count == before + 1
            assert read(other) == 43
            assert http.request.call_count == before + 1
    finally:
        FeatureFlagsContextFactory.remove_instance(host)


def test_cold_failure_retries_even_with_low_monotonic_clock():
    host = "cold-retry.example"
    http = MagicMock()
    auth = MagicMock()
    http.request.return_value = MagicMock(status=503)
    now = [5.0]
    try:
        with patch(
            "databricks.sql.common.feature_flag.time.monotonic",
            side_effect=lambda: now[0],
        ):
            ctx = FeatureFlagsContextFactory.get_instance(host, http, auth, "test")
            assert ctx.get_bool("enabled") is False
            now[0] += 30
            http.request.return_value = MagicMock(
                status=200, data=b'{"flags":[{"name":"enabled","value":"true"}]}'
            )
            ctx.get_bool("enabled")
            assert ctx._state.refresh is not None
            ctx._state.refresh.result(timeout=5)
            assert ctx.get_bool("enabled") is True
            assert http.request.call_count == 2
    finally:
        FeatureFlagsContextFactory.remove_instance(host)


def test_success_retains_normal_proactive_refresh_schedule():
    host = "normal-refresh.example"
    http = MagicMock()
    http.request.return_value = MagicMock(
        status=200, data=b'{"flags":[],"ttl_seconds":60}'
    )
    now = [1000.0]
    try:
        with patch(
            "databricks.sql.common.feature_flag.time.monotonic",
            side_effect=lambda: now[0],
        ):
            ctx = FeatureFlagsContextFactory.get_instance(
                host, http, MagicMock(), "test"
            )
            assert ctx.get_bool("enabled") is False
            now[0] += 50
            assert ctx.get_bool("enabled") is False
            assert http.request.call_count == 1
            now[0] += 1
            ctx.get_bool("enabled")
            ctx._state.refresh.result(timeout=5)
            assert http.request.call_count == 2
    finally:
        FeatureFlagsContextFactory.remove_instance(host)
