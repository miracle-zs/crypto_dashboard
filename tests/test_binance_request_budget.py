import pytest
import requests

from app.binance_client import BinanceFuturesRestClient
from app.services import market_snapshot_service
from app.core.binance_request_budget import RollingWeightLimiter, WeightedRequestSession


def test_binance_request_weight_uses_binance_endpoint_rules():
    weight = getattr(market_snapshot_service, "binance_request_weight", None)

    assert callable(weight), "market snapshots must share one endpoint-weight function"
    assert weight("/fapi/v1/klines", {"limit": 99}) == 1
    assert weight("/fapi/v1/klines", {"limit": 100}) == 2
    assert weight("/fapi/v1/klines", {"limit": 365}) == 2
    assert weight("/fapi/v1/klines", {"limit": 500}) == 5
    assert weight("/fapi/v1/klines", {"limit": 1000}) == 5
    assert weight("/fapi/v1/klines", {"limit": 1001}) == 10
    assert weight("/fapi/v1/ticker/24hr") == 40
    assert weight("/fapi/v1/ticker/24hr", {"symbol": "BTCUSDT"}) == 1
    assert weight("/fapi/v1/income") == 30
    assert weight("/fapi/v1/allOrders", {"symbol": "BTCUSDT"}) == 5
    assert weight("/fapi/v1/userTrades", {"symbol": "BTCUSDT"}) == 5


def test_task_budget_sums_every_request_actually_emitted():
    total = getattr(market_snapshot_service, "calculate_request_weight", None)

    assert callable(total), "task budgets must be calculated from the complete request list"
    requests = [
        ("/fapi/v1/ticker/24hr", None),
        ("/fapi/v1/klines", {"symbol": "BTCUSDT", "limit": 2}),
        ("/fapi/v1/klines", {"symbol": "BTCUSDT", "limit": 7}),
        ("/fapi/v1/klines", {"symbol": "BTCUSDT", "limit": 24}),
        ("/fapi/v1/klines", {"symbol": "ETHUSDT", "limit": 365}),
    ]

    assert total(requests) == 45


def test_365d_backfill_budget_is_not_underestimated_for_527_symbols():
    requests = [("/fapi/v1/exchangeInfo", None)] + [
        ("/fapi/v1/klines", {"symbol": f"S{index}USDT", "limit": 365})
        for index in range(527)
    ]

    assert market_snapshot_service.calculate_request_weight(requests) == 1055


def test_rolling_limiter_never_uses_natural_minute_boundaries():
    class FakeClock:
        now = 59.9

        def monotonic(self):
            return self.now

        def sleep(self, seconds):
            self.now += seconds

    clock = FakeClock()
    limiter = RollingWeightLimiter(
        5,
        window_seconds=60,
        clock=clock.monotonic,
        sleeper=clock.sleep,
    )

    limiter.acquire(3)
    limiter.acquire(2)
    waited = limiter.acquire(1)

    assert waited == pytest.approx(60.0)
    assert clock.now == pytest.approx(119.9)
    assert limiter.usage() == 1


def test_weighted_session_counts_the_calls_the_client_actually_receives():
    class FakeClient:
        def __init__(self):
            self.calls = []

        def public_get(self, path, params=None):
            self.calls.append((path, params))
            return []

    client = FakeClient()
    session = WeightedRequestSession(client)
    session.public_get("/fapi/v1/klines", {"symbol": "BTCUSDT", "limit": 365})
    session.public_get("/fapi/v1/klines", {"symbol": "BTCUSDT", "limit": 2})
    session.public_get("/fapi/v1/ticker/24hr")

    assert session.requests == client.calls
    assert session.total_weight == 43


def test_429_activates_cooldown_and_is_never_retried(monkeypatch):
    calls = []

    class FakeResponse:
        status_code = 429
        text = '{"code": -1003, "msg": "too many requests"}'

        def raise_for_status(self):
            raise requests.exceptions.HTTPError("429", response=self)

        def json(self):
            return {"code": -1003, "msg": "too many requests"}

    BinanceFuturesRestClient._cooldown_until_ms = 0
    client = BinanceFuturesRestClient(min_request_interval=0)
    monkeypatch.setattr(
        client._session,
        "request",
        lambda **kwargs: calls.append(kwargs) or FakeResponse(),
    )

    try:
        assert client.public_get("/fapi/v1/klines", {"symbol": "BTCUSDT", "limit": 365}) is None
        assert len(calls) == 1
        assert client.is_global_cooldown_active() is True
    finally:
        BinanceFuturesRestClient._cooldown_until_ms = 0


def test_legacy_full_sync_budget_cannot_override_200_hard_cap(monkeypatch):
    from app.jobs.sync_trades_job import _configure_full_sync_request_budget

    configured = []
    monkeypatch.setenv("FULL_SYNC_REQUEST_BUDGET_ENABLED", "1")
    monkeypatch.setenv("FULL_SYNC_REQUEST_BUDGET_PER_MINUTE", "900")
    monkeypatch.setattr(
        BinanceFuturesRestClient,
        "configure_global_request_budget",
        lambda **kwargs: configured.append(kwargs),
    )

    assert _configure_full_sync_request_budget(200) is True
    assert configured == [{"enabled": True, "per_minute": 200}]


def test_full_sync_uses_scoped_limiter_without_mutating_global_budget(monkeypatch):
    import pandas as pd
    from app.jobs.sync_trades_job import run_sync_trades_data_impl
    from app.trade_processor import TradeDataProcessor

    prev_enabled = BinanceFuturesRestClient._request_budget_enabled
    prev_per_minute = BinanceFuturesRestClient._request_budget_per_minute
    prev_limiter = BinanceFuturesRestClient._request_budget_limiter

    BinanceFuturesRestClient.configure_global_request_budget(enabled=True, per_minute=250)
    reconfigured = []
    monkeypatch.setattr(
        BinanceFuturesRestClient,
        "configure_global_request_budget",
        classmethod(lambda cls, **kwargs: reconfigured.append(kwargs)),
    )
    monkeypatch.setenv("FULL_SYNC_REQUEST_BUDGET_ENABLED", "1")
    monkeypatch.setenv("FULL_SYNC_REQUEST_BUDGET_PER_MINUTE", "900")

    observed = {}

    class _SyncRepo:
        def update_sync_status(self, **kwargs):
            return None

        def get_last_entry_time(self):
            return None

        def get_statistics(self):
            return {
                "total_trades": 0,
                "unique_symbols": 0,
                "earliest_trade": None,
                "latest_trade": None,
            }

        def log_sync_run(self, **kwargs):
            return None

    class _Scheduler:
        def __init__(self, processor):
            self.processor = processor
            self.sync_repo = _SyncRepo()
            self.historical_task_weight_budget_per_60s = 200
            self.background_weight_budget_per_60s = 250

        def _is_leaderboard_guard_window(self):
            return False

        def _is_api_cooldown_active(self, source=""):
            return False

        def _try_enter_api_job_slot(self, source="", category=None):
            return True

        def _release_api_job_slot(self):
            return None

        def _resolve_sync_window(self, **kwargs):
            return 1000, 2000, True

        def _fetch_and_analyze_closed_trades(self, **kwargs):
            worker = self.processor._create_worker_client()
            observed["processor_limiter"] = self.processor._task_weight_limiter
            observed["client_limiter"] = self.processor.client._task_limiter
            observed["worker_limiter"] = worker._task_limiter
            observed["global_per_minute"] = BinanceFuturesRestClient._request_budget_per_minute
            return pd.DataFrame(), [], [], 0, 0.0, 0.0, {}, None

        def _persist_closed_trades_and_watermarks(self, **kwargs):
            return 0.0, 0

        def check_long_held_positions(self):
            return None

    try:
        processor = TradeDataProcessor("test-key", "test-secret")
        scheduler = _Scheduler(processor)
        result = run_sync_trades_data_impl(scheduler, force_full=True)

        assert result is True
        assert reconfigured == []
        assert observed["global_per_minute"] == 250
        assert observed["processor_limiter"] is not None
        assert observed["processor_limiter"].max_weight == 200
        assert observed["client_limiter"] is observed["processor_limiter"]
        assert observed["worker_limiter"] is observed["processor_limiter"]
        assert processor._task_weight_limiter is None
        assert processor.client._task_limiter is None
    finally:
        BinanceFuturesRestClient._request_budget_enabled = prev_enabled
        BinanceFuturesRestClient._request_budget_per_minute = prev_per_minute
        BinanceFuturesRestClient._request_budget_limiter = prev_limiter


def test_client_throttle_acquires_both_global_and_task_limiters(monkeypatch):
    class _SpyLimiter:
        def __init__(self):
            self.acquired = []

        def acquire(self, weight: int):
            self.acquired.append(weight)

    prev_enabled = BinanceFuturesRestClient._request_budget_enabled
    prev_per_minute = BinanceFuturesRestClient._request_budget_per_minute
    prev_limiter = BinanceFuturesRestClient._request_budget_limiter
    global_spy = _SpyLimiter()
    task_spy = _SpyLimiter()

    try:
        BinanceFuturesRestClient._request_budget_enabled = True
        BinanceFuturesRestClient._request_budget_per_minute = 250
        BinanceFuturesRestClient._request_budget_limiter = global_spy

        historical_client = BinanceFuturesRestClient("k", "s", min_request_interval=0.0, task_limiter=task_spy)
        light_client = BinanceFuturesRestClient("k", "s", min_request_interval=0.0)

        historical_client._throttle("/fapi/v1/userTrades")
        light_client._throttle("/fapi/v3/positionRisk")

        assert global_spy.acquired == [5, 5]
        assert task_spy.acquired == [5]
    finally:
        BinanceFuturesRestClient._request_budget_enabled = prev_enabled
        BinanceFuturesRestClient._request_budget_per_minute = prev_per_minute
        BinanceFuturesRestClient._request_budget_limiter = prev_limiter
