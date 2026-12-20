import pytest
import importlib.util
from pathlib import Path


_MODULE_PATH = Path(__file__).resolve().parents[1] / "app" / "services" / "trade_api_gateway.py"
_SPEC = importlib.util.spec_from_file_location("trade_api_gateway_under_test", _MODULE_PATH)
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
fetch_all_orders = _MODULE.fetch_all_orders
fetch_income_history = _MODULE.fetch_income_history


class _WindowedOrdersClient:
    def __init__(self, old_window_end, new_order):
        self.old_window_end = old_window_end
        self.new_order = new_order
        self.calls = []

    def signed_get(self, endpoint, params=None):
        assert endpoint == "/fapi/v1/allOrders"
        params = params or {}
        self.calls.append(dict(params))
        if params["endTime"] <= self.old_window_end:
            return None
        return [self.new_order]


def test_fetch_all_orders_stops_on_failed_historical_window():
    seven_days_ms = 7 * 24 * 60 * 60 * 1000
    first_start = 1000
    first_end = first_start + seven_days_ms - 1
    second_start = first_end + 1
    second_end = second_start + 1000
    order = {"orderId": 42, "updateTime": second_start + 10}
    client = _WindowedOrdersClient(old_window_end=first_end, new_order=order)

    with pytest.raises(RuntimeError, match="allOrders request failed for HEIUSDT"):
        fetch_all_orders(
            client=client,
            symbol="HEIUSDT",
            start_time=first_start,
            end_time=second_end,
            fail_on_error=True,
        )

    assert client.calls[0]["startTime"] == first_start
    assert len(client.calls) == 1


def test_fetch_all_orders_still_raises_when_every_window_fails():
    client = _WindowedOrdersClient(old_window_end=10_000_000_000, new_order={"orderId": 42})

    with pytest.raises(RuntimeError, match="allOrders request failed for HEIUSDT"):
        fetch_all_orders(
            client=client,
            symbol="HEIUSDT",
            start_time=1000,
            end_time=2000,
            fail_on_error=True,
        )


def test_fetch_income_history_raises_when_requested():
    class FailingClient:
        def signed_get(self, endpoint, params=None):
            return None

    with pytest.raises(RuntimeError, match="income request failed"):
        fetch_income_history(
            client=FailingClient(),
            since=1000,
            until=2000,
            fail_on_error=True,
        )


def test_fetch_user_trades_deduplicates_trade_ids_with_overlap():
    fetch_user_trades = getattr(_MODULE, "fetch_user_trades", None)
    assert callable(fetch_user_trades)

    class FakeClient:
        def __init__(self):
            self.calls = []

        def signed_get(self, endpoint, params=None):
            self.calls.append((endpoint, dict(params or {})))
            return [
                {"id": 7, "time": 1500, "orderId": 70},
                {"id": 7, "time": 1500, "orderId": 70},
                {"id": 8, "time": 1600, "orderId": 80},
            ]

    client = FakeClient()
    rows = fetch_user_trades(
        client=client,
        symbol="BTCUSDT",
        start_time=1000,
        end_time=2000,
        limit=1000,
        fail_on_error=True,
    )

    assert [row["id"] for row in rows] == [7, 8]
    assert client.calls == [
        (
            "/fapi/v1/userTrades",
            {
                "symbol": "BTCUSDT",
                "limit": 1000,
                "startTime": 1000,
                "endTime": 2000,
            },
        )
    ]


def test_all_orders_paginates_same_timestamp_with_order_id():
    class FakeClient:
        def __init__(self):
            self.calls = []

        def signed_get(self, endpoint, params=None):
            params = dict(params or {})
            self.calls.append(params)
            if "orderId" not in params:
                return [
                    {"orderId": 1, "updateTime": 1500},
                    {"orderId": 2, "updateTime": 1500},
                ]
            return [{"orderId": 3, "updateTime": 1500}]

    client = FakeClient()
    rows = fetch_all_orders(
        client=client,
        symbol="BTCUSDT",
        start_time=1000,
        end_time=2000,
        limit=2,
        fail_on_error=True,
    )

    assert [row["orderId"] for row in rows] == [1, 2, 3]
    assert client.calls[1]["orderId"] == 3


def test_user_trades_paginates_with_from_id_without_time_params():
    fetch_user_trades = _MODULE.fetch_user_trades

    class FakeClient:
        def __init__(self):
            self.calls = []

        def signed_get(self, endpoint, params=None):
            params = dict(params or {})
            self.calls.append(params)
            if "fromId" not in params:
                return [{"id": 1, "time": 1500}, {"id": 2, "time": 1500}]
            return [{"id": 3, "time": 1600}]

    client = FakeClient()
    rows = fetch_user_trades(
        client=client,
        symbol="BTCUSDT",
        start_time=1000,
        end_time=2000,
        limit=2,
        fail_on_error=True,
    )

    assert [row["id"] for row in rows] == [1, 2, 3]
    assert client.calls[1] == {"symbol": "BTCUSDT", "limit": 2, "fromId": 3}


def test_fetch_income_history_uses_page_param_when_same_ms_exceeds_limit(monkeypatch):
    monkeypatch.setattr(_MODULE.time, "sleep", lambda *_: None)

    class FakeClient:
        def __init__(self):
            self.calls = []

        def signed_get(self, endpoint, params=None):
            params = dict(params or {})
            self.calls.append(params)
            page = params.get("page", 1)
            if page == 1:
                return [{"incomeType": "COMMISSION", "tranId": i, "time": 1500} for i in range(1, 1001)]
            return [{"incomeType": "COMMISSION", "tranId": 1001, "time": 1500}]

    client = FakeClient()
    rows = fetch_income_history(client=client, since=1000, until=2000, fail_on_error=True)

    assert len(rows) == 1001
    assert "page" not in client.calls[0]
    assert client.calls[-1]["page"] == 2


def test_fetch_transfer_income_records_converts_non_usdt_with_kline_and_asset_index():
    fetch_transfer_income_records = _MODULE.fetch_transfer_income_records

    class FakeClient:
        def __init__(self):
            self.public_calls = []

        def signed_get(self, endpoint, params=None):
            assert endpoint == "/fapi/v1/income"
            return [
                {
                    "incomeType": "TRANSFER",
                    "income": "0.11091675",
                    "asset": "BNB",
                    "time": 1797734514001,
                    "tranId": 445215864897,
                    "info": "TRANSFER",
                },
                {
                    "incomeType": "TRANSFER",
                    "income": "-0.10000000",
                    "asset": "BNB",
                    "time": 1797734519000,
                    "tranId": 445215864898,
                    "info": "TRANSFER",
                },
                {
                    "incomeType": "TRANSFER",
                    "income": "500.0",
                    "asset": "USDT",
                    "time": 1797734520000,
                    "tranId": 445215864899,
                    "info": "TRANSFER",
                },
            ]

        def public_get(self, endpoint, params=None):
            self.public_calls.append((endpoint, dict(params or {})))
            if endpoint == "/fapi/v1/klines":
                assert params["symbol"] == "BNBUSDT"
                assert params["startTime"] == (1797734514001 // 60_000) * 60_000
                return [[params["startTime"], "450.66", "450.70", "450.17", "450.18"]]
            if endpoint == "/fapi/v1/assetIndex":
                return [
                    {
                        "symbol": "BNBUSD",
                        "bidBuffer": "0.05000000",
                        "askBuffer": "0.05000000",
                    }
                ]
            raise AssertionError(f"Unexpected public_get: {endpoint}")

    client = FakeClient()
    rows = fetch_transfer_income_records(
        client=client,
        start_time=1797734500000,
        end_time=1797734600000,
    )

    assert len(rows) == 3
    assert rows[0]["asset"] == "BNB"
    assert rows[0]["amount"] == pytest.approx(0.11091675 * 450.18 * 0.95)
    assert "raw=0.110917 BNB" in rows[0]["description"]
    assert rows[1]["asset"] == "BNB"
    assert rows[1]["amount"] == pytest.approx(-0.1 * 450.18 * 1.05)
    assert rows[2]["asset"] == "USDT"
    assert rows[2]["amount"] == 500.0
    # Same minute BNB kline and assetIndex are cached across records in one batch
    assert [c[0] for c in client.public_calls] == ["/fapi/v1/klines", "/fapi/v1/assetIndex"]


def test_fetch_transfer_income_records_falls_back_to_ticker_and_raises_when_missing():
    fetch_transfer_income_records = _MODULE.fetch_transfer_income_records

    class TickerFallbackClient:
        def signed_get(self, endpoint, params=None):
            return [
                {
                    "incomeType": "TRANSFER",
                    "income": "0.1",
                    "asset": "BNB",
                    "time": 1797734514001,
                    "tranId": 1,
                }
            ]

        def public_get(self, endpoint, params=None):
            if endpoint == "/fapi/v1/klines":
                return []
            if endpoint == "/fapi/v1/ticker/price":
                return {"symbol": "BNBUSDT", "price": "450.0"}
            if endpoint == "/fapi/v1/assetIndex":
                return []
            raise AssertionError(endpoint)

    rows = fetch_transfer_income_records(
        client=TickerFallbackClient(),
        start_time=1797734500000,
        end_time=1797734600000,
    )
    assert rows[0]["amount"] == pytest.approx(45.0)

    class MissingPriceClient(TickerFallbackClient):
        def public_get(self, endpoint, params=None):
            return [] if endpoint == "/fapi/v1/klines" else None

    with pytest.raises(RuntimeError, match="Unable to fetch USDT price for transfer asset BNB"):
        fetch_transfer_income_records(
            client=MissingPriceClient(),
            start_time=1797734500000,
            end_time=1797734600000,
        )


def test_fetch_transfer_income_records_converts_usdc_via_asset_index():
    fetch_transfer_income_records = _MODULE.fetch_transfer_income_records

    class UsdcClient:
        def signed_get(self, endpoint, params=None):
            return [
                {
                    "incomeType": "TRANSFER",
                    "income": "100.0",
                    "asset": "USDC",
                    "time": 1797734514001,
                    "tranId": 99,
                    "info": "TRANSFER",
                }
            ]

        def public_get(self, endpoint, params=None):
            assert endpoint == "/fapi/v1/assetIndex"
            return [
                {
                    "symbol": "USDCUSD",
                    "index": "0.9999",
                    "bidBuffer": "0.0001",
                    "askBuffer": "0.0001",
                }
            ]

    rows = fetch_transfer_income_records(
        client=UsdcClient(),
        start_time=1797734500000,
        end_time=1797734600000,
    )
    assert rows[0]["asset"] == "USDC"
    assert rows[0]["amount"] == pytest.approx(100.0 * 0.9999 * 0.9999)


def test_fetch_all_symbols_includes_usdc_perpetuals():
    fetch_all_symbols = _MODULE.fetch_all_symbols
    info = {
        "symbols": [
            {"symbol": "BTCUSDT", "contractType": "PERPETUAL", "quoteAsset": "USDT"},
            {"symbol": "BTCUSDC", "contractType": "PERPETUAL", "quoteAsset": "USDC"},
            {"symbol": "BTCUSD_PERP", "contractType": "PERPETUAL", "quoteAsset": "USD"},
            {"symbol": "BTCUSDT_261225", "contractType": "CURRENT_QUARTER", "quoteAsset": "USDT"},
        ]
    }
    assert fetch_all_symbols(client=None, exchange_info=info) == ["BTCUSDT", "BTCUSDC"]
