from app.core.trade_matching import is_liquidation_order, match_orders_to_positions


def test_match_orders_to_positions_presorted_matches_default():
    orders = [
        {
            "orderId": 2,
            "side": "SELL",
            "positionSide": "LONG",
            "executedQty": "1",
            "avgPrice": "110",
            "updateTime": 2000,
        },
        {
            "orderId": 1,
            "side": "BUY",
            "positionSide": "LONG",
            "executedQty": "1",
            "avgPrice": "100",
            "updateTime": 1000,
        },
    ]
    fees_map = {1000: -1.0}

    default_result = match_orders_to_positions(orders, "BTCUSDT", fees_map=fees_map)
    sorted_orders = sorted(orders, key=lambda x: x["updateTime"])
    presorted_result = match_orders_to_positions(sorted_orders, "BTCUSDT", fees_map=fees_map, presorted=True)

    assert default_result == presorted_result
    assert len(default_result) == 1
    assert default_result[0]["symbol"] == "BTCUSDT"


def test_match_orders_marks_liquidation_exit():
    orders = [
        {
            "orderId": 1,
            "side": "SELL",
            "positionSide": "SHORT",
            "executedQty": "10",
            "avgPrice": "1.0",
            "updateTime": 1000,
            "clientOrderId": "manual-entry",
        },
        {
            "orderId": 2,
            "side": "BUY",
            "positionSide": "SHORT",
            "executedQty": "10",
            "avgPrice": "1.2",
            "updateTime": 2000,
            "clientOrderId": "autoclose-12345",
        },
    ]

    result = match_orders_to_positions(orders, "TESTUSDT", fees_map={}, presorted=True)

    assert len(result) == 1
    assert result[0]["is_liquidation"] is True


def test_is_liquidation_order_by_client_order_id():
    assert is_liquidation_order({"clientOrderId": "autoclose-abc"}) is True
    assert is_liquidation_order({"clientOrderId": "adl_autoclose_x"}) is True
    assert is_liquidation_order({"clientOrderId": "manual-entry"}) is False


def test_match_one_way_short_round_trip():
    orders = [
        {
            "orderId": 1,
            "side": "SELL",
            "positionSide": "BOTH",
            "executedQty": "2",
            "avgPrice": "100",
            "updateTime": 1000,
        },
        {
            "orderId": 2,
            "side": "BUY",
            "positionSide": "BOTH",
            "executedQty": "2",
            "avgPrice": "90",
            "updateTime": 2000,
        },
    ]

    result = match_orders_to_positions(orders, "BTCUSDT", presorted=True)

    assert len(result) == 1
    assert result[0]["side"] == "SHORT"
    assert result[0]["pnl_before_fees"] == 20


def test_fifo_partial_exit_retains_unmatched_quantity_in_both_modes():
    for mode in ("LONG", "BOTH"):
        orders = [
            {"orderId": i, "positionSide": mode, "side": side, "executedQty": qty,
             "avgPrice": price, "updateTime": i * 1000}
            for i, (side, qty, price) in enumerate(
                [("BUY", "1", "100"), ("BUY", "2", "110"), ("SELL", "1.5", "120")], 1
            )
        ]
        closed, remaining = match_orders_to_positions(orders, "BTCUSDT", return_open_lots=True)
        assert [(p["entry_order_id"], p["qty"]) for p in closed] == [(1, 1.0), (2, 0.5)]
        assert [(lot["order_id"], lot["remaining_qty"]) for lot in remaining] == [(2, 1.5)]


def test_maker_rebate_increases_net_pnl_in_both_conventions():
    # Income convention: fees_map negative=fee, positive=rebate
    orders = [
        {"orderId": 1, "side": "BUY", "positionSide": "LONG", "executedQty": "1", "avgPrice": "100", "updateTime": 1000},
        {"orderId": 2, "side": "SELL", "positionSide": "LONG", "executedQty": "1", "avgPrice": "110", "updateTime": 2000},
    ]
    res_income = match_orders_to_positions(orders, "BTCUSDT", fees_map={1: -0.5, 2: 0.2})
    assert res_income[0]["fees"] == -0.3
    assert res_income[0]["pnl"] == 9.7

    # Binance userTrades order-level commission convention: positive=fee, negative=rebate
    orders_comm = [
        {**orders[0], "commission": 0.5},
        {**orders[1], "commission": -0.2},
    ]
    res_comm = match_orders_to_positions(orders_comm, "BTCUSDT")
    assert res_comm[0]["fees"] == -0.3
    assert res_comm[0]["pnl"] == 9.7


def test_same_ms_orders_share_timestamp_fee_without_duplication():
    orders = [
        {"orderId": 1, "side": "BUY", "positionSide": "LONG", "executedQty": "1", "avgPrice": "100", "updateTime": 1000},
        {"orderId": 2, "side": "BUY", "positionSide": "LONG", "executedQty": "3", "avgPrice": "100", "updateTime": 1000},
        {"orderId": 3, "side": "SELL", "positionSide": "LONG", "executedQty": "4", "avgPrice": "110", "updateTime": 2000},
    ]
    res = match_orders_to_positions(orders, "BTCUSDT", fees_map={1000: -4.0})
    assert sum(p["fees"] for p in res) == -4.0
    assert [p["fees"] for p in res] == [-1.0, -3.0]


def test_mixed_explicit_and_residual_fees_allocate_without_dropping():
    orders = [
        {"orderId": 1, "side": "BUY", "positionSide": "LONG", "executedQty": "1", "avgPrice": "100", "updateTime": 1000},
        {"orderId": 2, "side": "SELL", "positionSide": "LONG", "executedQty": "1", "avgPrice": "110", "updateTime": 2000},
        {"orderId": 3, "side": "BUY", "positionSide": "LONG", "executedQty": "1", "avgPrice": "100", "updateTime": 3000},
        {"orderId": 4, "side": "SELL", "positionSide": "LONG", "executedQty": "1", "avgPrice": "105", "updateTime": 4000},
    ]
    # Only order 1 has an explicit fee; key 0 holds the residual fee pool for the unmatched position.
    res = match_orders_to_positions(orders, "BTCUSDT", fees_map={1: -0.5, 0: -1.5})
    assert res[0]["fees"] == -0.5
    assert res[1]["fees"] == -1.5
    assert sum(p["fees"] for p in res) == -2.0
