import json
from unittest.mock import MagicMock

from app.user_stream import BinanceUserDataStream


def test_user_stream_account_update_with_positions_unrealized_pnl():
    """Verify that user_stream accounts for unrealized PnL from positions rather than mistaking cw for margin balance."""
    mock_db = MagicMock()
    stream = BinanceUserDataStream(api_key="test_key", db=mock_db)
    stream.trade_repo = MagicMock()

    # Payload with wallet balance 15000 and position with unrealized loss -500
    msg = json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1780000000000,
        "a": {
            "m": "ORDER",
            "B": [
                {"a": "USDT", "wb": "15000.00", "cw": "15000.00"}
            ],
            "P": [
                {"s": "BTCUSDT", "pa": "1.0", "up": "-500.00", "ma": "USDT"}
            ]
        }
    })

    stream._on_message(None, msg)

    # balance should be 15000 + (-500) = 14500, wallet_balance should be 15000
    stream.trade_repo.save_balance_history.assert_called_once_with(
        balance=14500.0, wallet_balance=15000.0
    )


def test_user_stream_preserves_prior_unrealized_pnl_when_positions_not_in_event():
    """When ACCOUNT_UPDATE has balance change only (e.g. deposit/fee), preserve known unrealized PnL."""
    mock_db = MagicMock()
    stream = BinanceUserDataStream(api_key="test_key", db=mock_db)
    stream.trade_repo = MagicMock()
    stream._last_unrealized_pnl = -300.0  # prior known unrealized PnL

    msg = json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1780000001000,
        "a": {
            "m": "DEPOSIT",
            "B": [
                {"a": "USDT", "wb": "16000.00", "cw": "16000.00"}
            ]
        }
    })

    stream._on_message(None, msg)

    # balance should be 16000 + (-300) = 15700
    stream.trade_repo.save_balance_history.assert_called_once_with(
        balance=15700.0, wallet_balance=16000.0
    )


def test_user_stream_retries_snapshot_on_account_update_after_open_failure():
    mock_db = MagicMock()
    mock_processor = MagicMock()
    mock_processor.get_real_positions.side_effect = [None, {"BTCUSDT": 1.0}]
    mock_processor._latest_position_risk = [
        {"symbol": "BTCUSDT", "positionAmt": "1.0", "positionSide": "BOTH", "unRealizedProfit": "50.0", "entryPrice": "50000.0"}
    ]

    stream = BinanceUserDataStream(api_key="test_key", db=mock_db, processor=mock_processor)
    stream.trade_repo = MagicMock()

    # Initial _on_open snapshot fails -> _position_cache_ready stays False
    stream._on_open(None)
    assert stream._position_cache_ready is False

    # Next ACCOUNT_UPDATE triggers retry (since _last_snapshot_retry_ts == 0) and recovers
    msg = json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1780000002000,
        "a": {
            "m": "ORDER",
            "B": [{"a": "USDT", "wb": "10000.00", "cw": "10000.00"}],
            "P": [{"s": "BTCUSDT", "pa": "1.0", "up": "80.00", "ma": "USDT"}],
        },
    })
    stream._on_message(None, msg)

    assert stream._position_cache_ready is True
    stream.trade_repo.save_balance_history.assert_called_once_with(
        balance=10080.0, wallet_balance=10000.0
    )


def test_user_stream_multi_asset_syncs_authoritative_rest_balance():
    mock_db = MagicMock()
    mock_processor = MagicMock()
    mock_processor.get_account_balance.return_value = {
        "margin_balance": 1784.21,
        "wallet_balance": 1654.75,
    }
    stream = BinanceUserDataStream(api_key="test_key", db=mock_db, processor=mock_processor)
    stream._position_cache_ready = True
    stream.trade_repo = MagicMock()

    # Non-USDT asset triggers multi-asset mode and authoritative REST balance sync
    msg_bnb = json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1797734514001,
        "a": {
            "m": "DEPOSIT",
            "B": [{"a": "BNB", "wb": "0.11091675", "cw": "0.11091675"}],
        },
    })
    stream._on_message(None, msg_bnb)

    mock_processor.get_account_balance.assert_called_once()
    stream.trade_repo.save_balance_history.assert_called_once_with(
        balance=1784.21, wallet_balance=1654.75
    )

    # Subsequent USDT-only incremental event stays in multi-asset REST mode
    msg_usdt_only = json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1797734515000,
        "a": {
            "m": "ORDER",
            "B": [{"a": "USDT", "wb": "1889.69", "cw": "1889.69"}],
        },
    })
    stream._on_message(None, msg_usdt_only)
    assert mock_processor.get_account_balance.call_count == 2


def test_user_stream_multi_asset_skips_write_without_rest_balance():
    mock_db = MagicMock()
    stream = BinanceUserDataStream(api_key="test_key", db=mock_db, processor=None)
    stream.trade_repo = MagicMock()

    msg = json.dumps({
        "e": "ACCOUNT_UPDATE",
        "E": 1797734514001,
        "a": {
            "B": [
                {"a": "USDT", "wb": "1889.69", "cw": "1889.69"},
                {"a": "USDC", "wb": "-280.70", "cw": "-280.70"},
            ],
            "P": [{"s": "BTCUSDC", "pa": "-0.428", "up": "31.5", "ma": "USDC"}],
        },
    })
    stream._on_message(None, msg)

    stream.trade_repo.save_balance_history.assert_not_called()
