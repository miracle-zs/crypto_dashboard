from app.services.trade_query_service import TradeQueryService


def test_get_trades_list_parses_rows_and_duration():
    class FakeRepo:
        def get_all_trades(self, limit=None, offset=0, symbol=None, outcome=None):
            return [
                {
                    "no": 1,
                    "date": "20260221",
                    "entry_time": "2026-02-21 10:00:00",
                    "exit_time": "2026-02-21 10:15:00",
                    "holding_time": "15分0秒",
                    "symbol": "BTC",
                    "side": "LONG",
                    "price_change_pct": 0.1,
                    "entry_amount": 1000,
                    "entry_price": 100,
                    "exit_price": 110,
                    "qty": 10,
                    "fees": 1,
                    "pnl_net": 99,
                    "close_type": "止盈",
                    "return_rate": "9.90%",
                    "open_price": 95,
                    "pnl_before_fees": 100,
                    "entry_order_id": 11,
                    "exit_order_id": "22",
                },
                {
                    "no": 2,
                    "date": "20260221",
                    "entry_time": "bad-time",
                    "exit_time": "2026-02-21 10:30:00",
                    "holding_time": "0秒",
                    "symbol": "ETH",
                    "side": "SHORT",
                    "price_change_pct": -0.1,
                    "entry_amount": 2000,
                    "entry_price": 200,
                    "exit_price": 180,
                    "qty": 10,
                    "fees": 2,
                    "pnl_net": 198,
                    "close_type": "止盈",
                    "return_rate": "9.90%",
                    "open_price": 210,
                    "pnl_before_fees": 200,
                    "entry_order_id": 33,
                    "exit_order_id": "44",
                },
            ]

    service = TradeQueryService.__new__(TradeQueryService)
    service.repo = FakeRepo()

    trades = service.get_trades_list()

    assert len(trades) == 2
    assert trades[0]["duration_minutes"] == 15.0
    assert trades[1]["duration_minutes"] == 0.0


def test_get_trades_list_forwards_limit_and_offset():
    captured = {}

    class FakeRepo:
        def get_all_trades(self, limit=None, offset=0, symbol=None, outcome=None):
            captured["limit"] = limit
            captured["offset"] = offset
            return []

    service = TradeQueryService.__new__(TradeQueryService)
    service.repo = FakeRepo()

    trades = service.get_trades_list(limit=50, offset=100)

    assert trades == []
    assert captured == {"limit": 50, "offset": 100}


def test_get_summary_prefers_cached_total_count_fast_path():
    class FakeRepo:
        def get_trade_summary(self):
            return {
                "total_pnl": 1.0,
                "total_fees": 0.1,
                "win_rate": 50.0,
                "win_count": 1,
                "loss_count": 1,
                "total_trades": 2,
                "equity_curve": [0.5, 1.0],
                "current_streak": 1,
                "best_win_streak": 1,
                "worst_loss_streak": -1,
                "max_single_loss": -1.0,
                "max_drawdown": -1.0,
                "profit_factor": 1.0,
                "kelly_criterion": 0.1,
                "sqn": 0.1,
                "expected_value": 0.1,
                "risk_reward_ratio": 1.0,
            }

        def get_cached_total_trades(self):
            return 2

        def get_statistics(self):
            raise AssertionError("should not call slow stats path")

        def recompute_trade_summary(self):
            raise AssertionError("should not recompute when counts match")

    service = TradeQueryService.__new__(TradeQueryService)
    service.repo = FakeRepo()

    summary = service.get_summary()
    assert summary.total_trades == 2


def test_get_summary_recomputes_invalidated_metrics():
    class FakeRepo:
        recomputed = False

        def get_trade_summary(self):
            return {
                "total_pnl": 1.0,
                "total_fees": 0.1,
                "win_rate": 100.0,
                "win_count": 1,
                "loss_count": 0,
                "total_trades": 1,
                "equity_curve": [1.0],
                "current_streak": 1,
                "best_win_streak": 1,
                "worst_loss_streak": 0,
                "max_single_loss": None,
                "max_drawdown": None,
                "profit_factor": 1.0,
                "kelly_criterion": 0.1,
                "sqn": 0.1,
                "expected_value": 0.1,
                "risk_reward_ratio": 1.0,
            }

        def get_cached_total_trades(self):
            return 1

        def recompute_trade_summary(self):
            self.recomputed = True
            return {
                "total_pnl": -1.0,
                "total_fees": 0.1,
                "win_rate": 0.0,
                "win_count": 0,
                "loss_count": 1,
                "total_trades": 1,
                "equity_curve": [-1.0],
                "current_streak": -1,
                "best_win_streak": 0,
                "worst_loss_streak": -1,
                "max_single_loss": -1.0,
                "max_drawdown": -1.0,
                "profit_factor": 0.0,
                "kelly_criterion": 0.0,
                "sqn": 0.0,
                "expected_value": -1.0,
                "risk_reward_ratio": 0.0,
            }

    service = TradeQueryService.__new__(TradeQueryService)
    service.repo = FakeRepo()

    summary = service.get_summary()

    assert service.repo.recomputed is True
    assert summary.max_single_loss == -1.0
    assert summary.max_drawdown == -1.0
