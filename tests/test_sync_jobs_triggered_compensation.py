from app.jobs.sync_jobs import run_sync_open_positions


class _FakeProcessor:
    def __init__(self, open_positions):
        self._open_positions = open_positions

    def get_open_positions(self, since, until, traded_symbols=None):
        if self._open_positions is None:
            return None
        return list(self._open_positions)


class _FakeSyncRepo:
    def __init__(self, previous_rows):
        self._previous_rows = list(previous_rows)
        self.saved_rows = None

    def get_open_positions(self):
        return list(self._previous_rows)

    def save_open_positions(self, rows):
        self.saved_rows = list(rows)
        return len(rows)

    def log_sync_run(self, **kwargs):
        return None


class _FakeScheduler:
    def __init__(self, previous_rows, current_rows):
        self.enable_triggered_trades_compensation = True
        self.processor = _FakeProcessor(current_rows)
        self.sync_repo = _FakeSyncRepo(previous_rows)
        self.open_positions_lookback_days = 3
        self.symbol_sync_overlap_minutes = 1440
        self.profit_alert_threshold_pct = 20.0
        self.requested_symbols = []

    def _is_api_cooldown_active(self, source):
        return False

    def _try_enter_api_job_slot(self, source, category=None):
        return True

    def _release_api_job_slot(self):
        return None

    def _format_window_with_ms(self, start, end):
        return f"{start}-{end}"

    def check_same_symbol_reentry_alert(self):
        return None

    def check_open_positions_profit_alert(self, threshold_pct):
        return None

    def request_trades_compensation(self, symbols, reason, symbol_since_ms=None):
        self.requested_symbols.append((list(symbols), reason, dict(symbol_since_ms or {})))


def test_run_sync_open_positions_triggers_compensation_for_closed_symbols():
    previous_rows = [
        {"symbol": "BTCUSDT", "order_id": 1, "entry_time": "2026-02-20 10:00:00"},
        {"symbol": "ETHUSDT", "order_id": 2, "entry_time": "2026-02-21 10:00:00"},
    ]
    current_rows = [
        {"symbol": "ETHUSDT", "order_id": 2},
    ]
    scheduler = _FakeScheduler(previous_rows, current_rows)

    run_sync_open_positions(scheduler)

    assert scheduler.requested_symbols[0][0] == ["BTCUSDT"]
    assert scheduler.requested_symbols[0][1] == "open_position_closed"
    assert "BTCUSDT" in scheduler.requested_symbols[0][2]
    assert scheduler.requested_symbols[0][2]["BTCUSDT"] < 1771552800000


def test_run_sync_open_positions_does_not_trigger_when_no_closed_positions():
    previous_rows = [
        {"symbol": "ETHUSDT", "order_id": 2},
    ]
    current_rows = [
        {"symbol": "ETHUSDT", "order_id": 2},
    ]
    scheduler = _FakeScheduler(previous_rows, current_rows)

    run_sync_open_positions(scheduler)

    assert scheduler.requested_symbols == []


def test_run_sync_open_positions_preserves_snapshot_when_fetch_fails():
    previous_rows = [{"symbol": "BTCUSDT", "order_id": 1}]
    scheduler = _FakeScheduler(previous_rows, [])
    scheduler.processor = _FakeProcessor(None)

    run_sync_open_positions(scheduler)

    assert scheduler.sync_repo.saved_rows is None
    assert scheduler.requested_symbols == []


def test_run_sync_open_positions_does_not_retrigger_for_unchanged_incomplete_position():
    previous_rows = [
        {"symbol": "BTC", "side": "LONG", "order_id": -101, "entry_time": None},
    ]
    current_rows = [
        {"symbol": "BTC", "side": "LONG", "order_id": 0, "entry_time": None, "is_incomplete": True},
    ]
    scheduler = _FakeScheduler(previous_rows, current_rows)

    run_sync_open_positions(scheduler)
    assert scheduler.requested_symbols == []

    # Once the incomplete position actually closes, compensation must trigger.
    scheduler2 = _FakeScheduler(previous_rows, [])
    run_sync_open_positions(scheduler2)
    assert len(scheduler2.requested_symbols) == 1
    assert scheduler2.requested_symbols[0][0] == ["BTC"]


def test_job_context_shares_compensation_lock_and_queue_with_scheduler():
    from app.scheduler import TradeDataScheduler

    scheduler = TradeDataScheduler()
    assert scheduler.job_context._compensation_lock is scheduler._compensation_lock
    assert scheduler.job_context._pending_compensation_since_ms is scheduler._pending_compensation_since_ms


def test_compensation_job_passes_cursors_and_updates_sync_status():
    from app.jobs.trades_compensation_jobs import sync_trades_compensation_job

    captured = {}

    class _Processor:
        def get_all_symbols(self):
            return ["BTCUSDT"]

        def analyze_orders(self, **kwargs):
            captured["analyze_kwargs"] = kwargs
            return (
                [{"Symbol": "BTC"}],
                ["BTCUSDT"],
                {},
                {"BTCUSDT": {"orders": {"last_id": 10, "last_time_ms": 2000}}},
            )

    class _SyncRepo:
        def __init__(self):
            self.status_updates = []
            self.run_logs = []

        def get_symbol_sync_watermarks(self, symbols):
            return {"BTCUSDT": 1000}

        def get_sync_cursors(self, stream, symbols):
            return {"BTCUSDT": {"last_id": 5 if stream == "orders" else 6, "last_time_ms": 1000}}

        def update_sync_status(self, **kwargs):
            self.status_updates.append(kwargs)

        def log_sync_run(self, **kwargs):
            self.run_logs.append(kwargs)

    class _Scheduler:
        def __init__(self):
            self.processor = _Processor()
            self.sync_repo = _SyncRepo()
            self.symbol_sync_overlap_minutes = 15
            self.trades_compensation_lookback_minutes = 30
            self.use_time_filter = True

        def _is_api_cooldown_active(self, source):
            return False

        def _try_enter_api_job_slot(self, source, category=None):
            return True

        def _release_api_job_slot(self):
            return None

        def _format_window_with_ms(self, start_ms, end_ms):
            return f"{start_ms}-{end_ms}"

        def _persist_closed_trades_and_watermarks(self, **kwargs):
            captured["persist_kwargs"] = kwargs
            return 0.01, 1

    scheduler = _Scheduler()
    ok = sync_trades_compensation_job(
        scheduler,
        symbols=["BTCUSDT"],
        reason="triggered",
        symbol_since_ms={"BTCUSDT": 900},
    )

    assert ok is True
    assert captured["analyze_kwargs"]["return_cursor_updates"] is True
    assert captured["analyze_kwargs"]["order_cursors"] == {"BTCUSDT": {"last_id": 5, "last_time_ms": 1000}}
    assert captured["analyze_kwargs"]["trade_cursors"] == {"BTCUSDT": {"last_id": 6, "last_time_ms": 1000}}
    assert captured["persist_kwargs"]["cursor_updates"]["BTCUSDT"]["orders"]["last_id"] == 10
    assert len(scheduler.sync_repo.status_updates) == 1
    assert scheduler.sync_repo.status_updates[0]["status"] == "idle"
