def test_metrics_timer_records_elapsed_ms():
    from app.core.metrics import measure_ms

    with measure_ms("unit-test-metric") as snapshot:
        pass

    assert snapshot.elapsed_ms >= 0


def test_sync_trades_data_logs_error_when_impl_returns_false(monkeypatch):
    from app.scheduler import TradeDataScheduler

    scheduler = TradeDataScheduler()
    statuses = []

    def fake_impl(self, force_full=False):
        return False

    def fake_log_job_metric(*, job_name, status, snapshot):
        statuses.append((job_name, status))

    monkeypatch.setattr(TradeDataScheduler, "_sync_trades_data_impl", fake_impl)
    monkeypatch.setattr("app.scheduler.log_job_metric", fake_log_job_metric)

    scheduler.sync_trades_data()

    assert statuses
    assert statuses[-1] == ("sync_trades_data", "error")


def test_sync_trades_data_logs_error_when_impl_raises(monkeypatch):
    from app.scheduler import TradeDataScheduler

    scheduler = TradeDataScheduler()
    statuses = []

    def fake_impl(self, force_full=False):
        raise RuntimeError("boom")

    def fake_log_job_metric(*, job_name, status, snapshot):
        statuses.append((job_name, status))

    monkeypatch.setattr(TradeDataScheduler, "_sync_trades_data_impl", fake_impl)
    monkeypatch.setattr("app.scheduler.log_job_metric", fake_log_job_metric)

    try:
        scheduler.sync_trades_data()
    except RuntimeError:
        pass

    assert statuses
    assert statuses[-1] == ("sync_trades_data", "error")


def test_sync_trades_incremental_logs_error_when_sync_returns_false(monkeypatch):
    from app.scheduler import TradeDataScheduler

    scheduler = TradeDataScheduler()
    statuses = []

    def fake_sync(self, force_full=False, emit_metric=True):
        return False

    def fake_log_job_metric(*, job_name, status, snapshot):
        statuses.append((job_name, status))

    monkeypatch.setattr(TradeDataScheduler, "sync_trades_data", fake_sync)
    monkeypatch.setattr("app.scheduler.log_job_metric", fake_log_job_metric)

    scheduler.sync_trades_incremental()

    assert ("sync_trades_incremental", "error") in statuses


def test_sync_trades_full_logs_error_when_sync_returns_false(monkeypatch):
    from app.scheduler import TradeDataScheduler

    scheduler = TradeDataScheduler()
    statuses = []

    def fake_sync(self, force_full=False, emit_metric=True):
        return False

    def fake_log_job_metric(*, job_name, status, snapshot):
        statuses.append((job_name, status))

    monkeypatch.setattr(TradeDataScheduler, "sync_trades_data", fake_sync)
    monkeypatch.setattr("app.scheduler.log_job_metric", fake_log_job_metric)

    scheduler.sync_trades_full()

    assert ("sync_trades_full", "error") in statuses


def test_sync_trades_logs_skipped_when_blocked_by_guards(monkeypatch):
    from app.jobs.sync_trades_job import run_sync_trades_data_impl
    from app.scheduler import TradeDataScheduler

    scheduler = TradeDataScheduler()
    run_logs = []
    metric_statuses = []

    class _SyncRepo:
        def log_sync_run(self, **kwargs):
            run_logs.append(kwargs)

    scheduler.sync_repo = _SyncRepo()
    scheduler.processor = object()
    scheduler.job_context.sync_repo = scheduler.sync_repo
    scheduler.job_context.processor = scheduler.processor

    monkeypatch.setattr(
        "app.scheduler.log_job_metric",
        lambda *, job_name, status, snapshot: metric_statuses.append((job_name, status)),
    )

    monkeypatch.setattr(scheduler.job_context, "_is_leaderboard_guard_window", lambda: True)
    assert run_sync_trades_data_impl(scheduler.job_context, force_full=False) == "skipped"
    assert scheduler.sync_trades_incremental() is True
    assert scheduler.sync_trades_data(force_full=True) is True

    monkeypatch.setattr(scheduler.job_context, "_is_leaderboard_guard_window", lambda: False)
    monkeypatch.setattr(scheduler.job_context, "_is_api_cooldown_active", lambda source="": True)
    assert run_sync_trades_data_impl(scheduler.job_context, force_full=True) == "skipped"

    monkeypatch.setattr(scheduler.job_context, "_is_api_cooldown_active", lambda source="": False)
    monkeypatch.setattr(scheduler.job_context, "_try_enter_api_job_slot", lambda source="", category=None: False)
    assert scheduler.sync_trades_full() is True

    scheduler.job_context.processor = None
    assert run_sync_trades_data_impl(scheduler.job_context, force_full=False) == "skipped"

    assert [entry["status"] for entry in run_logs] == ["skipped"] * 6
    assert [entry["error_message"] for entry in run_logs] == [
        "leaderboard_guard_window",
        "leaderboard_guard_window",
        "leaderboard_guard_window",
        "cooldown_active",
        "lock_busy",
        "api_keys_missing",
    ]
    assert ("sync_trades_incremental", "skipped") in metric_statuses
    assert ("sync_trades_data", "skipped") in metric_statuses
    assert ("sync_trades_full", "skipped") in metric_statuses
