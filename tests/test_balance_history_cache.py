import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from app.database import Database
from app.jobs.balance_sync_job import run_balance_sync_job
from app.models import TransferIncome
from app.repositories import SyncRepository, TradeRepository
from app.trade_processor import TradeDataProcessor


def test_balance_write_invalidates_empty_snapshot(client):
    url = "/api/balance-history"
    empty = client.get(url)
    assert empty.json() == []
    headers = {"If-None-Match": empty.headers["etag"]}
    assert client.get(url, headers=headers).status_code == 304
    TradeRepository(Database()).save_balance_history(123.5)
    updated = client.get(url, headers=headers)
    assert updated.status_code == 200
    assert updated.json()[0]["value"] == 123.5


def test_transfers_and_sliding_window_refresh_cached_equity(client, monkeypatch):
    now = datetime(2026, 12, 10, 12, tzinfo=timezone.utc)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr("app.api.balance_api.datetime", Clock)
    db = Database()
    conn = db._get_connection()
    try:
        conn.executemany(
            "INSERT INTO balance_history(timestamp, balance, wallet_balance) VALUES (?, ?, ?)",
            [("2026-12-10 11:00:00", 100, 100), ("2026-12-10 11:30:00", 120, 120)],
        )
        conn.commit()
    finally:
        conn.close()

    url = "/api/balance-history?time_range=1h"
    before = client.get(url)
    assert before.json()[-1]["cumulative_equity"] == 120
    repo = SyncRepository(db)
    deposit: TransferIncome = {
        "event_time_ms": int((now - timedelta(minutes=45)).timestamp() * 1000),
        "amount": 15.0, "asset": "USDT", "income_type": "TRANSFER",
        "source_uid": "deposit", "description": "test deposit",
    }
    assert repo.save_transfer_income_batch([]) == 0
    assert repo.save_transfer_income_batch([deposit, deposit]) == 1
    assert repo.save_transfer_income_batch([deposit]) == 0
    after = client.get(url, headers={"If-None-Match": before.headers["etag"]})
    assert after.status_code == 200
    assert after.json()[-1]["time"] == before.json()[-1]["time"]
    assert after.json()[-1]["cumulative_equity"] == 105
    now += timedelta(seconds=1)
    rolled = client.get(url, headers={"If-None-Match": after.headers["etag"]})
    assert rolled.status_code == 200
    assert rolled.json()[-1]["time"] == after.json()[-1]["time"]
    assert len(rolled.json()) == 1
    assert rolled.json()[0]["cumulative_equity"] == 120
    now += timedelta(minutes=30)
    empty = client.get(url, headers={"If-None-Match": rolled.headers["etag"]})
    assert empty.status_code == 200
    assert empty.json() == []


def test_balance_job_replays_overlapping_transfer_window_without_duplicates():
    db = Database()
    repo = SyncRepository(db)
    processor = TradeDataProcessor.__new__(TradeDataProcessor)
    processor.sync_repo = repo
    processor.client = Mock()
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000) - 1000
    transfer = {"incomeType": "TRANSFER", "income": "10", "time": now_ms, "tranId": 1}
    processor.client.signed_get.side_effect = [
        {"totalMarginBalance": "100", "totalWalletBalance": "100"}, [transfer],
        {"totalMarginBalance": "95", "totalWalletBalance": "95"},
        [transfer, {**transfer, "tranId": 2, "income": "-5"}],
    ]
    scheduler = Mock(processor=processor, sync_repo=repo, trade_repo=TradeRepository(db))
    scheduler._is_api_cooldown_active.return_value = False
    scheduler._last_transfer_sync_ts = 0
    scheduler._last_synced_wallet_balance = None
    assert run_balance_sync_job(scheduler) == "success"
    assert run_balance_sync_job(scheduler) == "success"
    assert processor.client.signed_get.call_args.args[1]["startTime"] == now_ms - 60_000
    with db.read_cursor() as cursor:
        rows = cursor.execute("SELECT source_uid, amount FROM transfers ORDER BY id").fetchall()
    assert [tuple(row) for row in rows] == [("TRANSFER:1", 10.0), ("TRANSFER:2", -5.0)]


def test_transfer_batch_rolls_back_on_invalid_amount():
    db = Database()
    repo = SyncRepository(db)
    deposit: TransferIncome = {
        "event_time_ms": 1700000000123, "amount": 25.0, "asset": "USDT",
        "income_type": "TRANSFER", "source_uid": "in", "description": "deposit",
    }
    withdrawal: TransferIncome = {
        **deposit, "source_uid": "out", "amount": float("nan"), "description": "withdrawal",
    }
    with pytest.raises(sqlite3.IntegrityError, match="transfers.amount"):
        repo.save_transfer_income_batch([deposit, withdrawal])
    assert repo.get_latest_transfer_event_time() is None

    withdrawal["amount"] = -5.0
    assert repo.save_transfer_income_batch([deposit, withdrawal]) == 2
    with db.read_cursor() as cursor:
        rows = cursor.execute("SELECT timestamp, amount, source_uid FROM transfers ORDER BY id").fetchall()
    assert [tuple(row) for row in rows] == [
        ("2023-11-14 22:13:20.123000", 25.0, "in"),
        ("2023-11-14 22:13:20.123000", -5.0, "out"),
    ]


def test_latest_balance_uses_newest_point_within_dashboard_day(client, monkeypatch):
    now = datetime(2026, 12, 10, 12, 0, 0, 500000, tzinfo=timezone.utc)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    monkeypatch.setattr("app.api.balance_api.datetime", Clock)
    url = "/api/balance/latest"
    db = Database()
    conn = db._get_connection()
    try:
        conn.executemany(
            "INSERT INTO balance_history(timestamp, balance) VALUES (?, ?)",
            [("2026-12-09 11:59:59", 100), ("2026-12-10 12:00:00.600000", 999)],
        )
        conn.commit()
        assert client.get(url).json() is None

        conn.execute("INSERT INTO balance_history(timestamp, balance) VALUES ('2026-12-10 08:00:00', 123)")
        conn.commit()
        assert client.get(url).json() == 123

        conn.execute("INSERT INTO balance_history(timestamp, balance) VALUES ('2026-12-10 12:00:00.400000', 0)")
        conn.commit()
        assert client.get(url).json() == 0
    finally:
        conn.close()
