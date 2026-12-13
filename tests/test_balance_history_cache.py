from datetime import datetime, timedelta, timezone

from app.database import Database
from app.repositories import SyncRepository, TradeRepository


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
    SyncRepository(db).save_transfer_income(
        event_time=int((now - timedelta(minutes=45)).timestamp() * 1000),
        amount=15, source_uid="deposit",
    )
    after = client.get(url, headers={"If-None-Match": before.headers["etag"]})
    assert after.json()[-1]["cumulative_equity"] == 105
    now += timedelta(seconds=1)
    rolled = client.get(url, headers={"If-None-Match": after.headers["etag"]})
    assert len(rolled.json()) == 1
    assert rolled.json()[0]["cumulative_equity"] == 120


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
