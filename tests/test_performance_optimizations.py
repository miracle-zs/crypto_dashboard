from app.database import Database
from app.repositories import SnapshotRepository, SyncRepository, TradeRepository


def test_leaderboard_metrics_history_compact_payload_and_etag(client):
    db = Database()
    snap_repo = SnapshotRepository(db)
    snap_repo.save_leaderboard_snapshot(
        {
            "snapshot_date": "2026-12-01",
            "snapshot_time": "2026-12-01 07:00:00",
            "window_start_utc": "2026-11-30 00:00:00",
            "candidates": 100,
            "effective": 100,
            "top": 1,
            "rows": [{"symbol": "AAAUSDT", "change": 25.0, "last_price": 1.0, "volume": 1000000}],
            "losers_rows": [{"symbol": "BBBUSDT", "change": -15.0, "last_price": 1.0, "volume": 1000000}],
            "all_rows": [{"symbol": "AAAUSDT", "change": 25.0, "last_price": 1.0}],
        }
    )
    snap_repo.save_leaderboard_snapshot(
        {
            "snapshot_date": "2026-12-02",
            "snapshot_time": "2026-12-02 07:00:00",
            "window_start_utc": "2026-12-01 00:00:00",
            "candidates": 100,
            "effective": 100,
            "top": 1,
            "rows": [{"symbol": "CCCUSDT", "change": 18.0, "last_price": 2.0, "volume": 1000000}],
            "losers_rows": [{"symbol": "AAAUSDT", "change": -12.0, "last_price": 0.88, "volume": 1000000}],
            "all_rows": [{"symbol": "AAAUSDT", "change": -12.0, "last_price": 0.88}],
        }
    )

    compact_snap = snap_repo.get_latest_leaderboard_snapshot(include_all_rows=False)
    assert compact_snap is not None
    assert "all_rows" not in compact_snap

    lb_resp = client.get("/api/leaderboard")
    assert lb_resp.status_code == 200
    assert "etag" in lb_resp.headers
    assert client.get("/api/leaderboard", headers={"If-None-Match": lb_resp.headers["etag"]}).status_code == 304

    full_hist = client.get("/api/leaderboard/metrics-history?limit=10&include_details=true")
    compact_hist = client.get("/api/leaderboard/metrics-history?limit=10&include_details=false")
    assert full_hist.status_code == 200
    assert compact_hist.status_code == 200
    assert len(compact_hist.content) < len(full_hist.content)
    compact_row = compact_hist.json()["rows"][0]
    assert "metric1" not in compact_row
    assert "metric2" not in compact_row
    assert "metric3" not in compact_row
    assert "m1_prob_pct" in compact_row
    assert "m2_prob_pct" in compact_row
    assert client.get(
        "/api/leaderboard/metrics-history?limit=10&include_details=false",
        headers={"If-None-Match": compact_hist.headers["etag"]},
    ).status_code == 304


def test_dashboard_bootstrap_invalidation_on_target_and_balance_write(client):
    first = client.get("/api/dashboard/bootstrap")
    assert first.status_code == 200
    etag1 = first.headers["etag"]

    trade_repo = TradeRepository(Database())
    trade_repo.set_monthly_target(88888.0)

    second = client.get("/api/dashboard/bootstrap", headers={"If-None-Match": etag1})
    assert second.status_code == 200
    assert second.json()["monthly_progress"]["target"] == 88888.0
    assert second.headers["etag"] != etag1

    trade_repo.save_balance_history(12345.67, 12500.0)
    third = client.get("/api/dashboard/bootstrap", headers={"If-None-Match": second.headers["etag"]})
    assert third.status_code == 200
    assert third.json()["balance_latest"] == 12345.67


def test_sync_run_log_pruning_keeps_recent_rows():
    db = Database()
    sync_repo = SyncRepository(db)
    conn = db._get_connection()
    try:
        cursor = conn.cursor()
        for i in range(5):
            cursor.execute(
                """
                INSERT INTO sync_run_log (run_type, mode, status, created_at)
                VALUES ('trades', 'incremental', 'ok', datetime('now', ?))
                """,
                (f"-{20 + i} days",),
            )
        for i in range(3):
            cursor.execute(
                """
                INSERT INTO sync_run_log (run_type, mode, status, created_at)
                VALUES ('trades', 'incremental', 'ok', datetime('now', ?))
                """,
                (f"-{i} days",),
            )
        conn.commit()
    finally:
        conn.close()

    deleted = sync_repo.prune_sync_run_logs(keep_days=14, keep_rows=2)
    assert deleted == 5
    remaining = sync_repo.list_sync_run_logs(limit=20)
    assert len(remaining) == 3
