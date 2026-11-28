import pytest


TOKEN = "stage1-test-secret"
HEADERS = {"X-Admin-Token": TOKEN}


def _seed_open_position(client, *, symbol: str = "BTCUSDT", order_id: int = 1001) -> None:
    db = client.app.state.context.db
    conn = db._get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            INSERT INTO open_positions (
                date, symbol, side, entry_time, entry_price, qty, entry_amount, order_id, is_long_term
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            ("20261128", symbol, "LONG", "2026-11-28 10:00:00", 50000.0, 0.1, 5000.0, order_id, 0),
        )
        conn.commit()
    finally:
        conn.close()


def _read_is_long_term(client, *, symbol: str, order_id: int) -> int:
    db = client.app.state.context.db
    conn = db._get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT is_long_term FROM open_positions WHERE symbol = ? AND order_id = ?",
            (symbol, order_id),
        )
        row = cursor.fetchone()
        assert row is not None
        return int(row["is_long_term"])
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("path", "kwargs"),
    [
        ("/api/monthly-target", {"json": {"target": 1000}}),
        ("/api/monthly-target?target=1000", {}),
        (
            "/api/positions/set-long-term",
            {"json": {"symbol": "BTCUSDT", "order_id": 1001, "is_long_term": True}},
        ),
        ("/api/positions/set-long-term?symbol=BTCUSDT&order_id=1001&is_long_term=true", {}),
        ("/api/watch-notes", {"json": {"symbol": "BTCUSDT"}}),
        ("/api/watch-notes?symbol=BTCUSDT", {}),
    ],
)
def test_write_endpoints_enforce_admin_auth(client, monkeypatch, path, kwargs):
    monkeypatch.delenv("DASHBOARD_ADMIN_TOKEN", raising=False)
    res_unconfigured = client.post(path, **kwargs)
    assert res_unconfigured.status_code == 503

    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)
    res_missing_header = client.post(path, **kwargs)
    assert res_missing_header.status_code == 401

    res_wrong_header = client.post(path, headers={"X-Admin-Token": "wrong"}, **kwargs)
    assert res_wrong_header.status_code == 401


def test_monthly_target_accepts_json_and_query(client, monkeypatch):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)

    res_json = client.post("/api/monthly-target", headers=HEADERS, json={"target": 2500.5})
    assert res_json.status_code == 200
    assert res_json.json() == {"message": "目标已更新", "target": 2500.5}
    assert client.get("/api/monthly-progress").json()["target"] == 2500.5

    res_query = client.post("/api/monthly-target?target=1200", headers=HEADERS)
    assert res_query.status_code == 200
    assert res_query.json() == {"message": "目标已更新", "target": 1200.0}
    assert client.get("/api/monthly-progress").json()["target"] == 1200.0


@pytest.mark.parametrize(
    ("path", "kwargs", "expected_status"),
    [
        ("/api/monthly-target", {"json": {"target": 0}}, 400),
        ("/api/monthly-target", {"json": {"target": -10}}, 400),
        ("/api/monthly-target?target=0", {}, 400),
        ("/api/monthly-target?target=-10", {}, 400),
        ("/api/monthly-target?target=nan", {}, 400),
        ("/api/monthly-target", {}, 422),
        ("/api/monthly-target", {"json": {}}, 422),
        ("/api/monthly-target", {"json": {"target": "not-a-number"}}, 422),
        ("/api/monthly-target?target=not-a-number", {}, 422),
    ],
)
def test_monthly_target_rejects_missing_or_invalid_inputs(
    client, monkeypatch, path, kwargs, expected_status
):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)
    res = client.post(path, headers=HEADERS, **kwargs)
    assert res.status_code == expected_status


def test_set_long_term_accepts_json_and_query(client, monkeypatch):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)
    _seed_open_position(client, symbol="BTCUSDT", order_id=1001)

    res_json = client.post(
        "/api/positions/set-long-term",
        headers=HEADERS,
        json={"symbol": "BTCUSDT", "order_id": 1001, "is_long_term": True},
    )
    assert res_json.status_code == 200
    assert res_json.json() == {
        "message": "状态已更新",
        "symbol": "BTCUSDT",
        "is_long_term": True,
    }
    assert _read_is_long_term(client, symbol="BTCUSDT", order_id=1001) == 1

    res_query = client.post(
        "/api/positions/set-long-term?symbol=BTCUSDT&order_id=1001&is_long_term=false",
        headers=HEADERS,
    )
    assert res_query.status_code == 200
    assert res_query.json() == {
        "message": "状态已更新",
        "symbol": "BTCUSDT",
        "is_long_term": False,
    }
    assert _read_is_long_term(client, symbol="BTCUSDT", order_id=1001) == 0


@pytest.mark.parametrize(
    ("path", "kwargs", "expected_status"),
    [
        ("/api/positions/set-long-term", {}, 422),
        ("/api/positions/set-long-term", {"json": {}}, 422),
        ("/api/positions/set-long-term", {"json": {"symbol": "BTCUSDT", "order_id": 1001}}, 422),
        ("/api/positions/set-long-term?symbol=BTCUSDT&order_id=1001", {}, 422),
        (
            "/api/positions/set-long-term",
            {"json": {"symbol": "BTCUSDT", "order_id": "abc", "is_long_term": True}},
            422,
        ),
        (
            "/api/positions/set-long-term?symbol=BTCUSDT&order_id=abc&is_long_term=true",
            {},
            422,
        ),
        (
            "/api/positions/set-long-term",
            {"json": {"symbol": "   ", "order_id": 1001, "is_long_term": True}},
            400,
        ),
        (
            "/api/positions/set-long-term?symbol=%20%20&order_id=1001&is_long_term=true",
            {},
            400,
        ),
    ],
)
def test_set_long_term_rejects_missing_or_invalid_inputs(
    client, monkeypatch, path, kwargs, expected_status
):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)
    res = client.post(path, headers=HEADERS, **kwargs)
    assert res.status_code == expected_status


def test_watch_notes_accepts_json_and_query(client, monkeypatch):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)

    res_json = client.post("/api/watch-notes", headers=HEADERS, json={"symbol": " ethusdt "})
    assert res_json.status_code == 200
    body_json = res_json.json()
    assert body_json["exists_today"] is False
    assert body_json["item"]["symbol"] == "ETHUSDT"

    res_dup = client.post("/api/watch-notes", headers=HEADERS, json={"symbol": "ETHUSDT"})
    assert res_dup.status_code == 200
    assert res_dup.json()["exists_today"] is True

    res_query = client.post("/api/watch-notes?symbol=solusdt", headers=HEADERS)
    assert res_query.status_code == 200
    body_query = res_query.json()
    assert body_query["exists_today"] is False
    assert body_query["item"]["symbol"] == "SOLUSDT"

    listed = client.get("/api/watch-notes").json()["items"]
    assert {item["symbol"] for item in listed} == {"ETHUSDT", "SOLUSDT"}


@pytest.mark.parametrize(
    ("path", "kwargs", "expected_status"),
    [
        ("/api/watch-notes", {}, 422),
        ("/api/watch-notes", {"json": {}}, 422),
        ("/api/watch-notes", {"json": {"symbol": 123}}, 422),
        ("/api/watch-notes", {"json": {"symbol": "   "}}, 400),
        ("/api/watch-notes?symbol=", {}, 400),
        ("/api/watch-notes?symbol=%20%20", {}, 400),
    ],
)
def test_watch_notes_rejects_missing_or_invalid_inputs(
    client, monkeypatch, path, kwargs, expected_status
):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", TOKEN)
    res = client.post(path, headers=HEADERS, **kwargs)
    assert res.status_code == expected_status
