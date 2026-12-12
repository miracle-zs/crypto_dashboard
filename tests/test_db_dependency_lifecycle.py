import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.requests import Request

from app.database import Database


def test_main_does_not_define_local_get_db():
    from app import main

    assert not hasattr(main, "get_db")


def test_core_get_db_uses_event_loop():
    from app.core import deps

    assert asyncio.iscoroutinefunction(deps.get_db)


def test_db_dependency_is_context_managed(client):
    r = client.get("/api/database/stats")
    assert r.status_code == 200


def test_db_dependency_reads_the_application_context():
    from app.core.deps import get_db

    expected_db = object()
    app = SimpleNamespace(state=SimpleNamespace(context=SimpleNamespace(db=expected_db)))
    request = Request({"type": "http", "app": app})

    assert asyncio.run(get_db(request)) is expected_db


def test_application_callers_do_not_create_fallback_databases():
    for path in ["app/services/trade_query_service.py", "app/user_stream.py"]:
        text = Path(path).read_text(encoding="utf-8")
        assert "or Database()" not in text


def test_readers_are_thread_local_read_only_and_see_committed_writes(tmp_path):
    db = Database(str(tmp_path / "readers.db"))

    def read_count() -> tuple[sqlite3.Connection, int]:
        with db.read_cursor() as cursor:
            return cursor.connection, cursor.execute("SELECT COUNT(*) FROM balance_history").fetchone()[0]

    reader, count = read_count()
    assert count == 0
    with db.read_cursor() as cursor:
        assert cursor.connection is reader
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            cursor.execute("INSERT INTO balance_history(balance) VALUES (1)")
    with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
        cursor.fetchone()

    with ThreadPoolExecutor(max_workers=1) as pool:
        worker, count = pool.submit(read_count).result()
        assert worker is not reader
        assert count == 0
        writer = db._get_connection()
        try:
            writer.execute("INSERT INTO balance_history(balance) VALUES (2)")
            writer.commit()
        finally:
            writer.close()
        assert pool.submit(read_count).result() == (worker, 1)
        assert read_count() == (reader, 1)
