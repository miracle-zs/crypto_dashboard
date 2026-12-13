import os
from datetime import datetime
from typing import Optional

from app.core.read_model import get_read_model
from app.core.scheduler_config import _env_int
from app.core.symbols import normalize_futures_symbol
from app.core.time import UTC8
from app.core.async_utils import run_in_thread
from app.repositories import SnapshotRepository, SyncRepository


class ReboundService:
    def __init__(self):
        self._read_model = get_read_model()
        self._cache_ttl_seconds = float(os.getenv("REBOUND_CACHE_TTL_SECONDS", "120") or 120)

    @staticmethod
    def _with_drawdown_defaults(row: dict) -> dict:
        return {
            **row,
            "drawdown_from_7d_high_pct": row.get("drawdown_from_7d_high_pct"),
            "drawdown_from_window_high_pct": row.get("drawdown_from_window_high_pct"),
        }

    async def get_snapshot_response(
        self,
        *,
        db,
        date: Optional[str],
        window: str,
    ):
        snapshot_repo = SnapshotRepository(db)
        sync_repo = SyncRepository(db)
        cache_key = f"rebound:snapshot:{getattr(db, 'db_path', '')}:{window}:{date or 'latest'}"
        cached = self._read_model.get(cache_key, max_age_seconds=self._cache_ttl_seconds)
        if cached is not None:
            return cached

        getter_map = {
            "7d": (snapshot_repo.get_rebound_7d_snapshot_by_date, snapshot_repo.get_latest_rebound_7d_snapshot),
            "30d": (snapshot_repo.get_rebound_30d_snapshot_by_date, snapshot_repo.get_latest_rebound_30d_snapshot),
            "60d": (snapshot_repo.get_rebound_60d_snapshot_by_date, snapshot_repo.get_latest_rebound_60d_snapshot),
            "365d": (snapshot_repo.get_rebound_365d_snapshot_by_date, snapshot_repo.get_latest_rebound_365d_snapshot),
        }
        by_date, latest = getter_map[window]

        if date:
            try:
                requested_date = datetime.strptime(date, "%Y-%m-%d").date()
            except ValueError:
                return {"ok": False, "reason": "invalid_date", "message": f"日期格式错误: {date}，请使用 YYYY-MM-DD"}
            today_utc8 = datetime.now(UTC8).date()
            if requested_date > today_utc8:
                return {
                    "ok": False,
                    "reason": "future_date",
                    "message": f"请求日期 {date} 超过今天 {today_utc8.strftime('%Y-%m-%d')}",
                }
            snapshot = await run_in_thread(lambda: by_date(date, include_all_rows=False))
        else:
            snapshot = await run_in_thread(lambda: latest(include_all_rows=False))

        if not snapshot:
            r_hour = _env_int("MARKET_SNAPSHOT_HOUR", 7, minimum=0)
            r_minute = _env_int("MARKET_SNAPSHOT_MINUTE", 0, minimum=0)
            time_label = f"{r_hour % 24:02d}:{r_minute % 60:02d}"
            msg = {
                "7d": f"暂无快照数据，请等待下一次{time_label}定时任务生成（7D）",
                "30d": f"暂无快照数据，请等待下一次{time_label}定时任务生成（30D）",
                "60d": f"暂无快照数据，请等待下一次{time_label}定时任务生成（60D）",
                "365d": f"暂无快照数据，请等待下一次{time_label}定时任务生成（365D）",
            }[window]
            return {"ok": False, "reason": "no_snapshot", "message": msg}

        open_symbols = await run_in_thread(sync_repo.get_open_position_symbols)
        held_symbols = set()
        for raw_symbol in open_symbols:
            sym = str(raw_symbol).upper().strip()
            if not sym:
                continue
            held_symbols.add(sym)
            held_symbols.add(normalize_futures_symbol(sym))

        enriched_rows = []
        for idx, row in enumerate(snapshot.get("rows", []), start=1):
            symbol = str(row.get("symbol", "")).upper()
            enriched_rows.append({
                **self._with_drawdown_defaults(row),
                "rank": idx,
                "is_held": symbol in held_symbols,
            })

        snapshot["rows"] = enriched_rows
        snapshot["top_count"] = len(enriched_rows)
        snapshot.pop("all_rows", None)
        payload = {"ok": True, **snapshot}
        self._read_model.publish(cache_key, payload)
        return payload

    async def list_dates(self, *, db, window: str, limit: int):
        snapshot_repo = SnapshotRepository(db)
        cache_key = f"rebound:dates:{getattr(db, 'db_path', '')}:{window}:{int(limit)}"
        cached = self._read_model.get(cache_key, max_age_seconds=self._cache_ttl_seconds)
        if cached is not None:
            return cached
        list_map = {
            "7d": snapshot_repo.list_rebound_7d_snapshot_dates,
            "30d": snapshot_repo.list_rebound_30d_snapshot_dates,
            "60d": snapshot_repo.list_rebound_60d_snapshot_dates,
            "365d": snapshot_repo.list_rebound_365d_snapshot_dates,
        }
        dates = await run_in_thread(list_map[window], limit)
        payload = {"dates": dates}
        self._read_model.publish(cache_key, payload)
        return payload
