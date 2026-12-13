"""
Services module - 从数据库读取交易数据
"""
from datetime import datetime
from typing import List, Optional

from app.database import Database
from app.models import TRADE_LIST, Trade, TradeSummary
from app.repositories import SettingsRepository, TradeRepository


class TradeQueryService:
    """交易数据查询服务 - 从数据库读取 (Read-Only)"""

    def __init__(self, db: Database):
        self.db = db
        self.repo = TradeRepository(self.db)

    def get_summary(self) -> TradeSummary:
        """获取交易汇总数据和统计指标"""
        cached = self.repo.get_trade_summary()
        if cached:
            latest_total_trades = self.repo.get_cached_total_trades()
            if latest_total_trades is None:
                stats = self.repo.get_statistics()
                latest_total_trades = stats.get("total_trades", 0)

            summary_is_complete = (
                cached.get("max_single_loss") is not None
                and cached.get("max_drawdown") is not None
                and len(cached.get("equity_curve") or []) == int(cached.get("total_trades") or 0)
            )
            if cached.get('total_trades', 0) == latest_total_trades and summary_is_complete:
                return TradeSummary(**cached)

        summary = self.repo.recompute_trade_summary()
        return TradeSummary(**summary)

    def count_trades(self, symbol: Optional[str] = None, outcome: Optional[str] = None) -> int:
        return self.repo.count_trades(symbol=symbol, outcome=outcome)

    def get_trades_list(
        self,
        limit: Optional[int] = None,
        offset: int = 0,
        symbol: Optional[str] = None,
        outcome: Optional[str] = None,
    ) -> List[Trade]:
        """获取交易记录列表"""
        rows = self.repo.get_all_trades(limit=limit, offset=offset, symbol=symbol, outcome=outcome)
        for row in rows:
            try:
                entry = datetime.fromisoformat(str(row["entry_time"]))
                exit_time = datetime.fromisoformat(str(row["exit_time"]))
                minutes = (exit_time - entry).total_seconds() / 60
            except ValueError:
                # Historical imports can contain unparseable timestamps.
                minutes = 0.0
            row["duration_minutes"] = minutes
        return TRADE_LIST.validate_python(rows)

    def get_daily_stats(self):
        return self.repo.get_daily_stats()

    def get_trade_aggregates(self, window: str = "all"):
        return self.repo.get_trade_aggregates(window)

    def get_monthly_progress(self):
        target = self.repo.get_monthly_target()
        current_pnl = self.repo.get_monthly_pnl()
        progress = (current_pnl / target * 100) if target > 0 else 0
        return {"target": target, "current": current_pnl, "progress": round(progress, 1)}

    def set_monthly_target(self, target: float):
        self.repo.set_monthly_target(target)
        return {"message": "目标已更新", "target": target}

    def set_position_long_term(self, symbol: str, order_id: int, is_long_term: bool):
        SettingsRepository(self.db).set_position_long_term(symbol, order_id, is_long_term)
        return {"message": "状态已更新", "symbol": symbol, "is_long_term": is_long_term}
