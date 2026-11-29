import asyncio
import math
from typing import Optional

from fastapi import APIRouter, Body, Depends, HTTPException, Query, Response
from pydantic import BaseModel

from app.core.async_utils import run_in_thread
from app.core.deps import get_db
from app.models import DailyStats, FundingSummary, Trade, TradeAggregatesResponse, TradeSummary
from app.security import require_admin_token
from app.services import TradeQueryService
from app.repositories import SyncRepository, TradeRepository

router = APIRouter()


class MonthlyTargetPayload(BaseModel):
    """JSON body payload for updating the monthly profit target."""

    target: float


class SetLongTermPayload(BaseModel):
    """JSON body payload for toggling a position's long-term flag."""

    symbol: str
    order_id: int
    is_long_term: bool


def _trade_queries(db) -> TradeQueryService:
    return TradeQueryService(db=db)


@router.get("/api/database/stats")
async def get_database_stats(db=Depends(get_db)):
    trade_repo = TradeRepository(db)
    sync_repo = SyncRepository(db)
    stats, sync_status = await asyncio.gather(
        run_in_thread(trade_repo.get_statistics),
        run_in_thread(sync_repo.get_sync_status),
    )
    return {"statistics": stats, "sync_status": sync_status}


@router.get("/api/summary", response_model=TradeSummary)
async def get_summary(db=Depends(get_db)):
    return await run_in_thread(_trade_queries(db).get_summary)


@router.get("/api/funding-summary", response_model=FundingSummary)
async def get_funding_summary(db=Depends(get_db)):
    return await run_in_thread(TradeRepository(db).get_funding_summary)


@router.get("/api/trades", response_model=list[Trade])
async def get_trades(
    response: Response,
    limit: Optional[int] = Query(None, ge=1, le=5000, description="Maximum trades to return"),
    offset: int = Query(0, ge=0, description="Pagination offset"),
    symbol: Optional[str] = Query(None, max_length=32, description="Filter trades by symbol substring"),
    outcome: str = Query("all", pattern="^(all|win|loss)$", description="Filter trades by PnL outcome"),
    db=Depends(get_db),
):
    effective_outcome = None if outcome == "all" else outcome
    queries = _trade_queries(db)
    trades, total_count = await asyncio.gather(
        run_in_thread(queries.get_trades_list, limit, offset, symbol, effective_outcome),
        run_in_thread(queries.count_trades, symbol, effective_outcome),
    )
    response.headers["X-Total-Count"] = str(total_count)
    return trades


@router.get("/api/daily-stats", response_model=list[DailyStats])
async def get_daily_stats(db=Depends(get_db)):
    return await run_in_thread(_trade_queries(db).get_daily_stats)


@router.get("/api/trades-aggregates", response_model=TradeAggregatesResponse)
async def get_trades_aggregates(
    window: str = Query("all", pattern="^(all|7d|30d)$", description="Aggregate window: all/7d/30d"),
    db=Depends(get_db),
):
    return await run_in_thread(_trade_queries(db).get_trade_aggregates, window)


@router.get("/api/monthly-progress")
async def get_monthly_progress(db=Depends(get_db)):
    return await run_in_thread(_trade_queries(db).get_monthly_progress)


@router.post("/api/monthly-target", dependencies=[Depends(require_admin_token)])
async def set_monthly_target(
    payload: Optional[MonthlyTargetPayload] = Body(None),
    target: Optional[float] = Query(None, description="Monthly target amount"),
    db=Depends(get_db),
):
    effective_target = payload.target if payload is not None else target
    if effective_target is None:
        raise HTTPException(status_code=422, detail="target is required")
    if not math.isfinite(effective_target) or effective_target <= 0:
        raise HTTPException(status_code=400, detail="目标金额必须大于0")

    return await run_in_thread(_trade_queries(db).set_monthly_target, effective_target)


@router.post("/api/positions/set-long-term", dependencies=[Depends(require_admin_token)])
async def set_long_term(
    payload: Optional[SetLongTermPayload] = Body(None),
    symbol: Optional[str] = Query(None),
    order_id: Optional[int] = Query(None),
    is_long_term: Optional[bool] = Query(None),
    db=Depends(get_db),
):
    if payload is not None:
        effective_symbol = payload.symbol
        effective_order_id = payload.order_id
        effective_is_long_term = payload.is_long_term
    else:
        if symbol is None or order_id is None or is_long_term is None:
            raise HTTPException(
                status_code=422,
                detail="symbol, order_id, and is_long_term are required",
            )
        effective_symbol = symbol
        effective_order_id = order_id
        effective_is_long_term = is_long_term

    normalized_symbol = effective_symbol.strip()
    if not normalized_symbol:
        raise HTTPException(status_code=400, detail="symbol 不能为空")

    return await run_in_thread(
        _trade_queries(db).set_position_long_term,
        normalized_symbol,
        effective_order_id,
        effective_is_long_term,
    )
