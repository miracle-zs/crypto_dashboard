from datetime import datetime, timedelta, timezone

from fastapi import APIRouter, Depends, Query, Request
from pydantic import TypeAdapter

from app.api.responses import SnapshotResponse
from app.core.async_utils import run_in_thread
from app.core.deps import get_db
from app.core.read_model import get_read_model
from app.models import BalanceHistoryItem
from app.repositories import TradeRepository
from app.services.balance_service import BalanceService

router = APIRouter()
service = BalanceService()
history_list = TypeAdapter(list[BalanceHistoryItem])
WINDOWS = {
    "1h": timedelta(hours=1),
    "1d": timedelta(days=1),
    "1w": timedelta(weeks=1),
    "1m": timedelta(days=30),
    "1y": timedelta(days=365),
}


@router.get("/api/balance/latest")
def get_latest_balance(db=Depends(get_db)) -> float | None:
    """Latest account balance in the same 24-hour window as the dashboard."""
    end = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = TradeRepository(db).get_balance_history(
        start_time=end - WINDOWS["1d"], end_time=end.isoformat(sep=" "), limit=1
    )
    return rows[0]["balance"] if rows else None


@router.get("/api/balance-history", response_model=list[BalanceHistoryItem])
async def get_balance_history(
    request: Request,
    time_range: str = Query("1d", description="Time range for balance history (e.g., 1h, 1d, 1w, 1m, 1y)"),
    db=Depends(get_db),
):
    window = WINDOWS.get(time_range or "1d", timedelta(hours=2))
    end = datetime.now(timezone.utc)
    start = (end - window).replace(microsecond=0)
    key = f"balance:history:{db.db_path}:{window}"
    model = get_read_model()

    def load() -> tuple[int | None, SnapshotResponse]:
        data = service.build_balance_history_response(
            db=db, start_time=start.replace(tzinfo=None), end_time=end.replace(tzinfo=None)
        )
        points = history_list.validate_python(data)
        return points[0]["time"] if points else None, SnapshotResponse(history_list.dump_json(points))

    # A rolling window can lose its first point even without a database write.
    cached = model.get(key, max_age_seconds=30)
    if cached is not None:
        first, snapshot = cached
        if first is None or first >= int(start.timestamp()) * 1000:
            return snapshot.response(request)
        model.invalidate(key=key)
    _, snapshot = await run_in_thread(model.get_or_load, key, load, max_age_seconds=30)
    return snapshot.response(request)
