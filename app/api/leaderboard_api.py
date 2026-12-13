from typing import Optional

from fastapi import APIRouter, Depends, Query, Request

from app.api.responses import SnapshotResponse, cached_async_snapshot_response
from app.core.deps import get_db
from app.models import LeaderboardSnapshotResponse, MetricsHistoryResponse, SnapshotDatesResponse
from app.services import LeaderboardHistoryService, LeaderboardService

router = APIRouter()
service = LeaderboardService()
history_service = LeaderboardHistoryService()
LEADERBOARD_HTTP_CACHE_SECONDS = 120.0


@router.get("/api/leaderboard", response_model=LeaderboardSnapshotResponse)
async def get_leaderboard_snapshot(
    request: Request,
    date: Optional[str] = Query(None, description="Snapshot date in YYYY-MM-DD"),
    db=Depends(get_db),
):
    async def load() -> SnapshotResponse:
        payload = await service.build_snapshot_response(db=db, date=date)
        model = LeaderboardSnapshotResponse.model_validate(payload)
        return SnapshotResponse(model.model_dump_json().encode())

    key = f"leaderboard:http:{db.db_path}:{date or 'latest'}"
    return await cached_async_snapshot_response(
        request, key, load, max_age_seconds=LEADERBOARD_HTTP_CACHE_SECONDS
    )


@router.get("/api/leaderboard/dates", response_model=SnapshotDatesResponse)
async def get_leaderboard_snapshot_dates(
    request: Request,
    limit: int = Query(90, ge=1, le=365),
    db=Depends(get_db),
):
    async def load() -> SnapshotResponse:
        payload = await history_service.list_dates(db=db, limit=limit)
        model = SnapshotDatesResponse.model_validate(payload)
        return SnapshotResponse(model.model_dump_json().encode())

    key = f"leaderboard:dates:{db.db_path}:{int(limit)}"
    return await cached_async_snapshot_response(
        request, key, load, max_age_seconds=LEADERBOARD_HTTP_CACHE_SECONDS
    )


@router.get("/api/leaderboard/metrics-history", response_model=MetricsHistoryResponse)
async def get_leaderboard_metrics_history(
    request: Request,
    limit: int = Query(60, ge=1, le=365),
    include_details: bool = Query(True, description="Include nested metric1/2/3 detail objects"),
    db=Depends(get_db),
):
    async def load() -> SnapshotResponse:
        payload = await history_service.metrics_history(
            db=db, limit=limit, include_details=include_details
        )
        model = MetricsHistoryResponse.model_validate(payload)
        return SnapshotResponse(model.model_dump_json().encode())

    key = f"leaderboard:metrics-history:{db.db_path}:{int(limit)}:{int(include_details)}"
    return await cached_async_snapshot_response(
        request, key, load, max_age_seconds=LEADERBOARD_HTTP_CACHE_SECONDS
    )
