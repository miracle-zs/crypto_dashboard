from typing import Optional

from fastapi import APIRouter, Depends, Query, Request

from app.api.responses import SnapshotResponse, cached_async_snapshot_response
from app.core.deps import get_db
from app.models import ReboundSnapshotResponse, SnapshotDatesResponse
from app.services import ReboundService

router = APIRouter()
service = ReboundService()
REBOUND_HTTP_CACHE_SECONDS = 120.0


async def _rebound_snapshot_response(request: Request, db, date: Optional[str], window: str):
    async def load() -> SnapshotResponse:
        payload = await service.get_snapshot_response(db=db, date=date, window=window)
        model = ReboundSnapshotResponse.model_validate(payload)
        return SnapshotResponse(model.model_dump_json().encode())

    key = f"rebound:http:{db.db_path}:{window}:{date or 'latest'}"
    return await cached_async_snapshot_response(
        request, key, load, max_age_seconds=REBOUND_HTTP_CACHE_SECONDS
    )


async def _rebound_dates_response(request: Request, db, window: str, limit: int):
    async def load() -> SnapshotResponse:
        payload = await service.list_dates(db=db, window=window, limit=limit)
        model = SnapshotDatesResponse.model_validate(payload)
        return SnapshotResponse(model.model_dump_json().encode())

    key = f"rebound:dates-http:{db.db_path}:{window}:{int(limit)}"
    return await cached_async_snapshot_response(
        request, key, load, max_age_seconds=REBOUND_HTTP_CACHE_SECONDS
    )


@router.get("/api/rebound-7d", response_model=ReboundSnapshotResponse)
async def get_rebound_7d_snapshot(
    request: Request,
    date: Optional[str] = Query(None, description="Snapshot date in YYYY-MM-DD"),
    db=Depends(get_db),
):
    return await _rebound_snapshot_response(request, db, date, "7d")


@router.get("/api/rebound-7d/dates", response_model=SnapshotDatesResponse)
async def get_rebound_7d_snapshot_dates(
    request: Request,
    limit: int = Query(90, ge=1, le=365),
    db=Depends(get_db),
):
    return await _rebound_dates_response(request, db, "7d", limit)


@router.get("/api/rebound-30d", response_model=ReboundSnapshotResponse)
async def get_rebound_30d_snapshot(
    request: Request,
    date: Optional[str] = Query(None, description="Snapshot date in YYYY-MM-DD"),
    db=Depends(get_db),
):
    return await _rebound_snapshot_response(request, db, date, "30d")


@router.get("/api/rebound-30d/dates", response_model=SnapshotDatesResponse)
async def get_rebound_30d_snapshot_dates(
    request: Request,
    limit: int = Query(90, ge=1, le=365),
    db=Depends(get_db),
):
    return await _rebound_dates_response(request, db, "30d", limit)


@router.get("/api/rebound-60d", response_model=ReboundSnapshotResponse)
async def get_rebound_60d_snapshot(
    request: Request,
    date: Optional[str] = Query(None, description="Snapshot date in YYYY-MM-DD"),
    db=Depends(get_db),
):
    return await _rebound_snapshot_response(request, db, date, "60d")


@router.get("/api/rebound-60d/dates", response_model=SnapshotDatesResponse)
async def get_rebound_60d_snapshot_dates(
    request: Request,
    limit: int = Query(90, ge=1, le=365),
    db=Depends(get_db),
):
    return await _rebound_dates_response(request, db, "60d", limit)


@router.get("/api/rebound-365d", response_model=ReboundSnapshotResponse)
async def get_rebound_365d_snapshot(
    request: Request,
    date: Optional[str] = Query(None, description="Snapshot date in YYYY-MM-DD"),
    db=Depends(get_db),
):
    return await _rebound_snapshot_response(request, db, date, "365d")


@router.get("/api/rebound-365d/dates", response_model=SnapshotDatesResponse)
async def get_rebound_365d_snapshot_dates(
    request: Request,
    limit: int = Query(90, ge=1, le=365),
    db=Depends(get_db),
):
    return await _rebound_dates_response(request, db, "365d", limit)
