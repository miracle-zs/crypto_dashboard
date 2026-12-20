from fastapi import APIRouter, Depends, HTTPException, Request

from app.api.responses import SnapshotResponse, cached_async_snapshot_response
from app.core.async_utils import run_in_thread
from app.core.deps import get_db
from app.models import CrashRiskResponse
from app.security import require_admin_token
from app.services import CrashRiskService
from app.services.crash_risk_service import CrashRiskRefreshInProgress

router = APIRouter()
service = CrashRiskService()
CRASH_RISK_HTTP_CACHE_SECONDS = 120.0


@router.get("/api/crash-risk", response_model=CrashRiskResponse)
async def get_crash_risk(request: Request, db=Depends(get_db)):
    async def load() -> SnapshotResponse:
        payload = await run_in_thread(service.get_latest_crash_risk_snapshot, db)
        model = CrashRiskResponse.model_validate(payload)
        return SnapshotResponse(model.model_dump_json().encode())

    key = f"crash_risk:http:{db.db_path}"
    return await cached_async_snapshot_response(
        request, key, load, max_age_seconds=CRASH_RISK_HTTP_CACHE_SECONDS
    )


@router.post(
    "/api/crash-risk/refresh",
    response_model=CrashRiskResponse,
    status_code=200,
    dependencies=[Depends(require_admin_token)],
)
async def refresh_crash_risk(db=Depends(get_db)):
    try:
        return await run_in_thread(service.refresh_from_leaderboard_snapshot, db)
    except CrashRiskRefreshInProgress as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
