from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.static_assets import get_templates, page_asset_context

router = APIRouter()
templates = get_templates()


@router.get("/crash-risk", response_class=HTMLResponse)
async def read_crash_risk_page(request: Request):
    return templates.TemplateResponse(
        request,
        "crash_risk.html",
        page_asset_context("/static/js/crash-risk.js"),
    )
