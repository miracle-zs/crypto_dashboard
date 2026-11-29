import os

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.static_assets import get_templates, page_asset_context

router = APIRouter()
templates = get_templates()


def _time_label(hour_env: str, minute_env: str, default_hour: int, default_minute: int) -> str:
    try:
        hour = max(0, int(os.getenv(hour_env, str(default_hour))))
    except ValueError:
        hour = default_hour
    try:
        minute = max(0, int(os.getenv(minute_env, str(default_minute))))
    except ValueError:
        minute = default_minute
    return f"{hour % 24:02d}:{minute % 60:02d}"


@router.get("/", response_class=HTMLResponse)
async def read_root(request: Request):
    return templates.TemplateResponse(
        request,
        "index.html",
        page_asset_context("/static/js/index-dashboard.js", include_apexcharts=True),
    )


@router.get("/live-monitor", response_class=HTMLResponse)
async def read_live_monitor(request: Request):
    return templates.TemplateResponse(
        request,
        "live_monitor.html",
        {
            "noon_loss_check_time_label": _time_label("NOON_LOSS_CHECK_HOUR", "NOON_LOSS_CHECK_MINUTE", 11, 50),
            "noon_review_time_label": _time_label("NOON_REVIEW_HOUR", "NOON_REVIEW_MINUTE", 23, 2),
            **page_asset_context("/static/js/live-monitor.js", include_apexcharts=True),
        },
    )


@router.get("/metrics", response_class=HTMLResponse)
async def read_metrics(request: Request):
    return templates.TemplateResponse(
        request,
        "metrics.html",
        {
            "noon_loss_check_time_label": _time_label("NOON_LOSS_CHECK_HOUR", "NOON_LOSS_CHECK_MINUTE", 11, 50),
            "noon_review_time_label": _time_label("NOON_REVIEW_HOUR", "NOON_REVIEW_MINUTE", 23, 2),
            **page_asset_context("/static/js/metrics.js"),
        },
    )


@router.get("/logs", response_class=HTMLResponse)
async def read_logs_page(request: Request):
    return templates.TemplateResponse(
        request,
        "logs.html",
        page_asset_context("/static/js/logs.js"),
    )
