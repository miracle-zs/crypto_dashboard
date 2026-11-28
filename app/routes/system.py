import os

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from app.static_assets import static_asset_url

router = APIRouter()
templates = Jinja2Templates(directory="templates")


def _time_label(hour_env: str, minute_env: str, default_hour: int, default_minute: int) -> str:
    try:
        hour = int(os.getenv(hour_env, str(default_hour)))
    except ValueError:
        hour = default_hour
    try:
        minute = int(os.getenv(minute_env, str(default_minute)))
    except ValueError:
        minute = default_minute
    return f"{hour % 24:02d}:{minute % 60:02d}"


@router.get("/", response_class=HTMLResponse)
async def read_root(request: Request):
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "tailwind_css_url": static_asset_url("/static/css/tailwind.css"),
            "lucide_js_url": static_asset_url("/static/vendor/lucide.min.js"),
            "apexcharts_js_url": static_asset_url("/static/vendor/apexcharts.min.js"),
            "dark_css_url": static_asset_url("/static/dark-unified.css"),
            "common_js_url": static_asset_url("/static/js/common.js"),
            "page_js_url": static_asset_url("/static/js/index-dashboard.js"),
        },
    )


@router.get("/live-monitor", response_class=HTMLResponse)
async def read_live_monitor(request: Request):
    return templates.TemplateResponse(
        request,
        "live_monitor.html",
        {
            "noon_loss_check_time_label": _time_label("NOON_LOSS_CHECK_HOUR", "NOON_LOSS_CHECK_MINUTE", 11, 50),
            "noon_review_time_label": _time_label("NOON_REVIEW_HOUR", "NOON_REVIEW_MINUTE", 23, 2),
            "tailwind_css_url": static_asset_url("/static/css/tailwind.css"),
            "lucide_js_url": static_asset_url("/static/vendor/lucide.min.js"),
            "apexcharts_js_url": static_asset_url("/static/vendor/apexcharts.min.js"),
            "dark_css_url": static_asset_url("/static/dark-unified.css"),
            "common_js_url": static_asset_url("/static/js/common.js"),
            "page_js_url": static_asset_url("/static/js/live-monitor.js"),
        },
    )


@router.get("/metrics", response_class=HTMLResponse)
async def read_metrics(request: Request):
    return templates.TemplateResponse(
        request,
        "metrics.html",
        {
            "noon_loss_check_time_label": _time_label("NOON_LOSS_CHECK_HOUR", "NOON_LOSS_CHECK_MINUTE", 11, 50),
            "tailwind_css_url": static_asset_url("/static/css/tailwind.css"),
            "lucide_js_url": static_asset_url("/static/vendor/lucide.min.js"),
            "dark_css_url": static_asset_url("/static/dark-unified.css"),
            "common_js_url": static_asset_url("/static/js/common.js"),
            "page_js_url": static_asset_url("/static/js/metrics.js"),
        },
    )


@router.get("/logs", response_class=HTMLResponse)
async def read_logs_page(request: Request):
    return templates.TemplateResponse(
        request,
        "logs.html",
        {
            "tailwind_css_url": static_asset_url("/static/css/tailwind.css"),
            "lucide_js_url": static_asset_url("/static/vendor/lucide.min.js"),
            "dark_css_url": static_asset_url("/static/dark-unified.css"),
            "common_js_url": static_asset_url("/static/js/common.js"),
        },
    )

