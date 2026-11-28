from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from app.core.scheduler_config import _env_int
from app.static_assets import get_templates, page_asset_context

router = APIRouter()
templates = get_templates()


@router.get("/leaderboard", response_class=HTMLResponse)
async def read_leaderboard_page(request: Request):
    leaderboard_hour = _env_int("LEADERBOARD_ALERT_HOUR", 7, minimum=0) % 24
    leaderboard_minute = _env_int("LEADERBOARD_ALERT_MINUTE", 30, minimum=0) % 60
    rebound_hour = _env_int("MARKET_SNAPSHOT_HOUR", 7, minimum=0) % 24
    rebound_minute = _env_int("MARKET_SNAPSHOT_MINUTE", 0, minimum=0) % 60
    assets = page_asset_context("/static/js/leaderboard.js")

    return templates.TemplateResponse(
        request,
        "leaderboard.html",
        {
            "leaderboard_snapshot_time_label": f"{leaderboard_hour:02d}:{leaderboard_minute:02d}",
            "rebound_snapshot_time_label": f"{rebound_hour:02d}:{rebound_minute:02d}",
            **assets,
            # Keep legacy leaderboard_* keys for templates that have not switched to dark_css_url/page_js_url yet.
            "leaderboard_css_url": assets["dark_css_url"],
            "leaderboard_js_url": assets["page_js_url"],
        },
    )
