import os
from contextlib import asynccontextmanager

from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.balance_api import router as balance_api_router
from app.api.crash_risk_api import router as crash_risk_api_router
from app.api.leaderboard_api import router as leaderboard_api_router
from app.api.positions_api import router as positions_api_router
from app.api.rebound_api import router as rebound_api_router
from app.api.system_api import router as system_api_router
from app.api.trades_api import router as trades_api_router
from app.api.watchnotes_api import router as watchnotes_api_router
from app.core.application_context import ApplicationContext
from app.core.metrics import log_api_metric, measure_ms
from app.logger import logger
from app.routes.crash_risk import router as crash_risk_router
from app.routes.leaderboard import router as leaderboard_router
from app.routes.system import router as system_router
from app.scheduler import get_scheduler, should_start_scheduler
from app.static_assets import PROJECT_ROOT
from app.user_stream import BinanceUserDataStream

load_dotenv()

scheduler = None
user_stream = None
API_METRIC_LOG_ENABLED = os.getenv("ENABLE_API_METRIC_LOG", "0").strip().lower() in ("1", "true", "yes")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global scheduler, user_stream

    context = ApplicationContext.create()
    app.state.context = context
    should_start, reason = should_start_scheduler()
    if should_start:
        api_key = os.getenv("BINANCE_API_KEY")
        scheduler = get_scheduler(db=context.db)
        scheduler.start()
        app.state.scheduler = scheduler
        logger.info("定时任务调度器已启动")

        enable_user_stream = os.getenv("ENABLE_USER_STREAM", "0").lower() in ("1", "true", "yes")
        if enable_user_stream:
            user_stream = BinanceUserDataStream(
                api_key=api_key,
                db=context.db,
                processor=scheduler.processor,
            )
            user_stream.start()
            app.state.user_stream = user_stream
        else:
            app.state.user_stream = None
    else:
        app.state.scheduler = None
        if reason == "missing_api_keys":
            logger.warning("未配置API密钥，定时任务未启动")
        elif reason == "multi_worker_unsupported":
            logger.warning(
                "检测到多worker部署(WEB_CONCURRENCY/UVICORN_WORKERS > 1)，"
                "为避免重复调度已禁用内置scheduler。"
                "如需强制启用请设置 SCHEDULER_ALLOW_MULTI_WORKER=1。"
            )

    try:
        yield
    finally:
        if scheduler:
            scheduler.stop()
            logger.info("定时任务调度器已停止")
        app.state.scheduler = None
        if user_stream:
            user_stream.stop()
        app.state.user_stream = None
        app.state.context = None


app = FastAPI(title="Zero Gravity Dashboard", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(PROJECT_ROOT / "static")), name="static")
app.state.scheduler = None
app.state.context = None

# ApexCharts dynamically creates <style type="text/css"> elements via document.createElement("style"),
# and chart/progress widgets use inline style attributes, so style-src allows 'unsafe-inline'
# while script-src stays strictly 'self'.
CONTENT_SECURITY_POLICY = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "font-src 'self'; "
    "img-src 'self' data:; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'self'; "
    "frame-ancestors 'none'"
)


class ResponseHeadersMiddleware:
    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        async def send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers.setdefault("X-Content-Type-Options", "nosniff")
                headers.setdefault("X-Frame-Options", "DENY")
                headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
                headers.setdefault("Content-Security-Policy", CONTENT_SECURITY_POLICY)
                if scope["path"].startswith("/static/") and message["status"] == 200:
                    version = Request(scope).query_params.get("v")
                    if version and version != "0":
                        headers.setdefault("Cache-Control", "public, max-age=86400, immutable")
                    else:
                        headers.setdefault("Cache-Control", "public, max-age=3600")
                    headers.setdefault("Vary", "Accept-Encoding")
            await send(message)

        await self.app(scope, receive, send_with_headers)


app.add_middleware(ResponseHeadersMiddleware)

if API_METRIC_LOG_ENABLED:
    @app.middleware("http")
    async def request_metrics_middleware(request: Request, call_next):
        if request.url.path == "/api/logs":
            return await call_next(request)

        response = None
        with measure_ms("api.request", path=request.url.path, method=request.method) as snapshot:
            try:
                response = await call_next(request)
                return response
            finally:
                status_code = response.status_code if response is not None else 500
                log_api_metric(
                    path=request.url.path,
                    method=request.method,
                    status_code=status_code,
                    snapshot=snapshot,
                )


app.add_middleware(GZipMiddleware, minimum_size=1000, compresslevel=1)

app.include_router(system_router)
app.include_router(leaderboard_router)
app.include_router(crash_risk_router)
app.include_router(system_api_router)
app.include_router(trades_api_router)
app.include_router(crash_risk_api_router)
app.include_router(leaderboard_api_router)
app.include_router(positions_api_router)
app.include_router(watchnotes_api_router)
app.include_router(rebound_api_router)
app.include_router(balance_api_router)
