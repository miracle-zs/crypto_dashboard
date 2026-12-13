import gzip
import hashlib
from collections.abc import Callable

from fastapi import Request, Response

from app.core.async_utils import run_in_thread
from app.core.read_model import get_read_model


class SnapshotResponse:
    """Keep validated JSON and its validator together across requests."""

    def __init__(self, body: bytes, *, total: int | None = None):
        self.body = body
        self.compressed = gzip.compress(body, compresslevel=1) if len(body) >= 1000 else None
        digest = hashlib.sha256(body).hexdigest()
        self.headers = {
            "ETag": f'W/"{digest}-{total}"',
            "Cache-Control": "private, no-cache",
            "Vary": "Accept-Encoding",
        }
        if total is not None:
            self.headers["X-Total-Count"] = str(total)

    def response(self, request: Request) -> Response:
        if request.headers.get("if-none-match") == self.headers["ETag"]:
            return Response(status_code=304, headers=self.headers)
        encodings = request.headers.get("accept-encoding", "").lower().split(",")
        if self.compressed is not None and any(e.strip() == "gzip" for e in encodings):
            return Response(self.compressed, media_type="application/json", headers={**self.headers, "Content-Encoding": "gzip"})
        return Response(self.body, media_type="application/json", headers=self.headers)


async def cached_snapshot_response(
    request: Request,
    key: str | None,
    load: Callable[[], SnapshotResponse],
    *,
    max_age_seconds: float | None = 120.0,
) -> Response:
    if key is None:
        snapshot = await run_in_thread(load)
    else:
        model = get_read_model()
        snapshot = model.get(key, max_age_seconds=max_age_seconds)
        if snapshot is None:
            snapshot = await run_in_thread(model.get_or_load, key, load, max_age_seconds=max_age_seconds)
    return snapshot.response(request)


async def cached_async_snapshot_response(
    request: Request,
    key: str | None,
    load: Callable[[], object],
    *,
    max_age_seconds: float | None = 120.0,
) -> Response:
    if key is None:
        snapshot = await load()
    else:
        model = get_read_model()
        snapshot = model.get(key, max_age_seconds=max_age_seconds)
        if snapshot is None:
            snapshot = await model.get_or_load_async(key, load, max_age_seconds=max_age_seconds)
    return snapshot.response(request)
