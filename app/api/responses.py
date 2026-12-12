import gzip
import hashlib

from fastapi import Request, Response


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
