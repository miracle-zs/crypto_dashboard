from fastapi import Request

from app.database import Database


async def get_db(request: Request) -> Database:
    """Expose the database owned by this FastAPI application's lifespan."""
    context = getattr(request.app.state, "context", None)
    if context is None:
        raise RuntimeError("application context is not initialized")
    return context.db
