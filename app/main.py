"""FastAPI application factory and route registration."""

from fastapi import FastAPI

from app.config import settings
from app.errors import register_exception_handlers
from app.routers import deliveries, events, sink, subscriptions

app = FastAPI(
    title=settings.project_name,
    description=(
        "Accepts events over HTTP and delivers them to subscriber URLs with "
        "retries, HMAC signing, and an inspectable dead-letter queue."
    ),
    version="0.1.0",
)

register_exception_handlers(app)

app.include_router(subscriptions.router)
app.include_router(events.router)
app.include_router(deliveries.router)
app.include_router(sink.router)


@app.get("/health", tags=["meta"])
async def health() -> dict[str, str]:
    return {"status": "ok"}
