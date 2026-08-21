"""A subscriber that lives inside the service, for demonstration.

This is not a test fixture — it ships. Pointing a subscription at
``/sink/flaky`` lets anyone open ``/docs``, fire one event, and watch the
attempt log fill in with widening timestamps. That is the difference between
claiming the retry logic works and showing it.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models import SinkFailureCounter, SinkMessage

router = APIRouter(prefix="/sink", tags=["demo sink"])

INTERESTING_HEADERS = (
    "x-event-id",
    "x-delivery-id",
    "x-event-type",
    "x-signature",
    "content-type",
)


async def _record(request: Request, db: AsyncSession, body: dict[str, Any]) -> None:
    headers = {
        k: v for k, v in request.headers.items() if k.lower() in INTERESTING_HEADERS
    }
    db.add(SinkMessage(headers=headers, body=body))
    await db.commit()


@router.post("", summary="Always succeeds")
async def sink(
    request: Request, body: dict[str, Any], db: AsyncSession = Depends(get_db)
) -> dict[str, str]:
    await _record(request, db, body)
    return {"status": "received"}


@router.post("/flaky", summary="Fails `fail_times` times per event, then succeeds")
async def sink_flaky(
    request: Request,
    body: dict[str, Any],
    response: Response,
    fail_times: int = Query(default=2, ge=0, le=10),
    db: AsyncSession = Depends(get_db),
) -> dict[str, str | int]:
    """Count failures per event id, so retries of one delivery share a counter.

    The count lives in the database rather than process memory because the
    free tier may restart the web process between two attempts at the same
    delivery.
    """
    event_key = request.headers.get("X-Event-Id", "anonymous")
    counter = await db.get(SinkFailureCounter, event_key)
    if counter is None:
        counter = SinkFailureCounter(event_key=event_key, failures=0)
        db.add(counter)

    if counter.failures < fail_times:
        counter.failures += 1
        await db.commit()
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "failing on purpose", "failures": counter.failures}

    await _record(request, db, body)
    return {"status": "received after retries", "failures": counter.failures}


@router.post("/always-fail", summary="Never succeeds; drives the dead-letter demo")
async def sink_always_fail(response: Response) -> dict[str, str]:
    response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    return {"status": "always fails"}


@router.get("/messages", summary="What the sink received")
async def sink_messages(db: AsyncSession = Depends(get_db)) -> list[dict[str, Any]]:
    rows = (
        (
            await db.execute(
                select(SinkMessage).order_by(SinkMessage.id.desc()).limit(50)
            )
        )
        .scalars()
        .all()
    )
    return [
        {
            "id": r.id,
            "headers": r.headers,
            "body": r.body,
            "received_at": r.received_at.isoformat(),
        }
        for r in rows
    ]
