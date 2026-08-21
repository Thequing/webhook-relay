"""The seam between the web process and the worker.

Ingest depends on this module rather than on Celery directly, so the request
path can be tested without a broker and the task import stays lazy — importing
``app.tasks`` at module scope would pull the worker's sync engine into the web
process at startup.
"""

from __future__ import annotations


def enqueue_delivery(delivery_id: int, *, countdown: float = 0.0) -> None:
    """Schedule one delivery attempt, optionally after a delay."""
    from app.tasks import deliver

    deliver.apply_async(args=[delivery_id], countdown=countdown)
