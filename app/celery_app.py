"""Celery application and its delivery-safety configuration."""

from celery import Celery

from app.config import settings

celery_app = Celery("webhook_relay", broker=settings.redis_url)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_backend=None,
    timezone="UTC",
    enable_utc=True,
    # Do not acknowledge a task until it has finished. If the worker is killed
    # mid-delivery the broker redelivers it, rather than losing the work.
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    # One in-flight task per worker process; deliveries are I/O bound and
    # prefetching would strand queued work behind a slow subscriber.
    worker_prefetch_multiplier=1,
    beat_schedule={
        "recover-stalled-deliveries": {
            "task": "app.tasks.recover_stalled",
            "schedule": 60.0,
        }
    },
)
