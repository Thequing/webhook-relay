"""What the worker process sees at boot.

Every other test in this suite calls ``perform_delivery`` and ``_recover``
directly, and the web process reaches ``app.tasks`` through a lazy import
inside ``enqueue_delivery``. Neither path exercises Celery's own module
loading, so a worker that boots with an empty task registry -- and rejects
every message beat and the web process publish -- would pass the entire rest
of the suite.
"""

from __future__ import annotations

from app.celery_app import celery_app

EXPECTED_TASKS = {"app.tasks.deliver", "app.tasks.recover_stalled"}


def test_the_worker_registers_every_task() -> None:
    """``import_default_modules`` is what the worker calls on startup."""
    celery_app.loader.import_default_modules()

    assert set(celery_app.tasks) >= EXPECTED_TASKS


def test_beat_only_schedules_tasks_that_exist() -> None:
    """A schedule entry naming an unregistered task fails silently at runtime."""
    celery_app.loader.import_default_modules()

    scheduled = {entry["task"] for entry in celery_app.conf.beat_schedule.values()}
    assert scheduled
    assert set(celery_app.tasks) >= scheduled
