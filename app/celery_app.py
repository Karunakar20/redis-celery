"""
Celery application instance. Both the FastAPI process (producer) and the
worker process import this same instance — the API only ever calls
`.delay()` / `.apply_async()`, it never imports task logic directly.
"""
from celery import Celery

from app.config import settings

celery_app = Celery(
    "message_broker_demo",
    broker=settings.CELERY_BROKER_URL,
    backend=settings.CELERY_RESULT_BACKEND,
    include=["app.tasks"],
)

celery_app.conf.update(
    # --- Reliability ---

    # Ack only after the task fully finishes. If the worker crashes
    # mid-task, Redis redelivers the message to another worker instead of silently losing it.
    task_acks_late=True,
    task_reject_on_worker_lost=True,

    # Pull one task at a time per worker process instead of grabbing a
    # batch up front — keeps work spread evenly instead of one worker
    # hoarding a backlog while another sits idle.
    worker_prefetch_multiplier=1,

    # --- Observability ---
    # By default, Celery has
    # PENDING
    # SUCCESS
    # FAILURE

    # To enable STARTED
    # PENDING
    # STARTED
    # SUCCESS
    task_track_started=True,
    result_expires=settings.CELERY_RESULT_EXPIRES,

    # --- Timeouts ---
    task_time_limit=settings.CELERY_TASK_TIME_LIMIT,
    task_soft_time_limit=settings.CELERY_TASK_SOFT_TIME_LIMIT,

    # --- Serialization ---
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
)
