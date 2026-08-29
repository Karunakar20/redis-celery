"""
A plain redis-py client, separate from Celery's own broker/backend
connections. Used for app-level concerns: idempotency keys and the
dead-letter list.
"""
import redis

from app.config import settings

redis_client = redis.Redis(
    host=settings.REDIS_HOST,
    port=settings.REDIS_PORT,
    db=settings.REDIS_APP_DB,
    decode_responses=True,
)

DEAD_LETTER_KEY = "dead_letter_queue"
