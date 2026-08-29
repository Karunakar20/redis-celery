"""
Centralized configuration, read from environment variables (.env in dev,
real env vars in production/containers).
"""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # --- Redis connection ---
    # Default to localhost for standard local development.
    # In Docker Compose, the broker container is reachable as `redis`.
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379

    # DB 0 — Celery broker: the actual task queue (messages in transit).
    # DB 1 — Celery result backend: task state and return values (PENDING / PROGRESS / SUCCESS / FAILURE).
    # DB 2 — App-level keys: the dead_letter_queue list.
    REDIS_BROKER_DB: int = 0
    REDIS_BACKEND_DB: int = 1
    REDIS_APP_DB: int = 2

    # --- Celery ---
    CELERY_TASK_TIME_LIMIT: int = 300       # hard kill after 5 min
    CELERY_TASK_SOFT_TIME_LIMIT: int = 270  # raise SoftTimeLimitExceeded first
    CELERY_RESULT_EXPIRES: int = 3600       # keep results for 1 hour

    # --- API ---
    APP_NAME: str = "message-broker-demo"
    API_PREFIX: str = "/api/v1"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @property
    def CELERY_BROKER_URL(self) -> str:
        return f"redis://{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_BROKER_DB}"

    @property
    def CELERY_RESULT_BACKEND(self) -> str:
        return f"redis://{self.REDIS_HOST}:{self.REDIS_PORT}/{self.REDIS_BACKEND_DB}"


settings = Settings()
