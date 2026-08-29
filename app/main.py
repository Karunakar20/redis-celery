from fastapi import FastAPI

from app.config import settings
from app.routers import jobs
from app.redis_client import redis_client,DEAD_LETTER_KEY
import json

app = FastAPI(
    title=settings.APP_NAME,
    description="Demo API: FastAPI producer + Celery workers, Redis as the message broker.",
    version="1.0.0",
)

app.include_router(jobs.router, prefix=settings.API_PREFIX)


@app.get("/health", tags=["health"])
def health_check():
    return {"status": "ok"}


# @app.get("/", tags=["health"])
# def root():
#     return {
#         "service": settings.APP_NAME,
#         "docs": "/docs",
#         "redis_ui": "http://localhost:8081",
#     }

@app.get("/dlq")
def get_dlq():
    tasks = redis_client.lrange(DEAD_LETTER_KEY, 0, -1)

    return {
        "count": len(tasks),
        "tasks": [
            json.loads(task)
            for task in tasks
        ]
    }
