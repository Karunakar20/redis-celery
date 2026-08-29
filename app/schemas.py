from typing import Any, Optional

from pydantic import BaseModel, Field


class ReportJobRequest(BaseModel):
    report_id: str = Field(..., min_length=1)
    rows: Optional[int] = Field(1000, ge=1, le=200000)


class JobEnqueuedResponse(BaseModel):
    task_id: str
    status: str = "queued"


class JobDirectResponse(BaseModel):
    status: str = "completed"
    duration_ms: int
    result: Any
