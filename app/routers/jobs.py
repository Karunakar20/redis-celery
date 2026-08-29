from time import perf_counter
import io

from celery.result import AsyncResult
from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse, StreamingResponse

from app.celery_app import celery_app
from app.schemas import ReportJobRequest, JobEnqueuedResponse
from app.storage import report_pdf_path
from app.tasks import generate_report, generate_report_task, convert_report_to_pdf,test_dlq_task

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post("/report", response_model=JobEnqueuedResponse, status_code=202)
def enqueue_report(payload: ReportJobRequest):
    """Enqueue report generation as a background Celery job. Returns immediately with a task id."""
    task = generate_report_task.delay(report_id=payload.report_id, rows_count=payload.rows)
    return JobEnqueuedResponse(task_id=task.id)


@router.post("/report/no-celery")
def generate_report_direct(payload: ReportJobRequest):
    """Synchronous report generation without Celery.

    This deliberately BLOCKS the request until the report + PDF are fully
    built (~6s for the demo's simulated work), then returns the PDF
    directly. This is the "slow" half of the demo: the caller pays the
    full generation time on every single call.
    """
    start = perf_counter()
    report = generate_report(payload.report_id, rows_count=payload.rows)
    pdf = convert_report_to_pdf(payload.report_id, report=report)
    duration_ms = int((perf_counter() - start) * 1000)

    return StreamingResponse(
        io.BytesIO(pdf["content"]),
        media_type="application/pdf",
        headers={
            "Content-Disposition": f"attachment; filename=\"{pdf['filename']}\"",
            "X-Report-Duration-MS": str(duration_ms),
        },
    )


@router.get("/report/{task_id}/status")
def report_status(task_id: str):
    """Poll the state of a Celery-backed report job: PENDING/STARTED/PROGRESS/SUCCESS/FAILURE."""
    result = AsyncResult(task_id, app=celery_app)
    body = {"task_id": task_id, "state": result.state}
    if result.state == "PROGRESS" and isinstance(result.info, dict):
        body["progress"] = result.info
    elif result.state == "FAILURE":
        body["error"] = str(result.info)
    return body


@router.get("/report/{task_id}/download")
def download_report_pdf(task_id: str):
    """Download the PDF produced by a background (Celery) task.

    The worker writes the finished PDF straight to the shared
    generated_reports/ volume as {task_id}.pdf -- the API and worker
    containers both mount that same folder, so this is just a single
    filesystem check. No Redis lookups, no on-the-fly regeneration, so
    once the task has finished this responds in milliseconds.

    Returns 404 if the task hasn't finished (or doesn't exist) yet -- use
    GET /report/{task_id}/status to check first, or poll this endpoint.
    """
    path = report_pdf_path(task_id)
    if not path.exists():
        raise HTTPException(
            status_code=404,
            detail="PDF not ready yet (or unknown task id). Check /report/{task_id}/status.",
        )
    return FileResponse(path=str(path), media_type="application/pdf", filename=f"{task_id}.pdf")


@router.post("/test-dlq", status_code=202)
def test_dlq():
    task = test_dlq_task.delay()

    return {
        "status": True,
        "message": "DLQ test task submitted",
        "task_id": task.id,
    }