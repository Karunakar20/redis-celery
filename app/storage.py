"""
Deterministic, filesystem-based storage for generated report PDFs.

Both the API container and the worker container mount the SAME host folder
at the SAME path (see docker-compose.yml -> ./generated_reports), so a file
written by the worker is immediately visible to the API process. No Redis
round-trip or path bookkeeping needed to find it again.

Using Path(__file__) instead of os.getcwd() also means this works the same
whether you run everything in Docker or locally with `uvicorn`/`celery`
launched from different terminals.
"""
from pathlib import Path

REPORTS_DIR = Path(__file__).resolve().parent.parent / "generated_reports"


def report_pdf_path(task_id: str) -> Path:
    """Absolute path where the PDF for a given task/report id is stored."""
    return REPORTS_DIR / f"{task_id}.pdf"


def save_report_pdf(task_id: str, content: bytes) -> Path:
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    path = report_pdf_path(task_id)
    path.write_bytes(content)
    return path
