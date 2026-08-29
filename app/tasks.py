"""
Background job definitions.

Each task demonstrates a piece of the reliability pattern:
  - send_email_task        -> retries with backoff + idempotency
  - generate_report_task   -> long-running job with progress updates
  - process_payment_task   -> strict idempotency (never double-charge)

Any task that exhausts its retries lands in Redis' `dead_letter_queue`
list via BaseTaskWithDLQ, instead of vanishing silently.
"""
import json
import logging
import random
import time

from celery import Task
from celery.utils.log import get_task_logger

from app.celery_app import celery_app
from app.redis_client import redis_client, DEAD_LETTER_KEY
from app.storage import save_report_pdf

logger = get_task_logger(__name__)


from datetime import datetime, timedelta


class BaseTaskWithDLQ(Task):

    def on_failure(self, exc, task_id, args, kwargs, einfo):

        logger.error(
            "Task %s (%s) failed permanently: %s",
            task_id,
            self.name,
            exc,
        )

        dlq_message = {
            "task_id": task_id,
            "task_name": self.name,
            "args": args,
            "kwargs": kwargs,
            "error": str(exc),
        }

        logger.info(
            "Moving task %s to DLQ: %s",
            task_id,
            DEAD_LETTER_KEY,
        )

        redis_client.rpush(
            DEAD_LETTER_KEY,
            json.dumps(dlq_message),
        )

        super().on_failure(
            exc,
            task_id,
            args,
            kwargs,
            einfo,
        )


def generate_report(report_id: str, rows_count: int | None = None, progress_callback=None):
    """Backward-compatible wrapper: keep signature but allow report_id to be an object in some paths."""
    """Shared report generation logic for both synchronous and Celery-backed execution.

    Produces deterministic fake tabular data (rows) and a small summary so the
    demo can show actual report contents. The RNG is seeded from the report_id
    so repeating the same id returns the same fake data. If the Faker library
    is available it will be used to generate richer fake data; otherwise a
    lightweight RNG-based generator is used.
    """
    total_steps = 5
    for step in range(1, total_steps + 1):
        time.sleep(1)
        if progress_callback is not None:
            progress_callback(step, total_steps)
        logger.info("Report %s: step %s/%s", report_id, step, total_steps)

    # Deterministic random generator based on report_id so demo outputs are repeatable
    rng_seed = abs(hash(report_id)) & 0xFFFFFFFF
    rng = random.Random(rng_seed)

    # Pick rows_count: explicit param overrides, otherwise choose a moderate random size
    if rows_count is None:
        rows_count = rng.randint(100, 300)

    # Try to use Faker if installed for more realistic bulk data
    try:
        from faker import Faker

        fake = Faker()
        fake.seed_instance(rng_seed)
        use_faker = True
    except Exception:
        use_faker = False

    if use_faker:
        rows = []
        total_amount = 0.0
        base_date = datetime.utcnow()
        for i in range(rows_count):
            name = fake.name()
            amount = round(fake.pyfloat(left_digits=4, right_digits=2, positive=True, min_value=5, max_value=2000), 2)
            date = fake.date_between(start_date='-90d', end_date='today').isoformat()
            row = {"id": f"row-{i+1}", "name": name, "amount": amount, "date": date}
            rows.append(row)
            total_amount += amount
    else:
        # Generate a fake set of rows (e.g., transactions or metrics)
        first_names = [
            "Alex", "Taylor", "Jordan", "Casey", "Riley", "Morgan", "Jamie", "Drew",
            "Chris", "Pat", "Sam", "Robin", "Sydney", "Avery", "Quinn", "Parker",
            "Rowan", "Blake", "Cameron", "Dakota", "Finley", "Hayden", "Kendall", "Logan",
            "Micah", "Nico", "Noel", "Payton", "Reese", "Remy", "Shawn", "Skyler",
            "Toni", "Val", "Zion", "Elliot", "Evan", "Ira", "Jesse", "Kai",
            "Lane", "Luca", "Marley", "Mason", "Nolan", "Oakley", "Owen", "Phoenix",
            "River", "Rory", "Sage", "Terry", "Tony", "West", "Wyatt", "Zane",
            "Isla", "Maya", "Luna", "Nia", "Zoe", "Chloe", "Ella", "Mila",
            "Olivia", "Emma", "Ava", "Sophia", "Amelia", "Harper", "Evelyn", "Abigail",
            "Madison", "Scarlett", "Victoria", "Aria", "Layla", "Hannah", "Grace", "Lily",
            "Brooklyn", "Camila", "Penelope", "Riley", "Claire", "Addison", "Audrey", "Ariana"
        ]

        last_names = [
            "Smith", "Johnson", "Lee", "Brown", "Garcia", "Martinez", "Wilson", "Anderson",
            "Thomas", "Taylor", "Moore", "Jackson", "Martin", "White", "Harris", "Thompson",
            "Robinson", "Clark", "Rodriguez", "Lewis", "Lee", "Walker", "Hall", "Allen",
            "Young", "King", "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores",
            "Green", "Adams", "Nelson", "Baker", "Hall", "Rivera", "Campbell", "Mitchell",
            "Carter", "Roberts", "Gomez", "Phillips", "Evans", "Turner", "Diaz", "Parker",
            "Cruz", "Edwards", "Collins", "Reyes", "Stewart", "Morris", "Morales", "Murphy",
            "Cook", "Rogers", "Gutierrez", "Ortiz", "Morgan", "Cooper", "Peterson", "Bailey",
            "Reed", "Kelly", "Howard", "Ramos", "Kim", "Cox", "Ward", "Richardson",
            "Watson", "Brooks", "Chavez", "Wood", "James", "Bennett", "Gray", "Mendoza"
        ]

        rows = []
        base_date = datetime.utcnow()

        total_amount = 0.0
        for i in range(rows_count):
            name = f"{rng.choice(first_names)} {rng.choice(last_names)}"
            amount = round(rng.uniform(10.0, 500.0), 2)
            days_ago = rng.randint(0, 90)
            date = (base_date - timedelta(days=days_ago)).date().isoformat()
            row = {"id": f"row-{i+1}", "name": name, "amount": amount, "date": date}
            rows.append(row)
            total_amount += amount

    summary = {
        "report_id": report_id,
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "rows_count": len(rows),
        "total_amount": round(total_amount, 2),
        "average_amount": round(total_amount / len(rows), 2) if rows else 0,
    }

    return {"status": "completed", "report_id": report_id, "summary": summary, "rows": rows}

def convert_report_to_pdf(report_id: str, report: dict | None = None, progress_callback=None):
    """Generate a PDF bytes blob for the provided report.

    Uses reportlab if available for a readable PDF; otherwise builds a
    minimal valid PDF in pure Python so the output is always a real PDF.
    Returns dict with filename, size_bytes, content (bytes).
    """
    time.sleep(1)
    if progress_callback is not None:
        progress_callback(6, 7)

    filename = f"{report_id}.pdf"

    # First try reportlab for nicer output
    try:
        from reportlab.lib.pagesizes import letter
        from reportlab.pdfgen import canvas
        import io

        buffer = io.BytesIO()
        c = canvas.Canvas(buffer, pagesize=letter)
        width, height = letter
        y = height - 40

        c.setFont("Helvetica-Bold", 14)
        c.drawString(40, y, f"Report: {report_id}")
        y -= 24
        c.setFont("Helvetica", 10)
        generated_at = report.get("summary", {}).get("generated_at") if report else None
        if generated_at:
            c.drawString(40, y, f"Generated at: {generated_at}")
            y -= 18

        # Summary
        if report and "summary" in report:
            summary = report["summary"]
            c.drawString(40, y, f"Rows: {summary.get('rows_count')}  Total: {summary.get('total_amount')}")
            y -= 18

        c.drawString(40, y, "")
        y -= 12

        # Table header
        c.setFont("Helvetica-Bold", 10)
        c.drawString(40, y, "ID")
        c.drawString(120, y, "Name")
        c.drawString(360, y, "Amount")
        c.drawString(460, y, "Date")
        y -= 14
        c.setFont("Helvetica", 9)

        rows = report.get("rows", []) if report else []
        for row in rows:
            if y < 50:
                c.showPage()
                y = height - 40
            c.drawString(40, y, str(row.get("id")))
            c.drawString(120, y, str(row.get("name"))[:30])
            c.drawRightString(420, y, f"{row.get('amount'):.2f}")
            c.drawString(460, y, str(row.get("date")))
            y -= 12

        c.showPage()
        c.save()
        buffer.seek(0)
        content = buffer.read()
        return {"filename": filename, "size_bytes": len(content), "content": content}
    except Exception:
        # Minimal PDF builder (no external deps, e.g. reportlab not installed).
        # Paginates across as many pages as needed so large reports (hundreds
        # or thousands of rows) aren't silently truncated to whatever fits
        # on a single page.
        def _escape(s: str) -> str:
            return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")

        lines = []
        if report and "summary" in report:
            summary = report["summary"]
            lines.append(f"Report: {report_id}")
            lines.append(f"Generated at: {summary.get('generated_at')}")
            lines.append(f"Rows: {summary.get('rows_count')}  Total: {summary.get('total_amount')}")
            lines.append("")
        else:
            lines.append(f"Report: {report_id}")

        # include ALL rows (paginated below), not just the first 100
        rows = report.get("rows", []) if report else []
        for r in rows:
            lines.append(f"{r.get('id')} | {r.get('name')} | {r.get('amount'):.2f} | {r.get('date')}")

        # --- paginate lines into pages of TOP_Y..MIN_Y with LINE_HEIGHT spacing ---
        TOP_Y = 750
        MIN_Y = 40
        LINE_HEIGHT = 14

        pages_lines: list[list[str]] = []
        current: list[str] = []
        y = TOP_Y
        for line in lines:
            if y < MIN_Y:
                pages_lines.append(current)
                current = []
                y = TOP_Y
            current.append(line)
            y -= LINE_HEIGHT
        if current:
            pages_lines.append(current)
        if not pages_lines:
            pages_lines = [[]]

        num_pages = len(pages_lines)

        # --- object id layout ---
        # 1: catalog, 2: pages tree, 3: font
        # for each page i (0-indexed): page obj = 4 + 2*i, content obj = 5 + 2*i
        FONT_OBJ = 3
        page_obj_id = lambda i: 4 + 2 * i
        content_obj_id = lambda i: 5 + 2 * i

        objs: list[bytes] = [b"", b"", b""]  # placeholders for objs 1-3, filled below

        kids = " ".join(f"{page_obj_id(i)} 0 R" for i in range(num_pages))
        objs[0] = b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n"
        objs[1] = (
            b"2 0 obj\n<< /Type /Pages /Kids [%s] /Count %d >>\nendobj\n"
            % (kids.encode("utf-8"), num_pages)
        )
        objs[2] = b"3 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n"

        for i, page_lines in enumerate(pages_lines):
            content_lines = []
            py = TOP_Y
            for line in page_lines:
                esc = _escape(line)
                content_lines.append(f"BT /F1 10 Tf 40 {py} Td ({esc}) Tj ET")
                py -= LINE_HEIGHT
            content_stream = "\n".join(content_lines).encode("utf-8")

            objs.append(
                b"%d 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                b"/Resources << /Font << /F1 %d 0 R >> >> /Contents %d 0 R >>\nendobj\n"
                % (page_obj_id(i), FONT_OBJ, content_obj_id(i))
            )
            objs.append(
                b"%d 0 obj\n<< /Length %d >>\nstream\n"
                % (content_obj_id(i), len(content_stream))
                + content_stream
                + b"\nendstream\nendobj\n"
            )

        # assemble full PDF with xref
        parts = [b"%PDF-1.4\n"]
        offsets = []
        for o in objs:
            offsets.append(len(b"".join(parts)))
            parts.append(o)
        body = b"".join(parts)
        xref_offset = len(body)
        xref = [b"xref\n0 %d\n" % (len(objs) + 1), b"0000000000 65535 f \n"]
        for off in offsets:
            xref.append(b"%010d 00000 n \n" % off)
        trailer = b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objs) + 1, xref_offset)
        pdf = body + b"".join(xref) + trailer
        return {"filename": filename, "size_bytes": len(pdf), "content": pdf}

def send_email(
    to: str,
    subject: str,
    body: str,
    attachment: dict | None = None,
    allow_transient_failures: bool = False,
    progress_callback=None,
):
    """Shared email sending simulation for direct and task-driven flows."""
    logger.info("Sending email to %s", to)
    time.sleep(2)
    if allow_transient_failures and random.random() < 0.2:
        raise ConnectionError("Simulated email provider timeout")

    if progress_callback is not None:
        progress_callback(7, 7)

    return {
        "status": "sent",
        "to": to,
        "subject": subject,
        "body": body,
        "attachment": {
            "filename": attachment["filename"],
            "size_bytes": attachment["size_bytes"],
        }
        if attachment is not None
        else None,
    }

def generate_report_pdf_and_email(
    report_id: str,
    to: str,
    subject: str,
    body: str,
    rows_count: int | None = None,
    allow_transient_failures: bool = False,
    progress_callback=None,
):
    report = generate_report(report_id, rows_count=rows_count, progress_callback=progress_callback)
    pdf = convert_report_to_pdf(report_id, progress_callback=progress_callback)
    email_result = send_email(
        to,
        subject,
        body,
        attachment=pdf,
        allow_transient_failures=allow_transient_failures,
        progress_callback=progress_callback,
    )
    return {
        "status": "completed",
        "report_id": report_id,
        "pdf": {"filename": pdf["filename"], "size_bytes": pdf["size_bytes"]},
        "email": email_result,
    }


# @celery_app.task(
#     bind=True,
#     base=BaseTaskWithDLQ,
#     name="app.tasks.generate_report_task",
#     autoretry_for=(Exception,),
#     max_retries=2,
#     retry_backoff=True,
#     retry_backoff=10,
#     retry_jitter=False, 
# )

@celery_app.task(
    bind=True,
    base=BaseTaskWithDLQ,
    name="app.tasks.generate_report_task",
    max_retries=2,
)
def generate_report_task(self, report_id: str, rows_count: int | None = None):
    """
    Simulates a multi-step report generation job and reports progress back
    via Celery's state updates, so the API can expose it to the client
    while the client polls GET /api/v1/jobs/report/{task_id}/status.

    After the report data is generated, it's also converted to a PDF and
    written to the shared `generated_reports/` volume under the task id.
    That's the ONLY place the finished PDF lives — the download endpoint
    just checks for this file, no Redis lookups involved, so once this
    task finishes the download is effectively instant.
    """
    report = generate_report(
        report_id,
        rows_count=rows_count,
        progress_callback=lambda step, total: self.update_state(
            state="PROGRESS", meta={"current": step, "total": total}
        ),
    )

    try:
        pdf = convert_report_to_pdf(report_id, report=report)
        out_path = save_report_pdf(self.request.id, pdf["content"])
        report["pdf_path"] = str(out_path)
        report["pdf_size_bytes"] = pdf.get("size_bytes", len(pdf["content"]))
    except Exception:
        logger.exception("Failed to generate/store PDF for report %s", report_id)
        raise

    return report

@celery_app.task(
    bind=True,
    base=BaseTaskWithDLQ,
    name="app.tasks.test_dlq_task",
    max_retries=2,
)
def test_dlq_task(self):

    logger.info(
        "DLQ test task running. task_id=%s retry=%s",
        self.request.id,
        self.request.retries,
    )

    try:
        raise Exception("Intentional failure for DLQ testing")

    except Exception as exc:

        if self.request.retries < self.max_retries:
            raise self.retry(
                exc=exc,
                countdown=2,
            )

        raise