import os
import time
import json
import random
import hashlib
from datetime import datetime
from celery import Celery
from sqlalchemy.orm import Session
from sqlalchemy import create_engine
from app.config import settings
from app.models.models import Job, JobStatus
from app.services.redis_service import publish_progress_sync

celery_app = Celery(
    "docpipeline",
    broker=settings.REDIS_URL,
    backend=settings.REDIS_URL,
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
)

engine = create_engine(settings.SYNC_DATABASE_URL)


def get_sync_db():
    return Session(engine)


def update_job_in_db(db: Session, job_id: str, **kwargs):
    job = db.query(Job).filter(Job.id == job_id).first()
    if job:
        for key, val in kwargs.items():
            setattr(job, key, val)
        job.updated_at = datetime.utcnow()
        db.commit()
    return job


def simulate_text_extraction(filename: str, file_path: str, file_size: int) -> str:
    """Simulate extracting text from a document."""
    ext = os.path.splitext(filename)[1].lower()
    fake_contents = {
        ".pdf": f"This is a PDF document titled '{filename}'. It contains important business information and structured data about quarterly results, project milestones, and team performance metrics.",
        ".txt": open(file_path).read()[:2000] if os.path.exists(file_path) else f"Plain text document: {filename}",
        ".docx": f"Word document '{filename}' with formatted content including headings, tables, and rich text elements describing project scope and deliverables.",
        ".csv": f"Spreadsheet data from '{filename}' with tabular records containing numerical and categorical data across multiple columns.",
        ".xlsx": f"Excel workbook '{filename}' containing financial data, charts, and pivot tables with summary statistics.",
    }
    return fake_contents.get(ext, f"Document content extracted from '{filename}' ({file_size} bytes).")


def extract_structured_fields(filename: str, text: str, file_type: str, file_size: int) -> dict:
    """Extract structured fields from document text."""
    categories = ["Report", "Invoice", "Contract", "Proposal", "Manual", "Research", "Financial", "Legal"]
    words = text.lower().split()
    word_freq: dict[str, int] = {}
    stopwords = {"the", "a", "an", "is", "in", "of", "and", "to", "for", "with", "this", "it", "that", "be"}
    for w in words:
        cleaned = w.strip(".,;:!?\"'()[]")
        if len(cleaned) > 3 and cleaned not in stopwords:
            word_freq[cleaned] = word_freq.get(cleaned, 0) + 1

    top_keywords = sorted(word_freq.items(), key=lambda x: x[1], reverse=True)[:8]
    keywords = [k for k, _ in top_keywords]

    name_base = os.path.splitext(filename)[0].replace("_", " ").replace("-", " ").title()
    doc_hash = int(hashlib.md5(filename.encode()).hexdigest(), 16)
    category = categories[doc_hash % len(categories)]

    sentences = [s.strip() for s in text.replace("\n", " ").split(".") if len(s.strip()) > 20]
    summary = ". ".join(sentences[:2]) + "." if sentences else f"Document '{filename}' processed successfully."

    return {
        "title": name_base,
        "category": category,
        "summary": summary[:500],
        "keywords": keywords,
        "file_metadata": {
            "filename": filename,
            "file_type": file_type,
            "file_size_bytes": file_size,
            "file_size_human": f"{file_size / 1024:.1f} KB" if file_size < 1024 * 1024 else f"{file_size / (1024*1024):.2f} MB",
            "processed_at": datetime.utcnow().isoformat(),
        },
        "word_count": len(words),
        "char_count": len(text),
        "language": "en",
        "confidence_score": round(random.uniform(0.82, 0.99), 3),
        "status": "extracted",
    }


@celery_app.task(bind=True, name="process_document")
def process_document(self, job_id: str):
    db = get_sync_db()
    try:
        job = db.query(Job).filter(Job.id == job_id).first()
        if not job:
            return {"error": "Job not found"}

        def publish(event: str, progress: int, message: str, stage: str):
            publish_progress_sync(job_id, event, progress, message, stage)
            update_job_in_db(db, job_id, progress=progress, current_stage=stage, status=JobStatus.processing)

        # Stage 1: Started
        publish("job_started", 5, "Job picked up by worker", "job_started")
        time.sleep(0.8)

        # Stage 2: Parsing started
        publish("document_parsing_started", 15, "Parsing document structure...", "document_parsing_started")
        time.sleep(1.2)

        # Stage 3: Parsing completed
        text = simulate_text_extraction(job.original_filename or job.filename, job.file_path, job.file_size or 0)
        publish("document_parsing_completed", 40, f"Parsed {len(text)} characters from document", "document_parsing_completed")
        time.sleep(0.8)

        # Stage 4: Extraction started
        publish("field_extraction_started", 55, "Extracting structured fields...", "field_extraction_started")
        time.sleep(1.5)

        # Stage 5: Extraction completed
        extracted = extract_structured_fields(
            job.original_filename or job.filename,
            text,
            job.file_type or "unknown",
            job.file_size or 0,
        )
        publish("field_extraction_completed", 80, f"Extracted {len(extracted)} top-level fields", "field_extraction_completed")
        time.sleep(0.6)

        # Stage 6: Storing result
        publish("final_result_stored", 95, "Storing final result in database...", "final_result_stored")
        update_job_in_db(db, job_id, extracted_data=extracted)
        time.sleep(0.4)

        # Stage 7: Completed
        publish_progress_sync(job_id, "job_completed", 100, "Processing complete!", "job_completed")
        update_job_in_db(db, job_id,
                         status=JobStatus.completed,
                         progress=100,
                         current_stage="job_completed",
                         extracted_data=extracted)

        return {"status": "completed", "job_id": job_id}

    except Exception as exc:
        error_msg = str(exc)
        publish_progress_sync(job_id, "job_failed", 0, f"Processing failed: {error_msg}", "job_failed")
        update_job_in_db(db, job_id,
                         status=JobStatus.failed,
                         error_message=error_msg,
                         current_stage="job_failed")
        raise
    finally:
        db.close()
