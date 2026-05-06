import os
import uuid
import asyncio
import json
from typing import AsyncGenerator
from fastapi import APIRouter, UploadFile, File, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.services.database import get_db
from app.services.job_service import (
    create_job_for_document, list_jobs, get_job,
    update_reviewed_data, finalize_job,
    export_job_json, export_job_csv,
)
from app.services.redis_service import get_async_redis
from app.schemas.schemas import JobBase, JobList, ReviewedDataUpdate
from app.models.models import JobStatus
from app.config import settings
from app.workers.tasks import process_document

router = APIRouter(prefix="/api")

os.makedirs(settings.UPLOAD_DIR, exist_ok=True)

ALLOWED_TYPES = {
    "application/pdf", "text/plain", "text/csv",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/msword", "application/json",
}


@router.post("/upload")
async def upload_documents(
    files: list[UploadFile] = File(...),
    db: AsyncSession = Depends(get_db),
):
    results = []
    for file in files:
        content = await file.read()
        file_size = len(content)
        ext = os.path.splitext(file.filename or "file")[1] or ".bin"
        unique_name = f"{uuid.uuid4()}{ext}"
        file_path = os.path.join(settings.UPLOAD_DIR, unique_name)

        with open(file_path, "wb") as f:
            f.write(content)

        file_type = file.content_type or "application/octet-stream"
        job = await create_job_for_document(
            db=db,
            filename=unique_name,
            original_filename=file.filename or unique_name,
            file_type=file_type,
            file_size=file_size,
            file_path=file_path,
        )

        task = process_document.delay(str(job.id))
        job.celery_task_id = task.id
        await db.commit()

        results.append({"job_id": str(job.id), "filename": file.filename, "status": "queued"})

    return {"uploaded": len(results), "jobs": results}


@router.get("/jobs", response_model=JobList)
async def get_jobs(
    search: str | None = Query(None),
    status: str | None = Query(None),
    sort_by: str = Query("created_at"),
    sort_order: str = Query("desc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    jobs, total = await list_jobs(db, search, status, sort_by, sort_order, page, page_size)
    return JobList(jobs=[JobBase.model_validate(j) for j in jobs], total=total)


@router.get("/jobs/{job_id}", response_model=JobBase)
async def get_job_detail(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await get_job(db, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return JobBase.model_validate(job)


@router.get("/jobs/{job_id}/events")
async def stream_job_events(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await get_job(db, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    async def event_generator() -> AsyncGenerator[str, None]:
        r = await get_async_redis()
        pubsub = r.pubsub()
        await pubsub.subscribe(f"job_progress:{job_id}")

        # Send current state immediately
        current_job = await get_job(db, job_id)
        if current_job:
            initial = json.dumps({
                "job_id": job_id,
                "event": current_job.current_stage,
                "progress": current_job.progress,
                "message": f"Current stage: {current_job.current_stage}",
                "stage": current_job.current_stage,
            })
            yield f"data: {initial}\n\n"

        if current_job and current_job.status in (JobStatus.completed, JobStatus.failed, JobStatus.finalized):
            await pubsub.unsubscribe(f"job_progress:{job_id}")
            await pubsub.aclose()
            return

        try:
            timeout = 300
            elapsed = 0
            while elapsed < timeout:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message["type"] == "message":
                    yield f"data: {message['data']}\n\n"
                    data = json.loads(message["data"])
                    if data.get("event") in ("job_completed", "job_failed"):
                        break
                else:
                    yield ": keepalive\n\n"
                    elapsed += 1
        finally:
            await pubsub.unsubscribe(f"job_progress:{job_id}")
            await pubsub.aclose()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


@router.post("/jobs/{job_id}/retry")
async def retry_job(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await get_job(db, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status != JobStatus.failed:
        raise HTTPException(status_code=400, detail="Only failed jobs can be retried")

    job.status = JobStatus.queued
    job.progress = 0
    job.current_stage = "job_queued"
    job.error_message = None
    await db.commit()

    task = process_document.delay(str(job.id))
    job.celery_task_id = task.id
    await db.commit()

    return {"job_id": job_id, "status": "queued", "message": "Job re-queued for processing"}


@router.patch("/jobs/{job_id}/reviewed")
async def update_reviewed(
    job_id: str,
    payload: ReviewedDataUpdate,
    db: AsyncSession = Depends(get_db),
):
    job = await update_reviewed_data(db, job_id, payload.reviewed_data)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return {"job_id": job_id, "message": "Reviewed data saved"}


@router.post("/jobs/{job_id}/finalize")
async def finalize(job_id: str, db: AsyncSession = Depends(get_db)):
    job = await get_job(db, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status not in (JobStatus.completed, JobStatus.finalized):
        raise HTTPException(status_code=400, detail="Job must be completed before finalizing")

    job = await finalize_job(db, job_id)
    return {"job_id": job_id, "status": "finalized", "message": "Job finalized successfully"}


@router.get("/jobs/{job_id}/export")
async def export_job(
    job_id: str,
    format: str = Query("json", pattern="^(json|csv)$"),
    db: AsyncSession = Depends(get_db),
):
    job = await get_job(db, job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    if job.status not in (JobStatus.completed, JobStatus.finalized):
        raise HTTPException(status_code=400, detail="Job must be completed or finalized to export")

    safe_name = (job.original_filename or "export").replace(" ", "_")

    if format == "csv":
        content = export_job_csv(job)
        return Response(
            content=content,
            media_type="text/csv",
            headers={"Content-Disposition": f'attachment; filename="{safe_name}.csv"'},
        )
    else:
        content = export_job_json(job)
        return Response(
            content=content,
            media_type="application/json",
            headers={"Content-Disposition": f'attachment; filename="{safe_name}.json"'},
        )
