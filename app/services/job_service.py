import csv
import io
import json
import uuid
import os
from datetime import datetime
from typing import Any
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, or_
from app.models.models import Job, Document, JobStatus
from app.config import settings


async def create_job_for_document(
    db: AsyncSession,
    filename: str,
    original_filename: str,
    file_type: str,
    file_size: int,
    file_path: str,
) -> Job:
    doc = Document(
        filename=filename,
        original_filename=original_filename,
        file_type=file_type,
        file_size=file_size,
        file_path=file_path,
    )
    db.add(doc)
    await db.flush()

    job = Job(
        document_id=doc.id,
        status=JobStatus.queued,
        progress=0,
        current_stage="job_queued",
        filename=filename,
        original_filename=original_filename,
        file_type=file_type,
        file_size=file_size,
        file_path=file_path,
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)
    return job


async def list_jobs(
    db: AsyncSession,
    search: str | None = None,
    status: str | None = None,
    sort_by: str = "created_at",
    sort_order: str = "desc",
    page: int = 1,
    page_size: int = 20,
) -> tuple[list[Job], int]:
    query = select(Job)

    if search:
        query = query.where(
            or_(
                Job.original_filename.ilike(f"%{search}%"),
                Job.filename.ilike(f"%{search}%"),
            )
        )

    if status and status in [s.value for s in JobStatus]:
        query = query.where(Job.status == status)

    count_q = select(func.count()).select_from(query.subquery())
    total_result = await db.execute(count_q)
    total = total_result.scalar_one()

    sort_col = getattr(Job, sort_by, Job.created_at)
    if sort_order == "desc":
        query = query.order_by(sort_col.desc())
    else:
        query = query.order_by(sort_col.asc())

    query = query.offset((page - 1) * page_size).limit(page_size)
    result = await db.execute(query)
    jobs = list(result.scalars().all())
    return jobs, total


async def get_job(db: AsyncSession, job_id: str) -> Job | None:
    result = await db.execute(select(Job).where(Job.id == job_id))
    return result.scalar_one_or_none()


async def update_reviewed_data(db: AsyncSession, job_id: str, reviewed_data: dict[str, Any]) -> Job | None:
    job = await get_job(db, job_id)
    if not job:
        return None
    job.reviewed_data = reviewed_data
    job.updated_at = datetime.utcnow()
    await db.commit()
    await db.refresh(job)
    return job


async def finalize_job(db: AsyncSession, job_id: str) -> Job | None:
    job = await get_job(db, job_id)
    if not job:
        return None
    job.status = JobStatus.finalized
    job.updated_at = datetime.utcnow()
    await db.commit()
    await db.refresh(job)
    return job


def export_job_json(job: Job) -> str:
    data = job.reviewed_data or job.extracted_data or {}
    export = {
        "job_id": str(job.id),
        "filename": job.original_filename,
        "status": job.status.value,
        "exported_at": datetime.utcnow().isoformat(),
        "data": data,
    }
    return json.dumps(export, indent=2)


def export_job_csv(job: Job) -> str:
    data = job.reviewed_data or job.extracted_data or {}
    output = io.StringIO()
    writer = csv.writer(output)

    def flatten(obj: Any, prefix: str = "") -> list[tuple[str, str]]:
        rows = []
        if isinstance(obj, dict):
            for k, v in obj.items():
                rows.extend(flatten(v, f"{prefix}{k}."))
        elif isinstance(obj, list):
            rows.append((prefix.rstrip("."), ", ".join(str(i) for i in obj)))
        else:
            rows.append((prefix.rstrip("."), str(obj)))
        return rows

    writer.writerow(["field", "value"])
    writer.writerow(["job_id", str(job.id)])
    writer.writerow(["filename", job.original_filename or ""])
    writer.writerow(["status", job.status.value])
    writer.writerow(["exported_at", datetime.utcnow().isoformat()])
    for field, value in flatten(data):
        writer.writerow([field, value])

    return output.getvalue()
