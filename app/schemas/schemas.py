from __future__ import annotations
from uuid import UUID
from datetime import datetime
from typing import Any, Optional
from pydantic import BaseModel
from app.models.models import JobStatus


class JobBase(BaseModel):
    id: UUID
    document_id: UUID
    status: JobStatus
    progress: int
    current_stage: str
    error_message: Optional[str] = None
    extracted_data: Optional[dict[str, Any]] = None
    reviewed_data: Optional[dict[str, Any]] = None
    celery_task_id: Optional[str] = None
    filename: Optional[str] = None
    original_filename: Optional[str] = None
    file_type: Optional[str] = None
    file_size: Optional[int] = None
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class JobList(BaseModel):
    jobs: list[JobBase]
    total: int


class ReviewedDataUpdate(BaseModel):
    reviewed_data: dict[str, Any]


class ProgressEvent(BaseModel):
    job_id: str
    event: str
    progress: int
    message: str
    stage: str
