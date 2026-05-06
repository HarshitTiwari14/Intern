import uuid
from datetime import datetime
from sqlalchemy import Column, String, DateTime, JSON, Text, Integer, Enum as SAEnum
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import DeclarativeBase
import enum


class Base(DeclarativeBase):
    pass


class JobStatus(str, enum.Enum):
    queued = "queued"
    processing = "processing"
    completed = "completed"
    failed = "failed"
    finalized = "finalized"


class Document(Base):
    __tablename__ = "documents"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    filename = Column(String(512), nullable=False)
    original_filename = Column(String(512), nullable=False)
    file_type = Column(String(64), nullable=False)
    file_size = Column(Integer, nullable=False)
    file_path = Column(String(1024), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class Job(Base):
    __tablename__ = "jobs"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    document_id = Column(UUID(as_uuid=True), nullable=False)
    status = Column(SAEnum(JobStatus), default=JobStatus.queued, nullable=False)
    progress = Column(Integer, default=0)
    current_stage = Column(String(128), default="job_queued")
    error_message = Column(Text, nullable=True)
    extracted_data = Column(JSON, nullable=True)
    reviewed_data = Column(JSON, nullable=True)
    celery_task_id = Column(String(256), nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    # Denormalized document fields for convenience
    filename = Column(String(512), nullable=True)
    original_filename = Column(String(512), nullable=True)
    file_type = Column(String(64), nullable=True)
    file_size = Column(Integer, nullable=True)
    file_path = Column(String(1024), nullable=True)
