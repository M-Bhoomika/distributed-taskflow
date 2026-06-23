from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class JobSubmissionRequest(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "job_type": "image_processing",
                    "payload": {"file": "sample.jpg"},
                }
            ]
        }
    )

    job_type: str = Field(..., min_length=1, description="Job handler type identifier")
    payload: dict = Field(..., description="Opaque job input passed to workers")


class JobSubmissionResponse(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "job_id": "550e8400-e29b-41d4-a716-446655440000",
                    "status": "PENDING",
                }
            ]
        }
    )

    job_id: UUID = Field(..., description="Unique identifier for the created job")
    status: str = Field(..., description="Current job lifecycle status")


class JobDetailResponse(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "id": "550e8400-e29b-41d4-a716-446655440000",
                    "job_type": "image_processing",
                    "status": "COMPLETED",
                    "payload": {"file": "sample.jpg"},
                    "worker_id": None,
                    "retry_count": 0,
                    "error_message": None,
                    "created_at": "2026-05-29T12:00:00+00:00",
                    "updated_at": "2026-05-29T12:00:02+00:00",
                    "completed_at": "2026-05-29T12:00:02+00:00",
                    "result": {
                        "processed": True,
                        "job_type": "image_processing",
                        "payload": {"file": "sample.jpg"},
                    },
                }
            ]
        }
    )

    id: UUID = Field(..., description="Unique job identifier")
    job_type: str = Field(..., description="Job handler type identifier")
    status: str = Field(..., description="Current job lifecycle status")
    payload: dict = Field(..., description="Job input payload")
    worker_id: str | None = Field(None, description="Worker that executed the job")
    retry_count: int = Field(..., description="Number of execution retries attempted")
    error_message: str | None = Field(None, description="Failure reason when status is FAILED")
    created_at: datetime = Field(..., description="Timestamp when the job was created")
    updated_at: datetime = Field(..., description="Timestamp when the job was last updated")
    completed_at: datetime | None = Field(
        None, description="Timestamp when the job reached a terminal state"
    )
    result: dict | None = Field(None, description="Job output when processing completed successfully")
