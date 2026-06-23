from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class DLQJobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID = Field(..., description="DLQ record identifier")
    job_id: UUID = Field(..., description="Failed job identifier")
    job_type: str = Field(..., description="Job handler type at failure time")
    payload: dict = Field(..., description="Job payload at failure time")
    error_message: str = Field(..., description="Processing failure reason")
    created_at: datetime = Field(..., description="When the job was sent to the DLQ")
