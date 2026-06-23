from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class JobEventResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID = Field(..., description="Unique event identifier")
    job_id: UUID = Field(..., description="Job this event belongs to")
    event_type: str = Field(
        ...,
        description="Lifecycle event type (e.g. JOB_CREATED, JOB_STARTED)",
    )
    created_at: datetime = Field(..., description="When the event was recorded")
