import uuid

from sqlalchemy.orm import Session

from app.models.job_event import JobEvent

JOB_CREATED = "JOB_CREATED"
JOB_STARTED = "JOB_STARTED"
JOB_COMPLETED = "JOB_COMPLETED"
JOB_FAILED = "JOB_FAILED"


def record_event(db: Session, job_id: uuid.UUID, event_type: str) -> None:
    db.add(JobEvent(job_id=job_id, event_type=event_type))
