from sqlalchemy.orm import Session

from app.models.dlq_job import DLQJob

_LIST_DLQ_MAX = 100


def list_dlq_jobs(db: Session) -> list[DLQJob]:
    return (
        db.query(DLQJob)
        .order_by(DLQJob.created_at.desc())
        .limit(_LIST_DLQ_MAX)
        .all()
    )
