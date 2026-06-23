import uuid

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.logging import logger
from app.models.job import Job
from app.models.job_event import JobEvent
from app.models.job_result import JobResult
from app.services.job_event_service import JOB_CREATED, record_event
from app.services.kafka_producer import KafkaProducerService, KafkaPublishError


class JobNotFoundError(Exception):
    """Raised when a job_id does not exist in PostgreSQL."""


_LIST_JOBS_MAX = 100


def submit_job(
    db: Session,
    producer: KafkaProducerService,
    job_type: str,
    payload: dict,
) -> Job:
    job = Job(job_type=job_type, status="PENDING", payload=payload)
    db.add(job)

    try:
        db.flush()
        record_event(db, job.id, JOB_CREATED)
        db.commit()
        db.refresh(job)
    except SQLAlchemyError:
        db.rollback()
        logger.exception("Failed to persist job for job_type=%s", job_type)
        raise

    message = {
        "job_id": str(job.id),
        "job_type": job.job_type,
        "payload": job.payload,
    }

    try:
        producer.publish_job(message)
    except KafkaPublishError:
        logger.error(
            "Job persisted but Kafka publish failed; job_id=%s requires reconciliation",
            job.id,
        )
        raise

    logger.info("Job submitted job_id=%s job_type=%s", job.id, job.job_type)
    return job


def list_jobs(db: Session, status: str | None = None) -> list[Job]:
    query = db.query(Job).order_by(Job.created_at.desc())
    if status is not None:
        query = query.filter(Job.status == status)
    return query.limit(_LIST_JOBS_MAX).all()


def get_job(db: Session, job_id: uuid.UUID) -> tuple[Job, dict | None]:
    job = db.get(Job, job_id)
    if job is None:
        raise JobNotFoundError(str(job_id))

    job_result = (
        db.query(JobResult).filter(JobResult.job_id == job_id).one_or_none()
    )
    result = job_result.result if job_result is not None else None
    return job, result


def list_job_events(db: Session, job_id: uuid.UUID) -> list[JobEvent]:
    if db.get(Job, job_id) is None:
        raise JobNotFoundError(str(job_id))

    return (
        db.query(JobEvent)
        .filter(JobEvent.job_id == job_id)
        .order_by(JobEvent.created_at.asc())
        .all()
    )
