import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from app.core.config import settings
from app.core.logging import logger
from app.db.session import SessionLocal
from app.models.dlq_job import DLQJob
from app.models.job import Job
from app.models.job_result import JobResult
from app.services.job_event_service import (
    JOB_COMPLETED,
    JOB_FAILED,
    JOB_STARTED,
    record_event,
)
from app.services.job_processor import JobProcessor
from app.services.kafka_stage_publisher import get_stage_publisher
from app.services.kafka_producer import KafkaPublishError

PROCESSING_TOPIC = settings.KAFKA_TOPIC_JOBS_PROCESSING


class JobExecutionService:
    def __init__(self, processor: JobProcessor) -> None:
        self._processor = processor

    def run_job(
        self, job_id: uuid.UUID, job_type: str, payload: dict[str, Any]
    ) -> None:
        if self.is_already_processed(job_id):
            logger.info(
                "Celery skipping already processed job_id=%s",
                job_id,
            )
            return

        try:
            result = self._processor.process(job_id, job_type, payload)
        except Exception as exc:
            logger.exception("Job processing failed job_id=%s", job_id)
            self.mark_failed(job_id, job_type, str(exc))
            return

        self.transition_to_completed(job_id, job_type, result)

    def is_already_processed(self, job_id: uuid.UUID) -> bool:
        db = SessionLocal()
        try:
            return (
                db.query(JobResult).filter(JobResult.job_id == job_id).one_or_none()
                is not None
            )
        finally:
            db.close()

    def transition_to_running(self, job_id: uuid.UUID) -> bool:
        db = SessionLocal()
        try:
            job = db.get(Job, job_id)
            if job is None:
                logger.error("Job not found for consumption job_id=%s", job_id)
                return False

            if job.status == "RUNNING":
                existing_result = (
                    db.query(JobResult)
                    .filter(JobResult.job_id == job_id)
                    .one_or_none()
                )
                if existing_result is not None:
                    logger.info(
                        "Job already has a result while RUNNING job_id=%s",
                        job_id,
                    )
                    return False
                logger.info(
                    "Job ready for Celery from %s job_id=%s (relay already set RUNNING)",
                    PROCESSING_TOPIC,
                    job_id,
                )
                return True

            if job.status != "PENDING":
                logger.warning(
                    "Skipping job with unexpected status job_id=%s status=%s",
                    job_id,
                    job.status,
                )
                return False

            job.status = "RUNNING"
            job.started_at = datetime.now(UTC)
            job.worker_id = settings.WORKER_ID
            record_event(db, job_id, JOB_STARTED)
            db.commit()
            logger.info(
                "Job transitioned to RUNNING job_id=%s worker_id=%s",
                job_id,
                settings.WORKER_ID,
            )
            return True
        except SQLAlchemyError:
            db.rollback()
            logger.exception("Failed to transition job to RUNNING job_id=%s", job_id)
            raise
        finally:
            db.close()

    def transition_to_completed(
        self, job_id: uuid.UUID, job_type: str, result: dict[str, Any]
    ) -> None:
        db = SessionLocal()
        completed_at: datetime | None = None
        try:
            job = db.get(Job, job_id)
            if job is None:
                logger.error(
                    "Job not found when marking COMPLETED job_id=%s",
                    job_id,
                )
                return

            existing_result = (
                db.query(JobResult).filter(JobResult.job_id == job_id).one_or_none()
            )
            if existing_result is not None:
                logger.info(
                    "Job already processed; skipping duplicate result insert job_id=%s",
                    job_id,
                )
                return

            job.status = "COMPLETED"
            completed_at = datetime.now(UTC)
            job.completed_at = completed_at
            job.error_message = None
            db.add(JobResult(job_id=job.id, result=result))
            record_event(db, job_id, JOB_COMPLETED)
            db.commit()
            logger.info("Job transitioned to COMPLETED job_id=%s", job_id)
        except IntegrityError:
            db.rollback()
            logger.info(
                "Job result already exists; treating as processed job_id=%s",
                job_id,
            )
            return
        except SQLAlchemyError:
            db.rollback()
            logger.exception("Failed to transition job to COMPLETED job_id=%s", job_id)
            self.mark_failed(job_id, job_type, "Failed to persist completed job state")
            raise
        finally:
            db.close()

        if completed_at is not None:
            self._publish_completed_event(job_id, job_type, completed_at)

    def mark_failed(
        self, job_id: uuid.UUID, job_type: str, error_message: str
    ) -> None:
        db = SessionLocal()
        try:
            job = db.get(Job, job_id)
            if job is None:
                logger.error("Job not found when marking FAILED job_id=%s", job_id)
                return

            job.status = "FAILED"
            job.error_message = error_message
            job.completed_at = datetime.now(UTC)
            db.add(
                DLQJob(
                    job_id=job.id,
                    job_type=job.job_type,
                    payload=job.payload,
                    error_message=error_message,
                )
            )
            record_event(db, job_id, JOB_FAILED)
            db.commit()
            logger.error(
                "Job transitioned to FAILED job_id=%s error=%s",
                job_id,
                error_message,
            )
        except SQLAlchemyError:
            db.rollback()
            logger.exception("Failed to transition job to FAILED job_id=%s", job_id)
            raise
        finally:
            db.close()

        self._publish_failed_event(job_id, job_type, error_message)

    @staticmethod
    def _publish_completed_event(
        job_id: uuid.UUID, job_type: str, completed_at: datetime
    ) -> None:
        try:
            get_stage_publisher().publish_completed(job_id, job_type, completed_at)
        except KafkaPublishError:
            logger.exception(
                "Failed to publish jobs.completed event job_id=%s", job_id
            )

    @staticmethod
    def _publish_failed_event(
        job_id: uuid.UUID, job_type: str, error_message: str
    ) -> None:
        try:
            get_stage_publisher().publish_failed(job_id, job_type, error_message)
        except KafkaPublishError:
            logger.exception("Failed to publish jobs.failed event job_id=%s", job_id)
