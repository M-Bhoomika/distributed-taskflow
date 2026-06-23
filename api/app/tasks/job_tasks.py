import uuid
from typing import Any

from celery import Task

from app.celery_app import celery_app
from app.core.logging import logger
from app.services.job_execution_service import JobExecutionService
from app.services.job_processor import JobProcessor


@celery_app.task(name="jobs.execute", bind=True)
def execute_job_task(
    self: Task,
    job_id: str,
    job_type: str,
    payload: dict[str, Any],
) -> None:
    parsed_id = uuid.UUID(job_id)
    logger.info(
        "Celery executing job task job_id=%s job_type=%s celery_task_id=%s",
        parsed_id,
        job_type,
        self.request.id,
    )
    JobExecutionService(JobProcessor()).run_job(parsed_id, job_type, payload)
