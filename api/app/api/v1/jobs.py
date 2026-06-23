from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.schemas.job import (
    JobDetailResponse,
    JobSubmissionRequest,
    JobSubmissionResponse,
)
from app.schemas.job_event import JobEventResponse
from app.services import job_service
from app.services.job_service import JobNotFoundError
from app.services.kafka_producer import (
    KafkaProducerService,
    KafkaPublishError,
    get_kafka_producer,
)

router = APIRouter()


@router.post(
    "/jobs",
    response_model=JobSubmissionResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Submit a job",
    description=(
        "Accepts a job type and payload, persists a PENDING job in PostgreSQL, "
        "and publishes a message to the Kafka `jobs.submitted` topic for downstream processing."
    ),
    responses={
        status.HTTP_201_CREATED: {
            "description": "Job accepted and queued for processing",
            "model": JobSubmissionResponse,
        },
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "description": "Job was persisted but could not be published to Kafka",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Failed to persist the job",
        },
    },
)
def create_job(
    request: JobSubmissionRequest,
    db: Session = Depends(get_db),
    producer: KafkaProducerService = Depends(get_kafka_producer),
) -> JobSubmissionResponse:
    try:
        job = job_service.submit_job(
            db=db,
            producer=producer,
            job_type=request.job_type,
            payload=request.payload,
        )
    except KafkaPublishError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Job was created but could not be queued. Retry may duplicate processing.",
        ) from exc
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to create job",
        ) from exc

    return JobSubmissionResponse(job_id=job.id, status=job.status)


@router.get(
    "/jobs",
    response_model=list[JobDetailResponse],
    summary="List jobs",
    description=(
        "Returns jobs ordered by created_at descending (newest first). "
        "Optionally filter by status. Returns an empty list when no jobs match."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Jobs returned (possibly empty)",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Failed to load jobs",
        },
    },
)
def list_jobs(
    job_status: str | None = Query(
        default=None,
        alias="status",
        description="Filter by job status (e.g. PENDING, RUNNING, COMPLETED, FAILED)",
    ),
    db: Session = Depends(get_db),
) -> list[JobDetailResponse]:
    try:
        jobs = job_service.list_jobs(db, status=job_status)
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to load jobs",
        ) from exc

    return [
        JobDetailResponse(
            id=job.id,
            job_type=job.job_type,
            status=job.status,
            payload=job.payload,
            worker_id=job.worker_id,
            retry_count=job.retry_count,
            error_message=job.error_message,
            created_at=job.created_at,
            updated_at=job.updated_at,
            completed_at=job.completed_at,
            result=None,
        )
        for job in jobs
    ]


@router.get(
    "/jobs/{job_id}",
    response_model=JobDetailResponse,
    summary="Get job status",
    description=(
        "Returns the current job record including lifecycle fields and the processing "
        "result when the job has completed successfully."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Job found",
            "model": JobDetailResponse,
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "No job exists for the given identifier",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Failed to load the job",
        },
    },
)
def get_job(
    job_id: UUID,
    db: Session = Depends(get_db),
) -> JobDetailResponse:
    try:
        job, result = job_service.get_job(db, job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        ) from exc
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to load job",
        ) from exc

    return JobDetailResponse(
        id=job.id,
        job_type=job.job_type,
        status=job.status,
        payload=job.payload,
        worker_id=job.worker_id,
        retry_count=job.retry_count,
        error_message=job.error_message,
        created_at=job.created_at,
        updated_at=job.updated_at,
        completed_at=job.completed_at,
        result=result,
    )


@router.get(
    "/jobs/{job_id}/events",
    response_model=list[JobEventResponse],
    summary="List job audit events",
    description=(
        "Returns all lifecycle events for a job ordered by created_at ascending. "
        "Typical sequence: JOB_CREATED, JOB_STARTED, then JOB_COMPLETED or JOB_FAILED."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "Job events returned (empty list if none recorded yet)",
        },
        status.HTTP_404_NOT_FOUND: {
            "description": "No job exists for the given identifier",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Failed to load job events",
        },
    },
)
def list_job_events(
    job_id: UUID,
    db: Session = Depends(get_db),
) -> list[JobEventResponse]:
    try:
        events = job_service.list_job_events(db, job_id)
    except JobNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        ) from exc
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to load job events",
        ) from exc

    return [JobEventResponse.model_validate(event) for event in events]
