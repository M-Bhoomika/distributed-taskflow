from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.db.session import get_db
from app.schemas.dlq import DLQJobResponse
from app.services import dlq_service

router = APIRouter()


@router.get(
    "/dlq",
    response_model=list[DLQJobResponse],
    summary="List dead-letter jobs",
    description=(
        "Returns failed jobs persisted for later inspection, "
        "ordered by created_at descending (newest first)."
    ),
    responses={
        status.HTTP_200_OK: {
            "description": "DLQ records returned (possibly empty)",
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "description": "Failed to load DLQ records",
        },
    },
)
def list_dlq(
    db: Session = Depends(get_db),
) -> list[DLQJobResponse]:
    try:
        records = dlq_service.list_dlq_jobs(db)
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to load DLQ records",
        ) from exc

    return [DLQJobResponse.model_validate(record) for record in records]
