from fastapi import APIRouter
from pydantic import BaseModel, Field

router = APIRouter()


class HealthResponse(BaseModel):
    status: str = Field(examples=["healthy"])
    service: str = Field(examples=["distributed-taskflow-api"])


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Health check",
    description=(
        "Liveness probe for load balancers and orchestrators. "
        "Returns a static healthy status when the API process is running."
    ),
)
async def health_check() -> HealthResponse:
    return HealthResponse(
        status="healthy",
        service="distributed-taskflow-api",
    )
