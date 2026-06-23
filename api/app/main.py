from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from app.api.v1 import api_router
from app.core.logging import logger
from app.services.kafka_producer import (
    KafkaPublishError,
    init_kafka_producer,
    shutdown_kafka_producer,
)

OPENAPI_TAGS = [
    {
        "name": "Health",
        "description": "Operational endpoints for availability and readiness checks.",
    },
    {
        "name": "Jobs",
        "description": "Job submission and lifecycle management endpoints.",
    },
    {
        "name": "DLQ",
        "description": "Dead-letter queue records for failed job inspection.",
    },
]


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("Application startup")
    init_kafka_producer()
    yield
    shutdown_kafka_producer()
    logger.info("Application shutdown")


app = FastAPI(
    title="Distributed TaskFlow API",
    version="1.0.0",
    description=(
        "REST API for submitting jobs, querying job status, and managing "
        "the Distributed TaskFlow platform."
    ),
    lifespan=lifespan,
    openapi_tags=OPENAPI_TAGS,
)


@app.exception_handler(KafkaPublishError)
async def kafka_publish_error_handler(
    _request: Request, exc: KafkaPublishError
) -> JSONResponse:
    logger.error("Unhandled Kafka publish error: %s", exc)
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": "Failed to publish message to Kafka"},
    )


@app.exception_handler(SQLAlchemyError)
async def sqlalchemy_error_handler(
    _request: Request, exc: SQLAlchemyError
) -> JSONResponse:
    logger.exception("Unhandled database error")
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Database operation failed"},
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={"detail": exc.errors()},
    )


app.include_router(api_router, prefix="/api/v1")
