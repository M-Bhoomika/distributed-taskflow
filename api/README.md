# API — FastAPI Service

The **API** is the public entrypoint to Distributed TaskFlow. It is a
[FastAPI](https://fastapi.tiangolo.com/) application that exposes a REST
interface for submitting jobs, querying job status, and managing the platform.

## Responsibilities

- Authenticate and authorize incoming requests.
- Validate job submission payloads.
- Persist job metadata and state to **PostgreSQL**.
- Produce job events to **Kafka** for downstream processing.
- Expose status, history, and management endpoints consumed by the dashboard.
- Emit OpenTelemetry traces and Prometheus metrics for observability.

## Key Technologies

- Python 3.11+ / FastAPI
- SQLAlchemy + Alembic (PostgreSQL access & migrations)
- Kafka producer client
- OpenTelemetry instrumentation

## Local Development

Backing services must be running (see the root `docker-compose.yml`). Then start
the API following the project's standard Python workflow (virtualenv, install
dependencies, run with Uvicorn). Configuration is sourced from the root `.env`.

Job execution uses Celery with Redis as the broker:

```bash
# from api/ with venv active
celery -A app.celery_app worker --loglevel=info
python -m app.services.kafka_consumer
uvicorn app.main:app --reload --port 8000
```

On Windows, use `--pool=solo` for the Celery worker. The `celery-worker` service in
`docker-compose.yml` runs the worker in Linux with the default pool.
