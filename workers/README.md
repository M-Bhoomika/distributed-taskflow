# Workers — Celery Workers

The **Workers** directory contains the [Celery](https://docs.celeryq.dev/)
worker fleet responsible for executing jobs asynchronously and at scale.

## Responsibilities

- Consume tasks from the **Redis** broker.
- Execute job logic with configurable concurrency and prefetch.
- Report task results and state transitions back to the platform.
- Support retries, timeouts, and rate limiting per task type.
- Scale horizontally — additional worker replicas increase throughput.
- Emit OpenTelemetry traces and Prometheus metrics.

## Key Technologies

- Python 3.11+ / Celery
- Redis (broker + result backend)
- OpenTelemetry instrumentation

## Local Development

Ensure Redis is running (see the root `docker-compose.yml`), then start a worker
process following the project's standard Python workflow. Configuration is
sourced from the root `.env`.
