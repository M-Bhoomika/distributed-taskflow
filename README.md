# Distributed TaskFlow

**Distributed TaskFlow** is a production-grade, horizontally scalable platform for
submitting, scheduling, and executing distributed background jobs at scale. It
combines an event-driven ingestion pipeline, durable message streaming, and a
fleet of asynchronous workers behind a clean API and a real-time operational
dashboard.

---

## Architecture Overview

At a high level, TaskFlow decouples **job submission** from **job execution** using
a streaming backbone. Clients submit jobs through a REST API. The API validates,
persists, and publishes job events to Kafka. A dedicated consumer service durably
relays those events into the task execution layer, where a pool of Celery workers
picks up and runs the jobs. Results, state transitions, and metrics flow back into
PostgreSQL and Redis, and are surfaced live in the dashboard.

The entire platform is instrumented end-to-end with OpenTelemetry traces, Prometheus
metrics, and Grafana dashboards, and is deployable to any Kubernetes cluster via Helm
charts backed by Terraform-managed infrastructure.

```
                         ┌──────────────────┐
                         │  Next.js          │
                         │  Dashboard        │
                         └────────┬─────────┘
                                  │ HTTPS
                                  ▼
   ┌──────────────┐        ┌──────────────┐        ┌──────────────────┐
   │  PostgreSQL  │◄──────►│  FastAPI API │───────►│      Kafka       │
   │  (state)     │        │  (ingest)    │ produce│   (job events)   │
   └──────────────┘        └──────┬───────┘        └────────┬─────────┘
          ▲                       │                         │ consume
          │                       ▼                         ▼
   ┌──────┴───────┐        ┌──────────────┐        ┌──────────────────┐
   │    Redis     │◄──────►│   Celery     │◄───────│  Spring Boot     │
   │ (broker/     │        │   Workers    │        │  Kafka Consumer  │
   │  cache)      │        │ (execution)  │        └──────────────────┘
   └──────────────┘        └──────────────┘
```

---

## Major Components

| Component | Technology | Purpose |
|-----------|------------|---------|
| **FastAPI API** | Python / FastAPI | Public REST API for job submission, status queries, and management. Validates and persists jobs, then produces events to Kafka. |
| **Spring Boot Kafka Consumer** | Java / Spring Boot | Durable, high-throughput consumer that relays Kafka job events into the execution layer and handles retries and dead-letter routing. |
| **Celery Workers** | Python / Celery | Distributed worker fleet that executes jobs asynchronously and reports results back to the platform. |
| **PostgreSQL** | PostgreSQL 16 | System of record for job metadata, state transitions, and audit history. |
| **Redis** | Redis 7 | Celery broker/result backend, caching layer, and rate-limiting store. |
| **Kafka** | Confluent Kafka | Event-streaming backbone that decouples ingestion from execution. |
| **Next.js Dashboard** | TypeScript / Next.js | Real-time operational dashboard for monitoring jobs, queues, and worker health. |
| **Kubernetes** | K8s manifests + Helm | Container orchestration and deployment across environments. |
| **Terraform** | Terraform | Infrastructure-as-Code for provisioning cloud resources. |
| **Prometheus** | Prometheus | Metrics collection and alerting across all services. |
| **Grafana** | Grafana | Visualization and dashboards for metrics and SLOs. |
| **OpenTelemetry** | OTel SDK + Jaeger | Distributed tracing and unified observability across the request lifecycle. |

---

## Repository Layout

```
distributed-taskflow/
├── api/              # FastAPI service — job submission & management REST API
├── consumer/         # Spring Boot Kafka consumer — event relay & retry handling
├── workers/          # Celery workers — distributed job execution
├── frontend/         # Next.js dashboard — real-time operational UI
├── infrastructure/   # Terraform IaC — cloud resource provisioning
├── k8s/              # Raw Kubernetes manifests
├── helm/             # Helm charts for templated deployments
├── docs/             # Architecture, runbooks, and developer documentation
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## Local Development

1. Copy the environment template and fill in values:

```bash
cp .env.example .env
```

2. Start the backing services (PostgreSQL, Redis, Zookeeper, Kafka):

```bash
docker compose up -d
```

3. Start each application service following the README in its respective directory
   (`api/`, `consumer/`, `workers/`, `frontend/`).

See [`docs/`](./docs) for detailed architecture and operational documentation.
