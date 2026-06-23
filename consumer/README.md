# Consumer — Spring Boot Kafka Consumer

The **Consumer** is a [Spring Boot](https://spring.io/projects/spring-boot)
service that durably consumes job events from **Kafka** and relays them into the
task execution layer. It is the reliability bridge between ingestion and
execution.

## Responsibilities

- Subscribe to Kafka job-event topics with consumer-group semantics.
- Guarantee at-least-once delivery into the execution pipeline.
- Handle retries with backoff and route poison messages to a dead-letter topic.
- Track offsets and consumption lag for observability.
- Emit OpenTelemetry traces and Prometheus metrics.

## Key Technologies

- Java 17+ / Spring Boot
- Spring for Apache Kafka
- Maven (build & dependency management)
- Micrometer + OpenTelemetry instrumentation

## Local Development

Ensure Kafka and Zookeeper are running (see the root `docker-compose.yml`), then
build and run with Maven. Configuration is sourced from environment variables
defined in the root `.env`.
