import json
from typing import Any

from confluent_kafka import KafkaException, Producer
from confluent_kafka.error import KafkaError

from app.core.config import settings
from app.core.logging import logger

_DELIVERY_FLUSH_TIMEOUT = 10.0


class KafkaPublishError(Exception):
    """Raised when a job message cannot be published to Kafka."""


class KafkaProducerService:
    def __init__(self, bootstrap_servers: str) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "distributed-taskflow-api",
                "acks": "all",
                "enable.idempotence": True,
            }
        )
        self._submit_topic = settings.KAFKA_TOPIC_JOBS_SUBMITTED

    def publish_job(self, job_payload: dict[str, Any]) -> None:
        delivery_error: KafkaError | None = None

        def delivery_callback(err: KafkaError | None, _msg: object) -> None:
            nonlocal delivery_error
            if err is not None:
                delivery_error = err

        try:
            message = json.dumps(job_payload).encode("utf-8")
            job_id = str(job_payload["job_id"])
            self._producer.produce(
                topic=self._submit_topic,
                key=job_id.encode("utf-8"),
                value=message,
                callback=delivery_callback,
            )
            self._producer.poll(0)
            remaining = self._producer.flush(timeout=_DELIVERY_FLUSH_TIMEOUT)
        except KafkaException as exc:
            logger.exception("Kafka produce failed for job_id=%s", job_payload.get("job_id"))
            raise KafkaPublishError("Failed to publish job to Kafka") from exc
        except BufferError as exc:
            logger.exception("Kafka producer buffer full for job_id=%s", job_payload.get("job_id"))
            raise KafkaPublishError("Kafka producer buffer is full") from exc

        if remaining > 0:
            logger.error(
                "Kafka flush timed out with %s messages still queued for job_id=%s",
                remaining,
                job_payload.get("job_id"),
            )
            raise KafkaPublishError("Timed out waiting for Kafka delivery confirmation")

        if delivery_error is not None:
            logger.error(
                "Kafka delivery failed for job_id=%s: %s",
                job_payload.get("job_id"),
                delivery_error,
            )
            raise KafkaPublishError(f"Kafka delivery failed: {delivery_error}")

    def close(self) -> None:
        self._producer.flush(timeout=_DELIVERY_FLUSH_TIMEOUT)


_producer: KafkaProducerService | None = None


def init_kafka_producer() -> KafkaProducerService:
    global _producer
    if _producer is None:
        _producer = KafkaProducerService(settings.KAFKA_BOOTSTRAP_SERVERS)
        logger.info(
            "Kafka producer initialized for topic=%s (acks=all, idempotence=true)",
            settings.KAFKA_TOPIC_JOBS_SUBMITTED,
        )
    return _producer


def get_kafka_producer() -> KafkaProducerService:
    if _producer is None:
        return init_kafka_producer()
    return _producer


def shutdown_kafka_producer() -> None:
    global _producer
    if _producer is not None:
        _producer.close()
        _producer = None
        logger.info("Kafka producer shut down")
