import json
from datetime import datetime
from typing import Any
from uuid import UUID

from confluent_kafka import KafkaException, Producer
from confluent_kafka.error import KafkaError

from app.core.config import settings
from app.core.logging import logger
from app.services.kafka_producer import KafkaPublishError

_DELIVERY_FLUSH_TIMEOUT = 10.0


class KafkaStagePublisher:
    def __init__(self, bootstrap_servers: str) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "distributed-taskflow-worker",
                "acks": "all",
                "enable.idempotence": True,
            }
        )

    def publish_completed(
        self, job_id: UUID, job_type: str, completed_at: datetime
    ) -> None:
        payload = {
            "job_id": str(job_id),
            "job_type": job_type,
            "status": "COMPLETED",
            "completed_at": completed_at.isoformat(),
        }
        self._publish(settings.KAFKA_TOPIC_JOBS_COMPLETED, str(job_id), payload)
        logger.info("Published completion event to jobs.completed job_id=%s", job_id)

    def publish_failed(self, job_id: UUID, job_type: str, error_message: str) -> None:
        payload = {
            "job_id": str(job_id),
            "job_type": job_type,
            "status": "FAILED",
            "error_message": error_message,
        }
        self._publish(settings.KAFKA_TOPIC_JOBS_FAILED, str(job_id), payload)
        logger.info("Published failure event to jobs.failed job_id=%s", job_id)

    def _publish(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        delivery_error: KafkaError | None = None

        def delivery_callback(err: KafkaError | None, _msg: object) -> None:
            nonlocal delivery_error
            if err is not None:
                delivery_error = err

        try:
            message = json.dumps(payload).encode("utf-8")
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=message,
                callback=delivery_callback,
            )
            self._producer.poll(0)
            remaining = self._producer.flush(timeout=_DELIVERY_FLUSH_TIMEOUT)
        except KafkaException as exc:
            logger.exception(
                "Kafka stage publish failed topic=%s job_id=%s", topic, key
            )
            raise KafkaPublishError(f"Failed to publish to {topic}") from exc
        except BufferError as exc:
            raise KafkaPublishError(f"Kafka producer buffer is full for {topic}") from exc

        if remaining > 0:
            raise KafkaPublishError(f"Timed out publishing to {topic}")

        if delivery_error is not None:
            raise KafkaPublishError(f"Kafka delivery failed for {topic}: {delivery_error}")


_stage_publisher: KafkaStagePublisher | None = None


def get_stage_publisher() -> KafkaStagePublisher:
    global _stage_publisher
    if _stage_publisher is None:
        _stage_publisher = KafkaStagePublisher(settings.KAFKA_BOOTSTRAP_SERVERS)
    return _stage_publisher
