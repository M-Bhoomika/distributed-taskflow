import json
import signal
import uuid
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message

from app.core.config import settings
from app.core.logging import logger
from app.services.job_execution_service import JobExecutionService
from app.services.job_processor import JobProcessor
from app.tasks.job_tasks import execute_job_task

CONSUMER_GROUP_ID = "distributed-taskflow-consumer"
PROCESSING_TOPIC = settings.KAFKA_TOPIC_JOBS_PROCESSING
_POLL_TIMEOUT_SECONDS = 1.0


class JobMessageHandler:
    def __init__(self, execution: JobExecutionService) -> None:
        self._execution = execution

    def handle(self, message: dict[str, Any]) -> None:
        job_id = uuid.UUID(message["job_id"])
        job_type = message["job_type"]
        payload = message["payload"]

        logger.info(
            "Processing job message job_id=%s job_type=%s",
            job_id,
            job_type,
        )

        if self._execution.is_already_processed(job_id):
            logger.info(
                "Job already processed; skipping duplicate consumption job_id=%s",
                job_id,
            )
            return

        if not self._execution.transition_to_running(job_id):
            return

        execute_job_task.delay(str(job_id), job_type, payload)
        logger.info("Enqueued Celery task job_id=%s job_type=%s", job_id, job_type)


class KafkaConsumerService:
    def __init__(
        self,
        bootstrap_servers: str,
        handler: JobMessageHandler,
        group_id: str = CONSUMER_GROUP_ID,
    ) -> None:
        self._handler = handler
        self._running = False
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "client.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

    def run(self) -> None:
        self._consumer.subscribe([PROCESSING_TOPIC])
        self._running = True
        logger.info(
            "Kafka consumer started topic=%s group_id=%s",
            PROCESSING_TOPIC,
            CONSUMER_GROUP_ID,
        )

        try:
            while self._running:
                message = self._consumer.poll(timeout=_POLL_TIMEOUT_SECONDS)
                if message is None:
                    continue
                self._consume_message(message)
        finally:
            self.close()

    def stop(self) -> None:
        logger.info("Kafka consumer stop requested")
        self._running = False

    def close(self) -> None:
        self._consumer.close()
        logger.info("Kafka consumer closed")

    def _consume_message(self, message: Message) -> None:
        if message.error():
            if message.error().code() == KafkaError._PARTITION_EOF:
                return
            logger.error("Kafka consumer error: %s", message.error())
            return

        if message.value() is None:
            logger.warning("Skipping Kafka message with empty payload")
            self._consumer.commit(message=message, asynchronous=False)
            return

        try:
            payload = json.loads(message.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.error("Invalid job message payload: %s", exc)
            self._consumer.commit(message=message, asynchronous=False)
            return

        if not self._validate_message(payload):
            logger.error("Job message missing required fields: %s", payload)
            self._consumer.commit(message=message, asynchronous=False)
            return

        try:
            self._handler.handle(payload)
        except Exception:
            logger.exception(
                "Job message handling failed; offset will not be committed job_id=%s",
                payload.get("job_id"),
            )
            return

        self._consumer.commit(message=message, asynchronous=False)
        logger.info("Kafka offset committed job_id=%s", payload.get("job_id"))

    @staticmethod
    def _validate_message(payload: dict[str, Any]) -> bool:
        return all(
            key in payload for key in ("job_id", "job_type", "payload")
        )


def run_consumer() -> None:
    execution = JobExecutionService(JobProcessor())
    handler = JobMessageHandler(execution)
    consumer = KafkaConsumerService(settings.KAFKA_BOOTSTRAP_SERVERS, handler)

    def shutdown_handler(_signum: int, _frame: object) -> None:
        consumer.stop()

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    consumer.run()


if __name__ == "__main__":
    run_consumer()
