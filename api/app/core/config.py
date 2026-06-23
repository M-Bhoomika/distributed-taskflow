import socket
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

_REPO_ROOT = Path(__file__).resolve().parents[3]
_ENV_FILE = _REPO_ROOT / ".env"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=_ENV_FILE if _ENV_FILE.is_file() else None,
        env_file_encoding="utf-8",
        extra="ignore",
    )

    POSTGRES_DB: str
    POSTGRES_USER: str
    POSTGRES_PASSWORD: str
    POSTGRES_HOST: str = "localhost"
    POSTGRES_PORT: int = 5432
    KAFKA_BOOTSTRAP_SERVERS: str = "localhost:9092"
    KAFKA_TOPIC_JOBS_SUBMITTED: str = "jobs.submitted"
    KAFKA_TOPIC_JOBS_PROCESSING: str = "jobs.processing"
    KAFKA_TOPIC_JOBS_COMPLETED: str = "jobs.completed"
    KAFKA_TOPIC_JOBS_FAILED: str = "jobs.failed"
    KAFKA_TOPIC_JOBS_DLQ: str = "jobs.dlq"
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    WORKER_ID: str = socket.gethostname()

    @property
    def CELERY_BROKER_URL(self) -> str:
        return f"redis://{self.REDIS_HOST}:{self.REDIS_PORT}/0"

    @property
    def DATABASE_URL(self) -> str:
        return (
            f"postgresql+psycopg://{self.POSTGRES_USER}:{self.POSTGRES_PASSWORD}"
            f"@{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
        )


settings = Settings()
