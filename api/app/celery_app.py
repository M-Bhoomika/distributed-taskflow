from celery import Celery

from app.core.config import settings

celery_app = Celery(
    "distributed-taskflow",
    broker=settings.CELERY_BROKER_URL,
    include=["app.tasks.job_tasks"],
)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_ignore_result=True,
)
