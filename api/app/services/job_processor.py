import time
import uuid
from typing import Any


class JobProcessor:
    def process(
        self, job_id: uuid.UUID, job_type: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        if payload.get("_force_fail"):
            raise RuntimeError("Simulated processing failure")
        time.sleep(2)
        return {
            "processed": True,
            "job_type": job_type,
            "payload": payload,
        }
