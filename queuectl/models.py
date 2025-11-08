from typing import Any, Dict
from .utils import isoformat, now_utc


REQUIRED_FIELDS = ["id", "command"]


def prepare_job(user_job: Dict[str, Any], default_max_retries: int) -> Dict[str, Any]:
    for f in REQUIRED_FIELDS:
        if f not in user_job or not user_job[f]:
            raise ValueError(f"Missing required job field: {f}")

    now = isoformat(now_utc())
    job = {
        "id": user_job["id"],
        "command": user_job["command"],
        "state": user_job.get("state", "pending"),
        "attempts": int(user_job.get("attempts", 0)),
        "max_retries": int(user_job.get("max_retries", default_max_retries)),
        "created_at": user_job.get("created_at", now),
        "updated_at": user_job.get("updated_at", now),
        "next_run_at": user_job.get("next_run_at", now),
        "last_error": user_job.get("last_error"),
        "worker_id": user_job.get("worker_id"),
    }
    return job


