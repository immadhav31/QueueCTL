import os
import subprocess
import time
import uuid
from typing import Optional

from .config import get_config
from .storage import (
    complete_job,
    fail_job_retry,
    fetch_and_lock_next_job,
    init_db,
)
from .utils import APP_DIRS, ensure_dirs, isoformat, now_utc


class Worker:
    def __init__(self, poll_interval: float = 1.0):
        ensure_dirs()
        init_db()
        self.poll_interval = poll_interval
        self.worker_id = f"worker-{os.getpid()}-{uuid.uuid4().hex[:6]}"
        self.stop_flag_path = os.path.join(APP_DIRS["run"], "stop")
        self.pidfile = os.path.join(APP_DIRS["workers"], f"{os.getpid()}.pid")

    def start(self) -> None:
        try:
            with open(self.pidfile, "w", encoding="utf-8") as f:
                f.write(self.worker_id)
            self._loop()
        except KeyboardInterrupt:
            pass
        except Exception:
            pass
        finally:
            # Always clean up PID file on exit
            try:
                if os.path.exists(self.pidfile):
                    os.remove(self.pidfile)
            except (FileNotFoundError, OSError):
                pass

    def _should_stop(self) -> bool:
        return os.path.exists(self.stop_flag_path)

    def _loop(self) -> None:
        while True:
            if self._should_stop():
                break
            job = fetch_and_lock_next_job(now_utc(), self.worker_id)
            if not job:
                # Check stop flag during sleep too
                for _ in range(int(self.poll_interval * 10)):  # Check every 0.1 seconds
                    if self._should_stop():
                        return
                    time.sleep(0.1)
                continue
            # Check stop flag before processing job
            if self._should_stop():
                break
            self._process_job(job)

    def _process_job(self, job: dict) -> None:
        cfg = get_config()
        backoff_base = int(cfg.get("backoff-base", "2"))
        try:
            # Launch command in a shell, capturing output to avoid cluttering console
            # Suppress stdout, capture stderr for error messages
            result = subprocess.run(
                job["command"],
                shell=True,
                stdout=subprocess.DEVNULL,  # Suppress stdout
                stderr=subprocess.PIPE,  # Capture stderr for error details
                text=True,
                timeout=300,  # 5 minute timeout per job
            )
            if result.returncode == 0:
                complete_job(job["id"])
            else:
                # Capture stderr for error message
                error_msg = result.stderr.strip() if result.stderr else f"Exit code {result.returncode}"
                error = f"Exit code {result.returncode}" + (f": {error_msg[:100]}" if error_msg else "")
                fail_job_retry(
                    job_id=job["id"],
                    attempts=int(job["attempts"]),
                    max_retries=int(job["max_retries"]),
                    backoff_base=backoff_base,
                    error=error,
                )
        except subprocess.TimeoutExpired:
            error = "Job execution timed out after 5 minutes"
            fail_job_retry(
                job_id=job["id"],
                attempts=int(job["attempts"]),
                max_retries=int(job["max_retries"]),
                backoff_base=backoff_base,
                error=error,
            )
        except FileNotFoundError as exc:
            error = f"Command not found: {exc}"
            fail_job_retry(
                job_id=job["id"],
                attempts=int(job["attempts"]),
                max_retries=int(job["max_retries"]),
                backoff_base=backoff_base,
                error=error,
            )
        except Exception as exc:  # noqa: BLE001 broad for worker resilience
            error = f"Unhandled error: {exc}"
            fail_job_retry(
                job_id=job["id"],
                attempts=int(job["attempts"]),
                max_retries=int(job["max_retries"]),
                backoff_base=backoff_base,
                error=error,
            )


def write_stop_flag() -> None:
    ensure_dirs()
    path = os.path.join(APP_DIRS["run"], "stop")
    with open(path, "w", encoding="utf-8") as f:
        f.write(isoformat(now_utc()))


def clear_stop_flag() -> None:
    path = os.path.join(APP_DIRS["run"], "stop")
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


