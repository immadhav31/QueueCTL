import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, Iterable, Optional, Tuple

from .utils import APP_DIRS, ensure_dirs, isoformat, now_utc


DB_PATH = os.path.join(APP_DIRS["data"], "queue.db")


def _connect() -> sqlite3.Connection:
    ensure_dirs()
    conn = sqlite3.connect(DB_PATH, detect_types=sqlite3.PARSE_DECLTYPES)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


@contextmanager
def get_conn() -> Iterable[sqlite3.Connection]:
    conn = _connect()
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                command TEXT NOT NULL,
                state TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                next_run_at TEXT NOT NULL,
                last_error TEXT,
                worker_id TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_jobs_state_next_run ON jobs(state, next_run_at);

            CREATE TABLE IF NOT EXISTS dlq (
                id TEXT PRIMARY KEY,
                job_json TEXT NOT NULL,
                last_error TEXT,
                failed_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            """
        )
        _ensure_default_config(conn)


def _ensure_default_config(conn: sqlite3.Connection) -> None:
    defaults = {
        "max-retries": "3",
        "backoff-base": "2",
    }
    for k, v in defaults.items():
        conn.execute(
            "INSERT OR IGNORE INTO config(key, value) VALUES(?, ?)", (k, v)
        )


def get_config_all() -> Dict[str, str]:
    with get_conn() as conn:
        rows = conn.execute("SELECT key, value FROM config").fetchall()
        return {r["key"]: r["value"] for r in rows}


def set_config(key: str, value: str) -> None:
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO config(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )


def upsert_job(job: Dict[str, Any]) -> None:
    with get_conn() as conn:
        conn.execute(
            """
            INSERT INTO jobs(id, command, state, attempts, max_retries, created_at, updated_at, next_run_at, last_error, worker_id)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              command=excluded.command,
              state=excluded.state,
              attempts=excluded.attempts,
              max_retries=excluded.max_retries,
              created_at=excluded.created_at,
              updated_at=excluded.updated_at,
              next_run_at=excluded.next_run_at,
              last_error=excluded.last_error,
              worker_id=excluded.worker_id
            """,
            (
                job["id"],
                job["command"],
                job["state"],
                job["attempts"],
                job["max_retries"],
                job["created_at"],
                job["updated_at"],
                job["next_run_at"],
                job.get("last_error"),
                job.get("worker_id"),
            ),
        )


def list_jobs(state: Optional[str] = None) -> Iterable[Dict[str, Any]]:
    with get_conn() as conn:
        if state:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE state = ? ORDER BY created_at ASC",
                (state,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM jobs ORDER BY created_at ASC"
            ).fetchall()
        for r in rows:
            yield dict(r)


def count_jobs_by_state() -> Dict[str, int]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state"
        ).fetchall()
        return {r["state"]: r["cnt"] for r in rows}


def fetch_and_lock_next_job(now: datetime, worker_id: str) -> Optional[Dict[str, Any]]:
    """Atomically claim the next runnable job.
    Picks from pending or failed states whose next_run_at is due.
    """
    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT id FROM jobs
            WHERE (state = 'pending' OR state = 'failed') AND next_run_at <= ?
            ORDER BY created_at ASC
            LIMIT 1
            """,
            (isoformat(now),),
        ).fetchone()
        if not row:
            return None
        job_id = row["id"]
        updated_at = isoformat(now)
        cur = conn.execute(
            "UPDATE jobs SET state='processing', worker_id=?, updated_at=? WHERE id=? AND (state='pending' OR state='failed')",
            (worker_id, updated_at, job_id),
        )
        if cur.rowcount != 1:
            return None
        job_row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        return dict(job_row) if job_row else None


def complete_job(job_id: str) -> None:
    with get_conn() as conn:
        conn.execute(
            "UPDATE jobs SET state='completed', updated_at=?, worker_id=NULL WHERE id=? AND state='processing'",
            (isoformat(now_utc()), job_id),
        )


def fail_job_retry(job_id: str, attempts: int, max_retries: int, backoff_base: int, error: str) -> Tuple[bool, int]:
    """Record a failure and schedule retry.
    Returns (will_retry, new_attempts)
    """
    attempts += 1
    with get_conn() as conn:
        if attempts > max_retries:
            # Move to DLQ and mark dead
            job_row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if job_row:
                job_json = {k: job_row[k] for k in job_row.keys()}
                conn.execute(
                    "INSERT OR REPLACE INTO dlq(id, job_json, last_error, failed_at) VALUES(?, ?, ?, ?)",
                    (job_id, str(job_json), error, isoformat(now_utc())),
                )
                conn.execute(
                    "UPDATE jobs SET state='dead', last_error=?, updated_at=?, worker_id=NULL WHERE id=?",
                    (error, isoformat(now_utc()), job_id),
                )
            return (False, attempts)
        delay_seconds = backoff_base ** attempts
        next_run = isoformat(now_utc())
        # compute next run time
        from datetime import timedelta

        next_dt = now_utc() + timedelta(seconds=delay_seconds)
        next_run = isoformat(next_dt)
        conn.execute(
            "UPDATE jobs SET state='failed', attempts=?, last_error=?, next_run_at=?, updated_at=?, worker_id=NULL WHERE id=?",
            (attempts, error, next_run, isoformat(now_utc()), job_id),
        )
    return (True, attempts)


def dlq_list() -> Iterable[Dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute("SELECT * FROM dlq ORDER BY failed_at DESC").fetchall()
        for r in rows:
            yield dict(r)


def dlq_retry(job_id: str) -> bool:
    with get_conn() as conn:
        row = conn.execute("SELECT * FROM dlq WHERE id=?", (job_id,)).fetchone()
        if not row:
            return False
        # Reset job attempts and state
        conn.execute(
            "UPDATE jobs SET state='pending', attempts=0, last_error=NULL, next_run_at=?, updated_at=? WHERE id=?",
            (isoformat(now_utc()), isoformat(now_utc()), job_id),
        )
        conn.execute("DELETE FROM dlq WHERE id=?", (job_id,))
        return True


