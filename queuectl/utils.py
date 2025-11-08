import os
import json
from datetime import datetime, timezone
from typing import Any, Dict


APP_DIRS = {
    "data": os.path.join(os.getcwd(), "data"),
    "run": os.path.join(os.getcwd(), "run"),
    "workers": os.path.join(os.getcwd(), "run", "workers"),
}


def ensure_dirs() -> None:
    for path in APP_DIRS.values():
        os.makedirs(path, exist_ok=True)


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def isoformat(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_job_json(job_str: str) -> Dict[str, Any]:
    # Support @file syntax
    s = job_str.strip()
    if s.startswith("@") and len(s) > 1:
        path = s[1:]
        with open(path, "r", encoding="utf-8") as f:
            s = f.read()
    # Tolerate accidental surrounding quotes from shells
    if (s.startswith("'") and s.endswith("'")) or (s.startswith('"') and s.endswith('"')):
        s = s[1:-1]
    try:
        return json.loads(s)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid job JSON: {exc}") from exc


def read_text(path: str) -> str:
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


def write_text(path: str, content: str) -> None:
    with open(path, "w", encoding="utf-8") as f:
        f.write(content)


