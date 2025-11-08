# queuectl

A CLI-based background job queue system with worker processes, exponential backoff retries, and a Dead Letter Queue (DLQ). Built in Python with SQLite persistence.

## Features
- Enqueue and manage background jobs
- Multiple worker processes with safe locking
- Automatic retries with exponential backoff
- Dead Letter Queue for permanently failed jobs
- Persistent storage (SQLite)
- Graceful shutdown of workers
- Configuration via CLI (max retries, backoff base)

## Quick Start

### Prerequisites
- Python 3.10+

### Setup

```bash
python -m venv .venv
. .venv/Scripts/activate  # Windows PowerShell: .venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
```

### Initialize database (auto-created on first run)
No manual step needed; first command creates the SQLite database in `data/queue.db`.

### Usage Examples

- Enqueue a job:

```bash
python queuectl.py enqueue '{"id":"job1","command":"echo Hello"}'
```

- Start workers (e.g., 3 workers):

```bash
python queuectl.py worker start --count 3
```

- Stop workers gracefully:

```bash
python queuectl.py worker stop
```

- Show status:

```bash
python queuectl.py status
```

- List jobs by state:

```bash
python queuectl.py list --state pending
```

- DLQ operations:

```bash
python queuectl.py dlq list
python queuectl.py dlq retry job1
```

- Config:

```bash
python queuectl.py config get
python queuectl.py config set max-retries 5
python queuectl.py config set backoff-base 3
```

## Architecture Overview

- Storage: SQLite (`data/queue.db`) with tables `jobs`, `dlq`, `config`.
- Job fields: `id`, `command`, `state`, `attempts`, `max_retries`, `created_at`, `updated_at`, `next_run_at`, `last_error`, `worker_id`.
- States: `pending`, `processing`, `completed`, `failed`, `dead`.
- Scheduling: Workers pick jobs where `(state IN ('pending','failed')) AND next_run_at <= now()` using transactional fetch-and-lock (atomic UPDATE state to `processing`).
- Retries: On failure, increment `attempts`, compute `delay = backoff_base ** attempts`, set `next_run_at`, set `state = 'failed'`. When `attempts > max_retries`, move to `dlq` and set job `state = 'dead'`.
- Workers: Background Python processes. Graceful stop via a `run/stop` flag checked between jobs.

## Assumptions & Trade-offs
- Uses SQLite for simplicity and reliability; suitable for single-host scenarios.
- Worker stop uses a shared stop flag rather than OS signals for cross-platform behavior (Windows-friendly).
- Exponential backoff uses integer seconds; base and max retries configurable globally, and can be overridden per job.
- Minimal logging to stdout; job output is not persisted (could be added as an enhancement).

## Testing Instructions

You can run the demo script that exercises the main flows:

```bash
python scripts/demo.py
```

Manual flow:
1. Enqueue jobs (valid and invalid command).
2. Start workers with `--count 2`.
3. Observe retries and DLQ behavior.
4. Stop workers.
5. Re-run `status` and `dlq list` to verify persistence.

## Project Structure

- `queuectl.py` — CLI entrypoint
- `queuectl/` — Modules
  - `cli.py` — CLI command definitions
  - `storage.py` — SQLite access and schema
  - `models.py` — Job model helpers
  - `worker.py` — Worker logic
  - `config.py` — Config management
  - `utils.py` — Utilities
- `data/` — SQLite file location (auto-created)
- `run/` — Runtime files (PID and stop flags)
- `scripts/demo.py` — Demo script

## License
MIT


