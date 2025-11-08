import argparse
import json
import os
import sys
import time
from typing import Optional

from .config import get_config, set_config
from .models import prepare_job
from .storage import (
    count_jobs_by_state,
    dlq_list,
    dlq_retry,
    init_db,
    list_jobs,
    upsert_job,
)
from .utils import ensure_dirs, parse_job_json
from .worker import Worker, clear_stop_flag, write_stop_flag


def _print(obj) -> None:
    if isinstance(obj, (dict, list)):
        print(json.dumps(obj, indent=2))
    else:
        print(obj)


def cmd_enqueue(args: argparse.Namespace) -> int:
    ensure_dirs()
    init_db()
    cfg = get_config()
    if args.job:
        job_dict = parse_job_json(args.job)
    else:
        if not args.id or not args.command:
            print("Either provide JOB JSON or both --id and --command.")
            return 2
        job_dict = {"id": args.id, "command": args.command}
        if args.max_retries is not None:
            job_dict["max_retries"] = int(args.max_retries)
    job = prepare_job(job_dict, int(cfg.get("max-retries", "3")))
    upsert_job(job)
    print(f"Enqueued job {job['id']}")
    return 0


def _spawn_worker_process(count: int) -> None:
    # Spawn background workers using the current Python interpreter
    for _ in range(count):
        if sys.platform.startswith("win"):
            # Use start to detach
            os.spawnl(os.P_NOWAIT, sys.executable, sys.executable, "-m", "queuectl.cli", "worker", "run")
        else:
            pid = os.fork()
            if pid == 0:
                os.execv(sys.executable, [sys.executable, "-m", "queuectl.cli", "worker", "run"])  # child


def cmd_worker(args: argparse.Namespace) -> int:
    ensure_dirs()
    init_db()
    if args.action == "start":
        clear_stop_flag()
        count = int(args.count or 1)
        _spawn_worker_process(count)
        print(f"Started {count} worker(s)")
        return 0
    if args.action == "run":
        w = Worker()
        w.start()
        return 0
    if args.action == "stop":
        write_stop_flag()
        # Wait a bit for workers to see the flag
        time.sleep(1)
        # Clean up stale PID files
        _get_active_workers()  # This also cleans up stale files
        print("Signaled workers to stop. They will exit after current job.")
        return 0
    print("Unknown worker action")
    return 1


def _get_active_workers() -> int:
    """Count actually running workers by checking if PID processes exist."""
    run_workers_dir = os.path.join(os.getcwd(), "run", "workers")
    try:
        pid_files = [f for f in os.listdir(run_workers_dir) if f.endswith(".pid")]
    except FileNotFoundError:
        return 0
    
    active_count = 0
    stale_files = []
    
    for pid_file in pid_files:
        try:
            pid = int(pid_file.replace(".pid", ""))
            # Check if process is actually running
            is_running = False
            if sys.platform.startswith("win"):
                # Windows: try to open process handle to check if it exists
                try:
                    import ctypes
                    PROCESS_QUERY_INFORMATION = 0x1000
                    handle = ctypes.windll.kernel32.OpenProcess(PROCESS_QUERY_INFORMATION, False, pid)
                    if handle:
                        ctypes.windll.kernel32.CloseHandle(handle)
                        is_running = True
                    else:
                        is_running = False
                except Exception:
                    is_running = False
            else:
                # Unix/Linux: use os.kill with signal 0
                try:
                    os.kill(pid, 0)
                    is_running = True
                except (OSError, ProcessLookupError):
                    is_running = False
            
            if is_running:
                active_count += 1
            else:
                stale_files.append(pid_file)
        except (ValueError, OSError):
            stale_files.append(pid_file)
    
    # Clean up stale PID files
    for stale_file in stale_files:
        try:
            os.remove(os.path.join(run_workers_dir, stale_file))
        except OSError:
            pass
    
    return active_count


def cmd_status(_: argparse.Namespace) -> int:
    ensure_dirs()
    init_db()
    counts = count_jobs_by_state()
    active_workers = _get_active_workers()
    _print({"jobs": counts, "active_workers": active_workers})
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    ensure_dirs()
    init_db()
    jobs = list(list_jobs(state=args.state))
    _print(jobs)
    return 0


def cmd_dlq(args: argparse.Namespace) -> int:
    ensure_dirs()
    init_db()
    if args.dlq_action == "list":
        _print(list(dlq_list()))
        return 0
    if args.dlq_action == "retry":
        ok = dlq_retry(args.job_id)
        print("Retry scheduled" if ok else "Job not found in DLQ")
        return 0 if ok else 1
    print("Unknown dlq action")
    return 1


def cmd_config(args: argparse.Namespace) -> int:
    ensure_dirs()
    init_db()
    if args.config_action == "get":
        _print(get_config())
        return 0
    if args.config_action == "set":
        set_config(args.key, str(args.value))
        print("Config updated")
        return 0
    return 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="queuectl", description="Background job queue controller")
    sub = parser.add_subparsers(dest="cmd")

    p_enqueue = sub.add_parser("enqueue", help="Enqueue a job")
    p_enqueue.add_argument("job", nargs="?", help="Job JSON or @file. Alternatively use --id/--command.")
    p_enqueue.add_argument("--id", help="Job id")
    p_enqueue.add_argument("--command", help="Command to execute")
    p_enqueue.add_argument("--max-retries", type=int, help="Override max retries for this job")
    p_enqueue.set_defaults(func=cmd_enqueue)

    p_worker = sub.add_parser("worker", help="Manage workers")
    p_worker_sub = p_worker.add_subparsers(dest="action")

    p_worker_start = p_worker_sub.add_parser("start", help="Start workers")
    p_worker_start.add_argument("--count", type=int, default=1, help="Number of workers to start")
    p_worker_start.set_defaults(func=cmd_worker)

    p_worker_run = p_worker_sub.add_parser("run", help=argparse.SUPPRESS)
    p_worker_run.set_defaults(func=cmd_worker)

    p_worker_stop = p_worker_sub.add_parser("stop", help="Stop workers gracefully")
    p_worker_stop.set_defaults(func=cmd_worker)

    p_status = sub.add_parser("status", help="Show job and worker status")
    p_status.set_defaults(func=cmd_status)

    p_list = sub.add_parser("list", help="List jobs")
    p_list.add_argument("--state", choices=["pending", "processing", "completed", "failed", "dead"], help="Filter by state")
    p_list.set_defaults(func=cmd_list)

    p_dlq = sub.add_parser("dlq", help="Dead Letter Queue operations")
    p_dlq_sub = p_dlq.add_subparsers(dest="dlq_action")
    p_dlq_list = p_dlq_sub.add_parser("list", help="List DLQ jobs")
    p_dlq_list.set_defaults(func=cmd_dlq)
    p_dlq_retry = p_dlq_sub.add_parser("retry", help="Retry a DLQ job")
    p_dlq_retry.add_argument("job_id")
    p_dlq_retry.set_defaults(func=cmd_dlq)

    p_cfg = sub.add_parser("config", help="Get/Set configuration")
    p_cfg_sub = p_cfg.add_subparsers(dest="config_action")
    p_cfg_get = p_cfg_sub.add_parser("get", help="Get all config")
    p_cfg_get.set_defaults(func=cmd_config)
    p_cfg_set = p_cfg_sub.add_parser("set", help="Set a config key")
    p_cfg_set.add_argument("key", choices=["max-retries", "backoff-base"])
    p_cfg_set.add_argument("value")
    p_cfg_set.set_defaults(func=cmd_config)

    return parser


def main(argv: Optional[list] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return 1
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())


