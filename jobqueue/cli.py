from __future__ import annotations

import argparse
import importlib
import json
import sys

from .queue import JobQueue
from .worker import Worker


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="jobq")
    ap.add_argument("--db", default="jobs.db")
    sub = ap.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("enqueue")
    e.add_argument("name")
    e.add_argument("payload", nargs="?", default="null", help="JSON payload")
    e.add_argument("--priority", type=int, default=0)
    e.add_argument("--max-attempts", type=int, default=3)
    e.add_argument("--delay", type=float, default=0)
    sub.add_parser("stats")
    sub.add_parser("dead")
    r = sub.add_parser("requeue")
    r.add_argument("job_id", type=int)
    w = sub.add_parser("work", help="drain the queue with handlers from module:attr (a dict)")
    w.add_argument("handlers", help="e.g. myapp.tasks:HANDLERS")
    a = ap.parse_args(argv)

    q = JobQueue(a.db)
    try:
        if a.cmd == "enqueue":
            print(q.enqueue(a.name, json.loads(a.payload), priority=a.priority,
                            max_attempts=a.max_attempts, delay=a.delay))
        elif a.cmd == "stats":
            print(json.dumps(q.stats()))
        elif a.cmd == "dead":
            for j in q.dead_jobs():
                print(f"{j.id}\t{j.name}\t{(j.last_error or '').splitlines()[0] if j.last_error else ''}")
        elif a.cmd == "requeue":
            q.requeue_dead(a.job_id)
        else:
            mod, _, attr = a.handlers.partition(":")
            handlers = getattr(importlib.import_module(mod), attr)
            print(f"processed {Worker(q, handlers).drain()} jobs")
    except (ValueError, KeyError, json.JSONDecodeError, ImportError, AttributeError) as ex:
        print(f"error: {ex}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
