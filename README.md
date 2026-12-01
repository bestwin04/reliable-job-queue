# Reliable Job Queue

A small, dependency-free background job queue in Python on top of SQLite. It covers the parts of a task queue that are easy to get wrong: atomic claiming, retries with exponential backoff, crash recovery through leases, and a dead-letter state.

## Features
- **Atomic claim**: `BEGIN IMMEDIATE` makes sure two workers never get the same job (tested with 8 threads racing for 60 jobs).
- **Priorities and delayed jobs**: higher priority first, FIFO within a priority.
- **Retries with exponential backoff**: `base * 2^(attempt-1)`, capped.
- **Leases**: if a worker dies mid-job, the lease expires and another worker picks the job up. If it was the last attempt, the job goes to `dead`.
- **Dead-letter and requeue**: inspect failures and requeue them.
- **Injectable clock**: all time-based behaviour is tested deterministically with a fake clock.

## Quick start
```python
from jobqueue import JobQueue, Worker

q = JobQueue("jobs.db")
q.enqueue("send_email", {"to": "a@b.com"}, priority=5, max_attempts=4)

def send_email(payload):
    ...  # raise to trigger a retry
    return "sent"

Worker(q, {"send_email": send_email}).drain()
print(q.stats())   # {'pending': 0, 'running': 0, 'done': 1, 'dead': 0}
```

CLI:
```bash
python -m jobqueue.cli --db jobs.db enqueue send_email '{"to":"a@b.com"}' --priority 5
python -m jobqueue.cli --db jobs.db work myapp.tasks:HANDLERS
python -m jobqueue.cli --db jobs.db stats
python -m jobqueue.cli --db jobs.db dead
python -m jobqueue.cli --db jobs.db requeue 3
```

## Job lifecycle
`pending` -> `running` -> `done`
`running` -> (error) -> `pending` (after backoff) -> ... -> `dead` once `max_attempts` is reached.

## Tests
```bash
pip install -r requirements.txt
pytest -q          # 41 tests: queue semantics, worker behaviour, concurrency, CLI
```

## Design notes
- SQLite in WAL mode with one short-lived connection per operation keeps it safe across threads and processes sharing a file.
- Delivery is **at-least-once**: a handler can run twice if its lease expires while it is still running, so handlers should be idempotent.
- Not aimed at high throughput; for that use Redis or a broker. This is about getting the correctness details right.
