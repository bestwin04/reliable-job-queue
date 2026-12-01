"""SQLite-backed job queue: priorities, delays, leases, exponential backoff, dead-letter."""
from __future__ import annotations

import json
import sqlite3
import time
from dataclasses import dataclass
from typing import Any, Callable

PENDING, RUNNING, DONE, DEAD = "pending", "running", "done", "dead"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    name          TEXT    NOT NULL,
    payload       TEXT    NOT NULL,
    status        TEXT    NOT NULL DEFAULT 'pending',
    priority      INTEGER NOT NULL DEFAULT 0,
    attempts      INTEGER NOT NULL DEFAULT 0,
    max_attempts  INTEGER NOT NULL DEFAULT 3,
    run_at        REAL    NOT NULL,
    lease_expires REAL,
    last_error    TEXT,
    result        TEXT,
    created_at    REAL    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_ready ON jobs(status, run_at, priority);
"""


@dataclass(frozen=True)
class Job:
    id: int
    name: str
    payload: Any
    status: str
    priority: int
    attempts: int
    max_attempts: int
    run_at: float
    last_error: str | None
    result: Any


class JobQueue:
    def __init__(self, path: str, clock: Callable[[], float] = time.time,
                 backoff_base: float = 2.0, backoff_cap: float = 300.0):
        if backoff_base < 0 or backoff_cap < 0:
            raise ValueError("backoff values must be non-negative")
        self.path, self.clock = path, clock
        self.backoff_base, self.backoff_cap = backoff_base, backoff_cap
        with self._conn() as c:
            c.executescript(_SCHEMA)

    def _conn(self) -> sqlite3.Connection:
        c = sqlite3.connect(self.path, timeout=30, isolation_level=None)  # we manage transactions
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        return c

    @staticmethod
    def _job(r: sqlite3.Row) -> Job:
        return Job(r["id"], r["name"], json.loads(r["payload"]), r["status"], r["priority"], r["attempts"],
                   r["max_attempts"], r["run_at"], r["last_error"],
                   json.loads(r["result"]) if r["result"] is not None else None)

    # ---- producer ----
    def enqueue(self, name: str, payload: Any = None, *, priority: int = 0,
                max_attempts: int = 3, delay: float = 0.0) -> int:
        if not name:
            raise ValueError("job name required")
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if delay < 0:
            raise ValueError("delay must be >= 0")
        now = self.clock()
        body = json.dumps(payload)  # raises TypeError on non-serialisable payloads
        c = self._conn()
        try:
            cur = c.execute(
                "INSERT INTO jobs(name,payload,priority,max_attempts,run_at,created_at) VALUES(?,?,?,?,?,?)",
                (name, body, priority, max_attempts, now + delay, now))
            return cur.lastrowid
        finally:
            c.close()

    # ---- consumer ----
    def claim(self, lease_seconds: float = 30.0) -> Job | None:
        """Atomically take the best ready job. Expired leases are reclaimed."""
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        now = self.clock()
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")  # write lock => no two workers get the same row
            row = c.execute(
                """SELECT * FROM jobs
                   WHERE (status='pending' AND run_at<=?) OR (status='running' AND lease_expires<=?)
                   ORDER BY priority DESC, run_at ASC, id ASC LIMIT 1""", (now, now)).fetchone()
            if row is None:
                c.execute("COMMIT")
                return None
            if row["attempts"] >= row["max_attempts"]:  # lease expired on the last attempt
                c.execute("UPDATE jobs SET status='dead', last_error=COALESCE(last_error,'lease expired'), "
                          "lease_expires=NULL WHERE id=?", (row["id"],))
                c.execute("COMMIT")
                return self.claim(lease_seconds)
            c.execute("UPDATE jobs SET status='running', attempts=attempts+1, lease_expires=? WHERE id=?",
                      (now + lease_seconds, row["id"]))
            c.execute("COMMIT")
        except BaseException:
            if c.in_transaction:
                c.execute("ROLLBACK")
            raise
        finally:
            c.close()
        return self.get(row["id"])

    def complete(self, job_id: int, result: Any = None) -> None:
        self._update_running(job_id, "status='done', lease_expires=NULL, result=?", (json.dumps(result),))

    def fail(self, job_id: int, error: str) -> str:
        """Record a failure. Returns the new status: 'pending' (will retry) or 'dead'."""
        job = self.get(job_id)
        if job.status != RUNNING:
            raise ValueError(f"job {job_id} is not running (status={job.status})")
        if job.attempts >= job.max_attempts:
            self._update_running(job_id, "status='dead', lease_expires=NULL, last_error=?", (error,))
            return DEAD
        delay = min(self.backoff_base * (2 ** (job.attempts - 1)), self.backoff_cap)
        self._update_running(job_id, "status='pending', lease_expires=NULL, last_error=?, run_at=?",
                             (error, self.clock() + delay))
        return PENDING

    def _update_running(self, job_id: int, assignments: str, params: tuple) -> None:
        c = self._conn()
        try:
            cur = c.execute(f"UPDATE jobs SET {assignments} WHERE id=? AND status='running'", (*params, job_id))
            if cur.rowcount == 0:
                raise ValueError(f"job {job_id} is not running")
        finally:
            c.close()

    # ---- inspection / admin ----
    def get(self, job_id: int) -> Job:
        c = self._conn()
        try:
            r = c.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        finally:
            c.close()
        if r is None:
            raise KeyError(job_id)
        return self._job(r)

    def stats(self) -> dict[str, int]:
        c = self._conn()
        try:
            rows = c.execute("SELECT status, COUNT(*) n FROM jobs GROUP BY status").fetchall()
        finally:
            c.close()
        out = {PENDING: 0, RUNNING: 0, DONE: 0, DEAD: 0}
        out.update({r["status"]: r["n"] for r in rows})
        return out

    def dead_jobs(self) -> list[Job]:
        c = self._conn()
        try:
            rows = c.execute("SELECT * FROM jobs WHERE status='dead' ORDER BY id").fetchall()
        finally:
            c.close()
        return [self._job(r) for r in rows]

    def requeue_dead(self, job_id: int) -> None:
        c = self._conn()
        try:
            cur = c.execute("UPDATE jobs SET status='pending', attempts=0, run_at=?, last_error=NULL "
                            "WHERE id=? AND status='dead'", (self.clock(), job_id))
            if cur.rowcount == 0:
                raise ValueError(f"job {job_id} is not dead")
        finally:
            c.close()
