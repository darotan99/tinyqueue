"""Job storage and state transitions."""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Callable, Dict, Iterator, List, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    task         TEXT    NOT NULL,
    payload      TEXT    NOT NULL,
    status       TEXT    NOT NULL DEFAULT 'pending',
    priority     INTEGER NOT NULL DEFAULT 0,
    attempts     INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    run_at       REAL    NOT NULL,
    lease_until  REAL,
    token        TEXT,
    last_error   TEXT,
    created_at   REAL    NOT NULL,
    finished_at  REAL
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (status, priority, run_at);
"""

STATUSES = ("pending", "running", "done", "failed")


@dataclass(frozen=True)
class Job:
    id: int
    task: str
    args: List[Any]
    kwargs: Dict[str, Any]
    status: str
    attempts: int
    max_attempts: int
    run_at: float
    token: Optional[str]
    last_error: Optional[str]


def _to_job(row: sqlite3.Row) -> Job:
    payload = json.loads(row["payload"])
    return Job(
        id=row["id"], task=row["task"], args=payload["args"],
        kwargs=payload["kwargs"], status=row["status"],
        attempts=row["attempts"], max_attempts=row["max_attempts"],
        run_at=row["run_at"], token=row["token"], last_error=row["last_error"],
    )


class Queue:
    """A persistent job queue stored in a single SQLite file."""

    def __init__(self, path: str = "tinyqueue.db") -> None:
        if path == ":memory:":
            raise ValueError("Queue needs a file path; ':memory:' cannot be shared")
        self.path = path
        self.tasks: Dict[str, Callable[..., Any]] = {}
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        return conn

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")  # take the write lock up front
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            conn.execute("COMMIT")
        finally:
            conn.close()

    def task(self, func: Optional[Callable] = None, *, name: Optional[str] = None,
             max_attempts: int = 3) -> Callable:
        """Register a function as a task and give it a ``.delay()`` method."""

        def register(f: Callable) -> Callable:
            task_name = name or f.__name__
            if task_name in self.tasks:
                raise ValueError(f"task {task_name!r} is already registered")
            self.tasks[task_name] = f

            def delay(*args: Any, **kwargs: Any) -> int:
                return self.enqueue(task_name, args, kwargs, max_attempts=max_attempts)

            f.delay = delay  # type: ignore[attr-defined]
            return f

        return register(func) if func is not None else register

    def enqueue(self, task: str, args: Any = (), kwargs: Optional[dict] = None, *,
                delay: float = 0, priority: int = 0, max_attempts: int = 3) -> int:
        """Add a job and return its id. Arguments must be JSON serialisable."""
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        payload = json.dumps({"args": list(args), "kwargs": kwargs or {}})
        now = time.time()
        with self._transaction() as conn:
            cur = conn.execute(
                "INSERT INTO jobs (task, payload, priority, max_attempts, run_at, created_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (task, payload, priority, max_attempts, now + delay, now),
            )
            return cur.lastrowid

    def claim(self, lease: float = 60) -> Optional[Job]:
        """Atomically take the next ready job, or return None."""
        now = time.time()
        with self._transaction() as conn:
            # Jobs whose worker vanished and have no attempts left are failed.
            conn.execute(
                "UPDATE jobs SET status='failed', finished_at=?, token=NULL,"
                " last_error='lease expired' WHERE status='running'"
                " AND lease_until < ? AND attempts >= max_attempts",
                (now, now),
            )
            row = conn.execute(
                "SELECT id FROM jobs WHERE (status='pending' AND run_at <= ?)"
                " OR (status='running' AND lease_until < ?)"
                " ORDER BY priority DESC, run_at, id LIMIT 1",
                (now, now),
            ).fetchone()
            if row is None:
                return None
            conn.execute(
                "UPDATE jobs SET status='running', attempts=attempts+1,"
                " lease_until=?, token=? WHERE id=?",
                (now + lease, uuid.uuid4().hex, row["id"]),
            )
            return _to_job(conn.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone())

    def _update_owned(self, job: Job, assignments: str, values: tuple) -> bool:
        # The token check stops a stale worker overwriting a reclaimed job.
        with self._transaction() as conn:
            cur = conn.execute(
                f"UPDATE jobs SET {assignments} WHERE id=? AND token=? AND status='running'",
                (*values, job.id, job.token),
            )
            return cur.rowcount == 1

    def heartbeat(self, job: Job, lease: float = 60) -> bool:
        return self._update_owned(job, "lease_until=?", (time.time() + lease,))

    def complete(self, job: Job) -> bool:
        return self._update_owned(
            job, "status='done', finished_at=?, token=NULL", (time.time(),))

    def fail(self, job: Job, error: str, retry_delay: float = 0) -> bool:
        """Record a failure. Retries while the job has attempts left."""
        now = time.time()
        if job.attempts < job.max_attempts:
            return self._update_owned(
                job, "status='pending', run_at=?, last_error=?, token=NULL",
                (now + retry_delay, error))
        return self._update_owned(
            job, "status='failed', finished_at=?, last_error=?, token=NULL", (now, error))

    def get(self, job_id: int) -> Optional[Job]:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        finally:
            conn.close()
        return _to_job(row) if row else None

    def stats(self) -> Dict[str, int]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT status, COUNT(*) FROM jobs GROUP BY status").fetchall()
        finally:
            conn.close()
        return {**dict.fromkeys(STATUSES, 0), **{r[0]: r[1] for r in rows}}

    def retry_failed(self) -> int:
        """Move all failed jobs back to pending. Returns how many moved."""
        with self._transaction() as conn:
            return conn.execute(
                "UPDATE jobs SET status='pending', attempts=0, run_at=?, finished_at=NULL"
                " WHERE status='failed'", (time.time(),)).rowcount

    def purge(self, older_than: float = 7 * 86400) -> int:
        """Delete completed jobs older than ``older_than`` seconds."""
        with self._transaction() as conn:
            return conn.execute(
                "DELETE FROM jobs WHERE status='done' AND finished_at <= ?",
                (time.time() - older_than,)).rowcount
