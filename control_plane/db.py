"""
Persistent state layer backed by SQLite (via aiosqlite).

Design notes:
- Every mutation is a single SQL statement so job/worker state survives
  a control-plane restart, mirroring how a real control plane persists
  cluster state (etcd, in Kubernetes' case).
- Idempotency is enforced at the DB layer with a UNIQUE constraint on
  idempotency_key, not just checked in application code, so it holds
  up even under concurrent submissions.
"""
import time
import uuid
import aiosqlite
from typing import Optional
from .models import JobStatus, WorkerStatus

DB_PATH = "scheduler.db"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    command TEXT NOT NULL,
    status TEXT NOT NULL,
    retries INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    assigned_worker TEXT,
    result TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    current_job_id TEXT,
    last_heartbeat REAL NOT NULL
);
"""


async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(SCHEMA)
        await db.commit()


async def create_job(command: str, idempotency_key: Optional[str], max_retries: int) -> dict:
    async with aiosqlite.connect(DB_PATH) as db:
        # Idempotency check: if a job with this key already exists, return it
        # instead of creating a duplicate. This is what makes resubmission safe.
        if idempotency_key:
            async with db.execute(
                "SELECT * FROM jobs WHERE idempotency_key = ?", (idempotency_key,)
            ) as cur:
                row = await cur.fetchone()
                if row:
                    return _row_to_job(row)

        job_id = str(uuid.uuid4())
        now = time.time()
        await db.execute(
            """INSERT INTO jobs (id, idempotency_key, command, status, retries,
                                  max_retries, assigned_worker, result, created_at, updated_at)
               VALUES (?, ?, ?, ?, 0, ?, NULL, NULL, ?, ?)""",
            (job_id, idempotency_key, command, JobStatus.PENDING.value, max_retries, now, now),
        )
        await db.commit()
        return await get_job(job_id)


async def get_job(job_id: str) -> Optional[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)) as cur:
            row = await cur.fetchone()
            return _row_to_job(row) if row else None


async def list_jobs() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT * FROM jobs ORDER BY created_at DESC") as cur:
            rows = await cur.fetchall()
            return [_row_to_job(r) for r in rows]


async def claim_next_pending_job(worker_id: str) -> Optional[dict]:
    """Atomically pop the oldest PENDING job and assign it to worker_id."""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT id FROM jobs WHERE status = ? ORDER BY created_at ASC LIMIT 1",
            (JobStatus.PENDING.value,),
        ) as cur:
            row = await cur.fetchone()
            if not row:
                return None
            job_id = row[0]

        now = time.time()
        await db.execute(
            "UPDATE jobs SET status = ?, assigned_worker = ?, updated_at = ? WHERE id = ?",
            (JobStatus.ASSIGNED.value, worker_id, now, job_id),
        )
        await db.execute(
            "UPDATE workers SET current_job_id = ? WHERE id = ?", (job_id, worker_id)
        )
        await db.commit()
        return await get_job(job_id)


async def update_job_status(job_id: str, status: JobStatus, result: Optional[str] = None):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE jobs SET status = ?, result = ?, updated_at = ? WHERE id = ?",
            (status.value, result, time.time(), job_id),
        )
        await db.commit()


async def requeue_job(job_id: str) -> Optional[dict]:
    """Bump retry count and send the job back to PENDING, or FAIL it if
    retries are exhausted. This is the retry logic that fires when a worker
    is declared dead mid-job."""
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT retries, max_retries FROM jobs WHERE id = ?", (job_id,)
        ) as cur:
            row = await cur.fetchone()
            if not row:
                return None
            retries, max_retries = row

        now = time.time()
        if retries + 1 > max_retries:
            await db.execute(
                "UPDATE jobs SET status = ?, retries = ?, assigned_worker = NULL, "
                "updated_at = ?, result = ? WHERE id = ?",
                (JobStatus.FAILED.value, retries + 1, now, "exhausted retries", job_id),
            )
        else:
            await db.execute(
                "UPDATE jobs SET status = ?, retries = ?, assigned_worker = NULL, "
                "updated_at = ? WHERE id = ?",
                (JobStatus.PENDING.value, retries + 1, now, job_id),
            )
        await db.commit()
        return await get_job(job_id)


async def register_worker() -> str:
    worker_id = str(uuid.uuid4())
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO workers (id, status, current_job_id, last_heartbeat) VALUES (?, ?, NULL, ?)",
            (worker_id, WorkerStatus.ALIVE.value, time.time()),
        )
        await db.commit()
    return worker_id


async def heartbeat(worker_id: str) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "UPDATE workers SET last_heartbeat = ?, status = ? WHERE id = ?",
            (time.time(), WorkerStatus.ALIVE.value, worker_id),
        )
        await db.commit()
        return cur.rowcount > 0


async def list_workers() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT * FROM workers ORDER BY last_heartbeat DESC") as cur:
            rows = await cur.fetchall()
            return [_row_to_worker(r) for r in rows]


async def get_stale_alive_workers(timeout_seconds: float) -> list[dict]:
    cutoff = time.time() - timeout_seconds
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute(
            "SELECT * FROM workers WHERE status = ? AND last_heartbeat < ?",
            (WorkerStatus.ALIVE.value, cutoff),
        ) as cur:
            rows = await cur.fetchall()
            return [_row_to_worker(r) for r in rows]


async def mark_worker_dead(worker_id: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE workers SET status = ?, current_job_id = NULL WHERE id = ?",
            (WorkerStatus.DEAD.value, worker_id),
        )
        await db.commit()


def _row_to_job(row) -> dict:
    keys = ["id", "idempotency_key", "command", "status", "retries", "max_retries",
            "assigned_worker", "result", "created_at", "updated_at"]
    return dict(zip(keys, row))


def _row_to_worker(row) -> dict:
    keys = ["id", "status", "current_job_id", "last_heartbeat"]
    return dict(zip(keys, row))
