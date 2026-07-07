"""
Pydantic models shared across the control plane API.
"""
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field


class JobStatus(str, Enum):
    PENDING = "PENDING"       # sitting in the queue, unassigned
    ASSIGNED = "ASSIGNED"     # handed to a worker, not yet started
    RUNNING = "RUNNING"       # worker is actively executing it
    COMPLETED = "COMPLETED"   # finished successfully
    FAILED = "FAILED"         # exhausted retries or hit a fatal error


class WorkerStatus(str, Enum):
    ALIVE = "ALIVE"
    DEAD = "DEAD"


class JobSubmitRequest(BaseModel):
    # "command" is a tiny DSL so the demo doesn't need real shell execution.
    # Supported forms: "sleep:N", "fail", "flaky:N", "compute:fib:N"
    command: str
    idempotency_key: Optional[str] = None
    max_retries: int = 3


class JobRecord(BaseModel):
    id: str
    idempotency_key: Optional[str] = None
    command: str
    status: JobStatus
    retries: int = 0
    max_retries: int = 3
    assigned_worker: Optional[str] = None
    result: Optional[str] = None
    created_at: float
    updated_at: float


class WorkerRegisterResponse(BaseModel):
    worker_id: str


class HeartbeatRequest(BaseModel):
    pass


class JobReportRequest(BaseModel):
    job_id: str
    status: JobStatus
    result: Optional[str] = None


class WorkerRecord(BaseModel):
    id: str
    status: WorkerStatus
    current_job_id: Optional[str] = None
    last_heartbeat: float
