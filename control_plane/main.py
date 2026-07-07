"""
DevOps note: run with `uvicorn control_plane.main:app --reload --port 8000`
from the project root (k8s-lite-scheduler/).

This is the control plane of a mini Kubernetes-like scheduler:
- Jobs are submitted here and queued.
- Workers register, poll for jobs, send heartbeats, and report results.
- A background task (scheduler.monitor_loop) detects dead workers via
  missed heartbeats and requeues their in-flight job onto another worker.
"""
import asyncio
import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException

from . import db
from .models import (
    JobSubmitRequest, JobRecord, WorkerRegisterResponse,
    JobReportRequest, JobStatus, WorkerRecord,
)
from .scheduler import monitor_loop

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await db.init_db()
    task = asyncio.create_task(monitor_loop())
    yield
    task.cancel()


app = FastAPI(title="k8s-lite control plane", lifespan=lifespan)


# ---------- Job submission & inspection ----------

@app.post("/jobs", response_model=JobRecord)
async def submit_job(req: JobSubmitRequest):
    job = await db.create_job(req.command, req.idempotency_key, req.max_retries)
    return job


@app.get("/jobs", response_model=list[JobRecord])
async def get_jobs():
    return await db.list_jobs()


@app.get("/jobs/{job_id}", response_model=JobRecord)
async def get_job(job_id: str):
    job = await db.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")
    return job


# ---------- Worker lifecycle ----------

@app.post("/workers/register", response_model=WorkerRegisterResponse)
async def register_worker():
    worker_id = await db.register_worker()
    return WorkerRegisterResponse(worker_id=worker_id)


@app.post("/workers/{worker_id}/heartbeat")
async def worker_heartbeat(worker_id: str):
    ok = await db.heartbeat(worker_id)
    if not ok:
        raise HTTPException(status_code=404, detail="unknown worker")
    return {"ok": True}


@app.get("/workers", response_model=list[WorkerRecord])
async def get_workers():
    return await db.list_workers()


# ---------- Job assignment & reporting ----------

@app.get("/workers/{worker_id}/pull-job")
async def pull_job(worker_id: str):
    job = await db.claim_next_pending_job(worker_id)
    if not job:
        return {"job": None}
    return {"job": job}


@app.post("/workers/{worker_id}/report")
async def report_job(worker_id: str, req: JobReportRequest):
    job = await db.get_job(req.job_id)
    if not job:
        raise HTTPException(status_code=404, detail="job not found")

    if req.status == JobStatus.COMPLETED:
        await db.update_job_status(req.job_id, req.status, req.result)
    else:
        # Task-level failure (not a worker crash): route through the same
        # retry/requeue path as worker-death failures, so retry counting
        # is consistent no matter *why* a job failed.
        await db.requeue_job(req.job_id)
    return {"ok": True}


@app.post("/workers/{worker_id}/mark-running/{job_id}")
async def mark_running(worker_id: str, job_id: str):
    await db.update_job_status(job_id, JobStatus.RUNNING)
    return {"ok": True}


# ---------- Dashboard-style snapshot ----------

@app.get("/status")
async def status():
    jobs = await db.list_jobs()
    workers = await db.list_workers()
    counts = {}
    for j in jobs:
        counts[j["status"]] = counts.get(j["status"], 0) + 1
    return {"job_counts": counts, "jobs": jobs, "workers": workers}
