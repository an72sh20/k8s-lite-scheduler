"""
Background monitor loop.

This is the "control plane brain": every HEARTBEAT_CHECK_INTERVAL seconds it
scans for workers that have missed HEARTBEAT_TIMEOUT seconds worth of
heartbeats, declares them dead, and requeues whatever job they were holding.
This is the same failure-detection pattern Kubernetes uses with kubelet
node-lease heartbeats and the node controller.
"""
import asyncio
import logging
from . import db

logger = logging.getLogger("scheduler")

HEARTBEAT_TIMEOUT = 6.0        # seconds of silence before a worker is declared dead
HEARTBEAT_CHECK_INTERVAL = 2.0  # how often the monitor loop runs


async def monitor_loop():
    while True:
        try:
            stale_workers = await db.get_stale_alive_workers(HEARTBEAT_TIMEOUT)
            for worker in stale_workers:
                logger.warning("Worker %s missed heartbeat, marking DEAD", worker["id"])
                job_id = worker["current_job_id"]
                await db.mark_worker_dead(worker["id"])
                if job_id:
                    requeued = await db.requeue_job(job_id)
                    if requeued:
                        logger.warning(
                            "Job %s requeued after worker death (attempt %s/%s), new status=%s",
                            job_id, requeued["retries"], requeued["max_retries"], requeued["status"]
                        )
        except Exception:
            logger.exception("monitor_loop tick failed")

        await asyncio.sleep(HEARTBEAT_CHECK_INTERVAL)
