"""
Worker node client.

Run with: python -m worker.worker --url http://localhost:8000
Optional: --crash-after N   -> process exits abruptly after completing N jobs,
                               so you can demo heartbeat-based failure detection
                               and job reassignment live.

The worker does three things concurrently:
1. Sends a heartbeat every HEARTBEAT_INTERVAL seconds (own asyncio task).
2. Polls for a job to run, executes it, reports the result.
3. Interprets a tiny task DSL so the demo doesn't need real shell execution:
   - "sleep:N"      -> sleeps N seconds, then succeeds
   - "fail"         -> fails immediately (job-level failure, not a worker crash)
   - "flaky:N"      -> fails on the first N-1 attempts, succeeds on attempt N
   - "compute:fib:N"-> computes fib(N) to simulate CPU-bound work
"""
import argparse
import asyncio
import logging
import sys
import httpx

logging.basicConfig(level=logging.INFO, format="%(asctime)s [worker] %(message)s")
logger = logging.getLogger("worker")

HEARTBEAT_INTERVAL = 2.0
POLL_INTERVAL = 1.0


def fib(n: int) -> int:
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a


async def execute_command(command: str, retries: int) -> tuple[str, str]:
    """Returns (status, result_message). status is 'COMPLETED' or 'FAILED'."""
    parts = command.split(":")
    kind = parts[0]

    if kind == "sleep":
        seconds = float(parts[1]) if len(parts) > 1 else 1.0
        await asyncio.sleep(seconds)
        return "COMPLETED", f"slept {seconds}s"

    if kind == "fail":
        return "FAILED", "task intentionally failed"

    if kind == "flaky":
        threshold = int(parts[1]) if len(parts) > 1 else 2
        if retries + 1 < threshold:
            return "FAILED", f"flaky failure (attempt {retries + 1}/{threshold})"
        return "COMPLETED", f"succeeded on attempt {retries + 1}"

    if kind == "compute" and len(parts) == 3 and parts[1] == "fib":
        n = int(parts[2])
        result = fib(n)
        return "COMPLETED", f"fib({n}) = {result}"

    return "FAILED", f"unrecognized command: {command}"


async def heartbeat_loop(client: httpx.AsyncClient, base_url: str, worker_id: str):
    while True:
        try:
            await client.post(f"{base_url}/workers/{worker_id}/heartbeat")
        except Exception as e:
            logger.warning("heartbeat failed: %s", e)
        await asyncio.sleep(HEARTBEAT_INTERVAL)


async def work_loop(client: httpx.AsyncClient, base_url: str, worker_id: str, crash_after: int | None):
    completed_count = 0
    while True:
        resp = await client.get(f"{base_url}/workers/{worker_id}/pull-job")
        job = resp.json().get("job")

        if not job:
            await asyncio.sleep(POLL_INTERVAL)
            continue

        job_id = job["id"]
        command = job["command"]
        retries = job["retries"]
        logger.info("picked up job %s: %s (retry %s)", job_id, command, retries)

        await client.post(f"{base_url}/workers/{worker_id}/mark-running/{job_id}")
        status, result = await execute_command(command, retries)
        logger.info("job %s finished: %s (%s)", job_id, status, result)

        await client.post(
            f"{base_url}/workers/{worker_id}/report",
            json={"job_id": job_id, "status": status, "result": result},
        )

        completed_count += 1
        if crash_after is not None and completed_count >= crash_after:
            logger.warning("simulated crash after %s completed jobs. exiting NOW.", completed_count)
            sys.exit(1)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--crash-after", type=int, default=None,
                         help="exit abruptly after N completed jobs, to demo failure detection")
    args = parser.parse_args()

    async with httpx.AsyncClient(timeout=30.0) as client:
        resp = await client.post(f"{args.url}/workers/register")
        worker_id = resp.json()["worker_id"]
        logger.info("registered as worker %s", worker_id)

        await asyncio.gather(
            heartbeat_loop(client, args.url, worker_id),
            work_loop(client, args.url, worker_id, args.crash_after),
        )


if __name__ == "__main__":
    asyncio.run(main())
