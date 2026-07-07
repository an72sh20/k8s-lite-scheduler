"""
The headline scenario: kill a worker mid-job and confirm the control plane
detects it via missed heartbeats, requeues the job, and a second worker
picks it up and finishes it.

Note: this test takes roughly 15-20 seconds to run because it has to wait
out the real heartbeat timeout (6s) plus the monitor loop's poll interval.
That's the tradeoff for testing real timing behaviour instead of mocking
it away.
"""
import signal
import httpx
from tests.conftest import poll_job


def test_worker_death_triggers_requeue_and_failover(server, spawn_worker):
    worker1 = spawn_worker()

    resp = httpx.post(f"{server}/jobs", json={"command": "sleep:30"})
    job_id = resp.json()["id"]

    # wait until worker1 has picked it up
    job = poll_job(server, job_id, lambda j: j["status"] in ("ASSIGNED", "RUNNING"), timeout=10)
    assert job["status"] in ("ASSIGNED", "RUNNING"), "job was never picked up by worker1"
    assigned_worker_id = job["assigned_worker"]

    # simulate a crash
    worker1.send_signal(signal.SIGKILL)
    worker1.wait(timeout=5)

    # wait for the monitor loop to notice the missed heartbeats and requeue
    job = poll_job(
        server, job_id,
        lambda j: j["status"] == "PENDING" and j["retries"] >= 1,
        timeout=20,
    )
    assert job["status"] == "PENDING"
    assert job["retries"] == 1

    workers = httpx.get(f"{server}/workers").json()
    dead = next(w for w in workers if w["id"] == assigned_worker_id)
    assert dead["status"] == "DEAD"

    # bring up a second worker to finish the job
    spawn_worker()
    job = poll_job(server, job_id, lambda j: j["status"] == "COMPLETED", timeout=40)
    assert job["status"] == "COMPLETED"
    assert job["result"] == "slept 30.0s"
