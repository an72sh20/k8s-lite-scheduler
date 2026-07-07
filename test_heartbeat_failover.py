"""
One-shot deterministic test: submit a long job, start a worker, kill the
worker mid-execution, and confirm the control plane detects the death via
missed heartbeats and requeues the job (retry count goes from 0 -> 1).
Then a second worker picks it up and completes it.
"""
import subprocess
import time
import sys
import os
import signal
import httpx

BASE = "http://localhost:8000"

def run():
    os.chdir("/home/claude/k8s-lite-scheduler")
    for f in ["scheduler.db"]:
        if os.path.exists(f):
            os.remove(f)

    server = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "control_plane.main:app", "--port", "8000"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    time.sleep(2)

    try:
        r = httpx.post(f"{BASE}/jobs", json={"command": "sleep:30"})
        job_id = r.json()["id"]
        print(f"[test] submitted job {job_id}")

        worker1 = subprocess.Popen(
            [sys.executable, "-m", "worker.worker", "--url", BASE],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        # wait for job to be picked up
        for _ in range(20):
            time.sleep(0.5)
            job = httpx.get(f"{BASE}/jobs/{job_id}").json()
            if job["status"] in ("ASSIGNED", "RUNNING"):
                break
        print(f"[test] job status before kill: {job['status']}, worker={job['assigned_worker']}")
        assert job["status"] in ("ASSIGNED", "RUNNING"), "job was never picked up"

        print("[test] killing worker1 (SIGKILL) to simulate a crash...")
        worker1.send_signal(signal.SIGKILL)
        worker1.wait()

        # wait past the heartbeat timeout (6s) + monitor interval
        print("[test] waiting for control plane to detect death and requeue...")
        requeued = False
        for _ in range(20):
            time.sleep(1)
            job = httpx.get(f"{BASE}/jobs/{job_id}").json()
            workers = httpx.get(f"{BASE}/workers").json()
            dead = [w for w in workers if w["status"] == "DEAD"]
            if dead and job["status"] == "PENDING" and job["retries"] >= 1:
                requeued = True
                break
        print(f"[test] job after detection: status={job['status']}, retries={job['retries']}")
        print(f"[test] dead workers detected: {len(dead)}")
        assert requeued, "job was not requeued after simulated worker death"
        print("[test] PASS: heartbeat failure detection + requeue works")

        # bring up a second worker to actually finish the job
        worker2 = subprocess.Popen(
            [sys.executable, "-m", "worker.worker", "--url", BASE],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        for _ in range(60):
            time.sleep(1)
            job = httpx.get(f"{BASE}/jobs/{job_id}").json()
            if job["status"] == "COMPLETED":
                break
        print(f"[test] final job status: {job['status']}, result={job['result']}")
        assert job["status"] == "COMPLETED", "second worker never completed the requeued job"
        print("[test] PASS: requeued job completed by a different worker")

        worker2.send_signal(signal.SIGKILL)
        worker2.wait()

    finally:
        server.send_signal(signal.SIGTERM)
        server.wait()

if __name__ == "__main__":
    run()
