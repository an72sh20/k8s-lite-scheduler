"""
Shared fixtures for the test suite.

Each test module gets a fresh control plane subprocess on a clean SQLite
file, so tests don't leak state into each other. Workers are started and
torn down per-test via the `spawn_worker` fixture factory.
"""
import os
import signal
import subprocess
import sys
import time

import httpx
import pytest

BASE_URL = "http://localhost:8000"
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def wait_for_server(timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            httpx.get(f"{BASE_URL}/status", timeout=1)
            return True
        except (httpx.ConnectError, httpx.ReadTimeout):
            time.sleep(0.2)
    return False


@pytest.fixture()
def server():
    """Starts a fresh control plane for a single test, with a clean DB."""
    db_path = os.path.join(PROJECT_ROOT, "scheduler.db")
    if os.path.exists(db_path):
        os.remove(db_path)

    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "control_plane.main:app", "--port", "8000"],
        cwd=PROJECT_ROOT,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    assert wait_for_server(), "control plane never came up"

    yield BASE_URL

    proc.send_signal(signal.SIGTERM)
    proc.wait(timeout=5)
    if os.path.exists(db_path):
        os.remove(db_path)


@pytest.fixture()
def spawn_worker():
    """Factory fixture: call spawn_worker() to start a worker, it gets
    cleaned up automatically at the end of the test regardless of outcome."""
    procs = []

    def _spawn():
        p = subprocess.Popen(
            [sys.executable, "-m", "worker.worker", "--url", BASE_URL],
            cwd=PROJECT_ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        procs.append(p)
        return p

    yield _spawn

    for p in procs:
        if p.poll() is None:  # still running
            p.send_signal(signal.SIGKILL)
            p.wait(timeout=5)


def poll_job(base_url, job_id, predicate, timeout=15, interval=0.5):
    """Poll GET /jobs/{id} until predicate(job) is True or timeout hits.
    Returns the last job snapshot seen either way."""
    deadline = time.time() + timeout
    job = httpx.get(f"{base_url}/jobs/{job_id}").json()
    while time.time() < deadline:
        if predicate(job):
            return job
        time.sleep(interval)
        job = httpx.get(f"{base_url}/jobs/{job_id}").json()
    return job
