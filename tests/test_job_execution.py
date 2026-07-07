"""
Covers the behaviours we've been checking by hand with curl:
- a basic job runs to completion
- idempotency key prevents duplicate job creation
- a flaky task retries and eventually succeeds
- a task that always fails ends up FAILED once retries are exhausted
"""
import httpx
from tests.conftest import poll_job


def test_basic_job_completes(server, spawn_worker):
    spawn_worker()

    resp = httpx.post(f"{server}/jobs", json={"command": "sleep:2"})
    job_id = resp.json()["id"]
    assert resp.json()["status"] == "PENDING"

    job = poll_job(server, job_id, lambda j: j["status"] == "COMPLETED")
    assert job["status"] == "COMPLETED"
    assert job["result"] == "slept 2.0s"


def test_idempotency_key_prevents_duplicate(server, spawn_worker):
    payload = {"command": "sleep:1", "idempotency_key": "nightly-report"}

    first = httpx.post(f"{server}/jobs", json=payload).json()
    second = httpx.post(f"{server}/jobs", json=payload).json()

    assert first["id"] == second["id"]

    all_jobs = httpx.get(f"{server}/jobs").json()
    matching = [j for j in all_jobs if j["idempotency_key"] == "nightly-report"]
    assert len(matching) == 1, "duplicate job was created despite matching idempotency_key"


def test_flaky_job_retries_then_succeeds(server, spawn_worker):
    spawn_worker()

    resp = httpx.post(f"{server}/jobs", json={"command": "flaky:3", "max_retries": 5})
    job_id = resp.json()["id"]

    job = poll_job(server, job_id, lambda j: j["status"] in ("COMPLETED", "FAILED"), timeout=20)
    assert job["status"] == "COMPLETED"
    assert job["retries"] == 2, "expected two failures before the third attempt succeeded"
    assert "attempt 3" in job["result"]


def test_job_fails_after_exhausting_retries(server, spawn_worker):
    spawn_worker()

    resp = httpx.post(f"{server}/jobs", json={"command": "fail", "max_retries": 2})
    job_id = resp.json()["id"]

    job = poll_job(server, job_id, lambda j: j["status"] == "FAILED", timeout=20)
    assert job["status"] == "FAILED"
    assert job["retries"] == 3  # initial attempt + 2 retries, then exhausted
