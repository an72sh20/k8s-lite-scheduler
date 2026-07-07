# k8s-lite: Distributed Job Scheduler

A miniature version of a Kubernetes-style control plane / worker architecture.
You submit jobs, workers pull and execute them, and if a worker dies mid-job
the control plane notices (missed heartbeats) and reassigns the job to a
healthy worker, with retry limits.

## Architecture

```
                POST /jobs
                    |
                    v
   +-----------------------------+
   |        Control Plane        |   <-- FastAPI, SQLite-backed state
   |  - job queue (PENDING/...)  |
   |  - worker registry          |
   |  - heartbeat monitor loop   |
   +-----------------------------+
        ^        |         ^
        |        |         |
  heartbeat   pull-job   report
        |        |         |
   +---------+ +---------+ +---------+
   | Worker A| | Worker B| | Worker C|
   +---------+ +---------+ +---------+
```

- **Control plane** (`control_plane/`): FastAPI app. Owns all state in SQLite
  (`scheduler.db`), so it survives restarts. A background asyncio task
  (`scheduler.py`) runs every 2 seconds, checking whether any worker has gone
  more than 6 seconds without a heartbeat. If so, it marks that worker DEAD
  and requeues whatever job it was holding.
- **Worker** (`worker/worker.py`): a client that registers itself, sends a
  heartbeat every 2 seconds on its own asyncio task, and separately polls for
  jobs, executes them, and reports back.
- **Idempotency**: job submissions can include an `idempotency_key`. Resubmitting
  the same key returns the existing job instead of creating a duplicate,
  enforced with a `UNIQUE` constraint at the database layer.
- **Retries**: every job has `retries` / `max_retries`. Both a task-level
  failure (the job itself failed) and a worker-level failure (the worker died
  mid-job) go through the same requeue path, so retry counting is consistent
  either way.

## Job command DSL

Since this is a demo, jobs don't run arbitrary shell commands. Instead the
`command` field uses a tiny DSL so you can control exactly what happens:

| Command | Behaviour |
|---|---|
| `sleep:N` | Sleeps N seconds, then succeeds. Good for showing RUNNING state. |
| `fail` | Fails immediately every time. |
| `flaky:N` | Fails on attempts 1..N-1, succeeds on attempt N. Demonstrates retry logic. |
| `compute:fib:N` | Computes fib(N) to simulate CPU-bound work. |

## Setup (macOS, Apple Silicon)

```bash
cd k8s-lite-scheduler
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Running it

Terminal 1, start the control plane:
```bash
uvicorn control_plane.main:app --reload --port 8000
```

Terminal 2, start a worker:
```bash
python -m worker.worker --url http://localhost:8000
```

You can start as many workers as you like in separate terminals, each will
register independently and start pulling jobs from the same queue.

## Demo script for an interview

**1. Basic job submission and execution**
```bash
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" \
  -d '{"command": "sleep:5"}'
```
Watch the worker terminal pick it up, and poll:
```bash
curl http://localhost:8000/status
```

**2. Idempotency**
```bash
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" \
  -d '{"command": "sleep:1", "idempotency_key": "nightly-report"}'
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" \
  -d '{"command": "sleep:1", "idempotency_key": "nightly-report"}'
```
Both calls return the same job `id`, proving the second submission didn't
create a duplicate.

**3. Retry on task failure**
```bash
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" \
  -d '{"command": "flaky:3", "max_retries": 5}'
```
Check `/jobs/{id}` a few times, you'll see `retries` climb from 0 to 2 before
`status` flips to `COMPLETED` with `result: "succeeded on attempt 3"`.

**4. Heartbeat-based failure detection (the headline feature)**
```bash
curl -X POST http://localhost:8000/jobs -H "Content-Type: application/json" \
  -d '{"command": "sleep:30"}'
```
As soon as a worker picks it up (check `/status`, status will be `RUNNING`),
kill that worker's terminal process (Ctrl+C, or `kill -9 <pid>`). Within
about 6-8 seconds, `/status` will show that worker as `DEAD` and the job back
to `PENDING` with `retries: 1`. Start a new worker and it'll pick the job up
and finish it. This is the live version of what `test_heartbeat_failover.py`
verifies automatically.

## Automated tests

`tests/` has a pytest suite that automates everything in the demo script
above, no manual curl commands or terminal juggling required. Each test
spins up its own control plane subprocess on a clean SQLite file and tears
it down afterward, so tests don't leak state into each other.

```bash
pytest
```

What's covered:

| Test | What it proves |
|---|---|
| `test_basic_job_completes` | A submitted job runs through to `COMPLETED`. |
| `test_idempotency_key_prevents_duplicate` | Resubmitting the same `idempotency_key` returns the same job, no duplicate row created. |
| `test_flaky_job_retries_then_succeeds` | A task that fails twice then succeeds ends up `COMPLETED` with `retries == 2`. |
| `test_job_fails_after_exhausting_retries` | A task that always fails ends up `FAILED` once `max_retries` is hit. |
| `test_worker_death_triggers_requeue_and_failover` | Killing a worker mid-job gets detected via missed heartbeats, the job requeues, and a second worker completes it. |

The failover test takes about 20 seconds on its own since it has to wait
out the real 6-second heartbeat timeout rather than mocking it away, that's
a deliberate tradeoff to test actual timing behaviour. Full suite runs in
under a minute.

## Design notes worth mentioning in an interview

- **Why SQLite instead of in-memory dicts**: state (jobs, worker registry)
  needs to survive a control-plane restart, the same way Kubernetes persists
  cluster state in etcd rather than keeping it only in the API server's memory.
- **Why heartbeats instead of a request/response health check**: the control
  plane never has to actively reach out to workers, workers just report in.
  This is the same push-based model kubelets use with node leases, and it
  scales better than the control plane polling every worker.
- **Why retry logic is unified for task failures and worker deaths**: both
  paths call the same `requeue_job()` function, so there's exactly one place
  that decides "has this job exhausted its retries yet", instead of two
  divergent implementations that could drift out of sync.
- **Where this differs from real Kubernetes**: no real container isolation
  (jobs are simulated via a command DSL, not actual processes/containers), no
  scheduling constraints or bin-packing, no leader election on the control
  plane itself (single control plane instance, no HA). Worth naming these
  as the "lite" part.
