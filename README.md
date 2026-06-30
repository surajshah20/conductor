# Conductor

*A durable job queue with crash-resume for long-running agents.*

## Overview

Agents are long-running and they crash. Browsers close, deploys restart workers, networks blip, downstream APIs hang. If a 4-minute agent run dies at minute 3, you don't want to restart from zero, you want to pick up where it left off. This is the problem space of durable execution: Inngest, Trigger.dev, Temporal, Restate, AWS Step Functions all live here. So does the infrastructure team at every serious AI agent startup, because shipping agents in production without durability is shipping support tickets.

You're going to build one. A small job queue where each job is a multi-step task (think: research → summarize → write → review). Workers lease jobs, run them to a checkpoint, save progress, repeat. When a worker dies mid-job, another worker takes over from the last checkpoint without re-doing completed work. Cancellation works. Idempotency works. The system survives crashes.

## Problem Statement

Build a durable job queue with workers in Python. The API accepts long-running multi-step jobs and returns IDs immediately. Workers lease jobs, execute steps with checkpointed state, and can resume from the last checkpoint after a crash. Jobs are cancellable. State is consistent even when workers die mid-step.

## Getting Started

### Prerequisites
- Python 3.11+

### Setup
Dependencies are installed automatically when you initialize the assessment with the Litmus CLI. You're ready to start coding.

What's in the workspace:
- `data/sample_jobs.json`, example job payloads the grader uses. Each has a list of steps; each step is a sleep + emit (you don't have to actually run agent work, the assessment is the *orchestration*, not the work).
- `tests/test_queue.py`, contract tests covering basic submit / lease / complete / resume-after-crash / cancel. Run these as you build.
- `crash_simulator.py`, utility the grader uses to forcibly kill workers mid-step. Read it; your design has to survive what it does.

## Requirements

1. Expose an HTTP API (FastAPI, Starlette, anything you like) with at least:
   - `POST /jobs`, submit a job. Returns `{ "job_id": str }` immediately.
   - `GET /jobs/{id}`, return job status: `pending` / `running` / `completed` / `failed` / `cancelled`, plus step-level progress.
   - `POST /jobs/{id}/cancel`, request cancellation. Worker must observe and stop.
2. Implement at least one worker process that polls or subscribes for available jobs, leases them, runs steps in order, and writes a checkpoint after each step. The worker process must be separately startable (e.g. `python worker.py`).
3. Leasing must use a lease + heartbeat model. A worker that takes a job claims a lease with a timeout. If the lease expires (no heartbeat), the job is available to another worker. Two workers must not be able to execute the same step concurrently.
4. Resume-from-checkpoint must work. If a worker dies after completing step 2 of 5, another worker picks up the job at step 3, not step 1. Completed steps' side effects must not run twice.
5. Cancellation must be observable from inside the worker. A cancelled job's current step must terminate at the next safe boundary (between steps, at minimum). Workers must not be forcibly killed by the queue to cancel a job; they must voluntarily exit.
6. State must be durable across crashes of the queue process itself. SQLite, Postgres, or any other on-disk store is fine. In-memory state alone will not pass the grader's crash tests.
7. The system must survive `crash_simulator.py`, a utility that sends SIGKILL to workers at random points during step execution. After the simulator runs, no job should be in a permanently-broken state, no completed step should have run more than once on success path, and all jobs should eventually reach `completed`, `failed`, or `cancelled`.

## Examples

**Example 1: Basic submit + completion**
```
POST /jobs   { "steps": [{ "name": "fetch", "sleep_ms": 200 }, { "name": "summarize", "sleep_ms": 500 }] }
  -> 201 { "job_id": "j-abc123" }

(worker picks it up, runs both steps, writes checkpoint after each)

GET /jobs/j-abc123
  -> 200 { "status": "completed", "steps": [{ "name": "fetch", "status": "completed" }, { "name": "summarize", "status": "completed" }] }
```

**Example 2: Resume after worker crash**
```
Submit job with 5 steps.
Worker completes steps 1-2 and writes checkpoints.
crash_simulator kills worker mid-step-3.
Lease expires (no heartbeat).
Another worker takes over. Job's checkpoint shows steps 1-2 completed; step 3 in progress.
New worker re-runs step 3 from scratch (it didn't complete), then runs 4-5.

GET /jobs/{id}
  -> { "status": "completed", "steps": [..., { "name": "step_3", "attempts": 2 }, ...] }
```

**Example 3: Cancellation mid-job**
```
Submit job with 10 steps.
Worker starts, runs step 1, starts step 2.
POST /jobs/{id}/cancel

Worker finishes step 2 (safe boundary), checks status before step 3, observes cancellation, exits cleanly.

GET /jobs/{id}
  -> { "status": "cancelled", "steps": [{ "name": "step_1", "status": "completed" }, { "name": "step_2", "status": "completed" }, { "name": "step_3", "status": "pending" }, ...] }
```

## Submission Guidelines

### What to Submit
- All source code (server, worker, schema, anything else you build).
- Any migration scripts or SQL needed to bootstrap the on-disk store.

### How to Submit
```bash
litmus submit
```
