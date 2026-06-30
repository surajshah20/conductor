"""
Contract tests for the durable job queue.

These are visible (you can run them) but the grader runs a larger, hidden suite
including crash injection and concurrency. Pass these as a sanity check;
they don't guarantee a passing grade.

Assumed surface:
  POST /jobs                  body: { "steps": [...] }  -> 201 { "job_id": str }
  GET  /jobs/{id}             -> 200 { "status": "...", "steps": [...] }
  POST /jobs/{id}/cancel      -> 202

If your server binds to a different port or path, edit BASE_URL below.
"""

import time
import httpx
import pytest

BASE_URL = "http://localhost:8000"


def _submit(steps):
    r = httpx.post(f"{BASE_URL}/jobs", json={"steps": steps}, timeout=5.0)
    r.raise_for_status()
    return r.json()["job_id"]


def _status(job_id):
    r = httpx.get(f"{BASE_URL}/jobs/{job_id}", timeout=5.0)
    r.raise_for_status()
    return r.json()


def _wait_for(job_id, target, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        s = _status(job_id)
        if s["status"] == target:
            return s
        time.sleep(0.1)
    pytest.fail(f"job {job_id} did not reach status={target}; current={s}")


def test_submit_returns_immediately():
    job_id = _submit([{"name": "a", "sleep_ms": 100}])
    assert isinstance(job_id, str) and job_id


def test_simple_job_completes():
    job_id = _submit([
        {"name": "a", "sleep_ms": 100},
        {"name": "b", "sleep_ms": 100},
    ])
    final = _wait_for(job_id, "completed")
    assert len(final["steps"]) == 2
    assert all(s["status"] == "completed" for s in final["steps"])


def test_cancellation():
    job_id = _submit([{"name": f"s{i}", "sleep_ms": 300} for i in range(10)])
    time.sleep(0.5)  # let worker get going
    r = httpx.post(f"{BASE_URL}/jobs/{job_id}/cancel", timeout=5.0)
    assert r.status_code in (200, 202)
    final = _wait_for(job_id, "cancelled", timeout=5.0)
    assert final["status"] == "cancelled"
    # Some steps should be done; some should be pending.
    completed = [s for s in final["steps"] if s["status"] == "completed"]
    pending = [s for s in final["steps"] if s["status"] in ("pending", "skipped")]
    assert 0 < len(completed) < 10
    assert len(pending) > 0


def test_unknown_job_404s():
    r = httpx.get(f"{BASE_URL}/jobs/does-not-exist", timeout=5.0)
    assert r.status_code == 404
