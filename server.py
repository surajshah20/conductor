"""
server.py — FastAPI HTTP server for Conductor.
"""
import json
import time
import uuid

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from db import get_conn, init_db

app = FastAPI()


@app.on_event("startup")
def startup():
    init_db()


# ---------- request models ----------

class StepDef(BaseModel):
    name: str
    sleep_ms: int = 0
    side_effect: str = ""


class JobSubmit(BaseModel):
    steps: list[StepDef]


# ---------- endpoints ----------

@app.post("/jobs", status_code=201)
def submit_job(body: JobSubmit):
    job_id = "j-" + uuid.uuid4().hex[:12]
    now = time.time()
    steps_json = json.dumps([s.model_dump() for s in body.steps])

    with get_conn() as conn:
        conn.execute(
            "INSERT INTO jobs (id, status, steps_json, created_at, updated_at) VALUES (?, 'pending', ?, ?, ?)",
            (job_id, steps_json, now, now),
        )
        for i, step in enumerate(body.steps):
            conn.execute(
                "INSERT INTO job_steps (job_id, step_index, name, status, attempts) VALUES (?, ?, ?, 'pending', 0)",
                (job_id, i, step.name),
            )

    return {"job_id": job_id}


@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    with get_conn() as conn:
        job = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")

        steps = conn.execute(
            "SELECT * FROM job_steps WHERE job_id = ? ORDER BY step_index",
            (job_id,),
        ).fetchall()

    return {
        "job_id": job_id,
        "status": job["status"],
        "steps": [
            {
                "name": s["name"],
                "status": s["status"],
                "attempts": s["attempts"],
                "started_at": s["started_at"],
                "completed_at": s["completed_at"],
            }
            for s in steps
        ],
    }


@app.post("/jobs/{job_id}/cancel", status_code=202)
def cancel_job(job_id: str):
    with get_conn() as conn:
        job = conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")

        if job["status"] in ("completed", "failed", "cancelled"):
            return {"detail": f"Job already in terminal state: {job['status']}"}

        conn.execute(
            "UPDATE jobs SET status = 'cancelled', updated_at = ? WHERE id = ?",
            (time.time(), job_id),
        )

    return {"detail": "Cancellation requested"}