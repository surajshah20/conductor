"""
worker.py — Durable worker process for Conductor.

Run with: python worker.py
"""
import time
import uuid
import threading
import logging

from db import get_conn, init_db

logging.basicConfig(level=logging.INFO, format="[worker %(process)d] %(message)s")
log = logging.getLogger(__name__)

LEASE_DURATION   = 30.0   # seconds before lease expires
HEARTBEAT_EVERY  = 5.0    # seconds between heartbeats
POLL_INTERVAL    = 2.0    # seconds between polls when idle

WORKER_ID = "w-" + uuid.uuid4().hex[:8]


# ---------- lease helpers ----------

def try_acquire_lease(conn, job_id: str) -> bool:
    """Atomically claim a lease. Returns True if we got it."""
    now = time.time()
    expires_at = now + LEASE_DURATION
    try:
        conn.execute(
            """
            INSERT INTO leases (job_id, worker_id, acquired_at, expires_at, heartbeat_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (job_id, WORKER_ID, now, expires_at, now),
        )
        return True
    except Exception:
        return False


def heartbeat(job_id: str, stop_event: threading.Event):
    """Background thread: refreshes lease expiry every HEARTBEAT_EVERY seconds."""
    while not stop_event.is_set():
        stop_event.wait(HEARTBEAT_EVERY)
        if stop_event.is_set():
            break
        try:
            now = time.time()
            with get_conn() as conn:
                conn.execute(
                    """
                    UPDATE leases
                    SET heartbeat_at = ?, expires_at = ?
                    WHERE job_id = ? AND worker_id = ?
                    """,
                    (now, now + LEASE_DURATION, job_id, WORKER_ID),
                )
        except Exception as e:
            log.warning(f"Heartbeat failed for {job_id}: {e}")


def release_lease(job_id: str):
    try:
        with get_conn() as conn:
            conn.execute(
                "DELETE FROM leases WHERE job_id = ? AND worker_id = ?",
                (job_id, WORKER_ID),
            )
    except Exception as e:
        log.warning(f"Failed to release lease for {job_id}: {e}")


# ---------- lease expiry (reclaim stale jobs) ----------

def reclaim_expired_leases():
    """Reset jobs whose leases have expired back to pending so another worker can pick them up."""
    now = time.time()
    with get_conn() as conn:
        expired = conn.execute(
            "SELECT job_id FROM leases WHERE expires_at < ?", (now,)
        ).fetchall()

        for row in expired:
            jid = row["job_id"]
            log.info(f"Reclaiming expired lease for job {jid}")
            # reset any running step back to pending
            conn.execute(
                """
                UPDATE job_steps SET status = 'pending', started_at = NULL
                WHERE job_id = ? AND status = 'running'
                """,
                (jid,),
            )
            conn.execute(
                "UPDATE jobs SET status = 'pending', updated_at = ? WHERE id = ? AND status = 'running'",
                (now, jid),
            )
            conn.execute("DELETE FROM leases WHERE job_id = ?", (jid,))


# ---------- job polling ----------

def poll_for_job():
    """Find a pending job (or one with an expired lease) and claim it."""
    reclaim_expired_leases()

    now = time.time()
    with get_conn() as conn:
        job = conn.execute(
            "SELECT id FROM jobs WHERE status = 'pending' LIMIT 1"
        ).fetchone()

        if not job:
            return None

        job_id = job["id"]

        # Mark job as running
        conn.execute(
            "UPDATE jobs SET status = 'running', updated_at = ? WHERE id = ? AND status = 'pending'",
            (now, job_id),
        )

        # Try to acquire lease
        acquired = try_acquire_lease(conn, job_id)
        if not acquired:
            # Another worker beat us — roll back status
            conn.execute(
                "UPDATE jobs SET status = 'pending', updated_at = ? WHERE id = ?",
                (now, job_id),
            )
            return None

        return job_id


# ---------- step execution ----------

def execute_step(job_id: str, step_index: int, name: str, sleep_ms: int) -> bool:
    """
    Run a single step. Returns True on success, False on failure.
    Marks step running before sleeping, completed after.
    """
    now = time.time()
    with get_conn() as conn:
        conn.execute(
            """
            UPDATE job_steps
            SET status = 'running', attempts = attempts + 1, started_at = ?
            WHERE job_id = ? AND step_index = ?
            """,
            (now, job_id, step_index),
        )

    log.info(f"Job {job_id} step [{step_index}] '{name}' started (sleep {sleep_ms}ms)")
    time.sleep(sleep_ms / 1000.0)

    with get_conn() as conn:
        conn.execute(
            """
            UPDATE job_steps
            SET status = 'completed', completed_at = ?
            WHERE job_id = ? AND step_index = ?
            """,
            (time.time(), job_id, step_index),
        )

    log.info(f"Job {job_id} step [{step_index}] '{name}' completed")
    return True


def is_cancelled(job_id: str) -> bool:
    with get_conn() as conn:
        row = conn.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return row and row["status"] == "cancelled"


# ---------- main job runner ----------

def run_job(job_id: str):
    log.info(f"Starting job {job_id}")

    # Start heartbeat thread
    stop_hb = threading.Event()
    hb_thread = threading.Thread(target=heartbeat, args=(job_id, stop_hb), daemon=True)
    hb_thread.start()

    try:
        with get_conn() as conn:
            steps = conn.execute(
                "SELECT * FROM job_steps WHERE job_id = ? ORDER BY step_index",
                (job_id,),
            ).fetchall()
            job_row = conn.execute(
                "SELECT steps_json FROM jobs WHERE id = ?", (job_id,)
            ).fetchone()

        import json
        step_defs = json.loads(job_row["steps_json"])

        for step in steps:
            # Check cancellation before each step
            if is_cancelled(job_id):
                log.info(f"Job {job_id} cancelled before step [{step['step_index']}]")
                return

            # Skip already completed steps (resume from checkpoint)
            if step["status"] == "completed":
                log.info(f"Job {job_id} step [{step['step_index']}] already completed, skipping")
                continue

            step_def = step_defs[step["step_index"]]
            sleep_ms = step_def.get("sleep_ms", 0)

            success = execute_step(job_id, step["step_index"], step["name"], sleep_ms)
            if not success:
                with get_conn() as conn:
                    conn.execute(
                        "UPDATE jobs SET status = 'failed', updated_at = ? WHERE id = ?",
                        (time.time(), job_id),
                    )
                return

        # All steps done — check if cancelled during last step
        if is_cancelled(job_id):
            log.info(f"Job {job_id} cancelled after final step")
            return

        with get_conn() as conn:
            conn.execute(
                "UPDATE jobs SET status = 'completed', updated_at = ? WHERE id = ?",
                (time.time(), job_id),
            )
        log.info(f"Job {job_id} completed")

    finally:
        stop_hb.set()
        hb_thread.join(timeout=2)
        release_lease(job_id)


# ---------- main loop ----------

def main():
    init_db()
    log.info(f"Worker {WORKER_ID} started")

    while True:
        try:
            job_id = poll_for_job()
            if job_id:
                run_job(job_id)
            else:
                time.sleep(POLL_INTERVAL)
        except Exception as e:
            log.error(f"Unexpected error: {e}", exc_info=True)
            time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()