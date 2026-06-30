CREATE TABLE IF NOT EXISTS jobs (
    id          TEXT PRIMARY KEY,
    status      TEXT NOT NULL DEFAULT 'pending',
    steps_json  TEXT NOT NULL,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS job_steps (
    job_id       TEXT    NOT NULL REFERENCES jobs(id),
    step_index   INTEGER NOT NULL,
    name         TEXT    NOT NULL,
    status       TEXT    NOT NULL DEFAULT 'pending',
    attempts     INTEGER NOT NULL DEFAULT 0,
    started_at   REAL,
    completed_at REAL,
    PRIMARY KEY (job_id, step_index)
);

CREATE TABLE IF NOT EXISTS leases (
    job_id       TEXT PRIMARY KEY REFERENCES jobs(id),
    worker_id    TEXT NOT NULL,
    acquired_at  REAL NOT NULL,
    expires_at   REAL NOT NULL,
    heartbeat_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_status    ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_leases_expires ON leases(expires_at);