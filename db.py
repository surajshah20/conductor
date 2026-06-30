"""
db.py — SQLite connection and schema bootstrap for Conductor.
"""
import sqlite3
import pathlib

DB_PATH     = pathlib.Path(__file__).parent / "conductor.db"
SCHEMA_PATH = pathlib.Path(__file__).parent / "schema.sql"


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=10, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db() -> None:
    schema = SCHEMA_PATH.read_text()
    with get_conn() as conn:
        conn.executescript(schema)
    print(f"[db] Initialized database at {DB_PATH}")


if __name__ == "__main__":
    init_db()