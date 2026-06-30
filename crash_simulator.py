"""
crash_simulator.py, utility the grader uses to forcibly kill workers
mid-step. Your design has to survive what this does.

Read the code, don't fight it. The grader runs a variant of this against
your submission.
"""

import os
import random
import signal
import subprocess
import time


def kill_random_worker(worker_pids: list[int]) -> int | None:
    """SIGKILL one worker, return its PID. Returns None if no workers."""
    if not worker_pids:
        return None
    target = random.choice(worker_pids)
    try:
        os.kill(target, signal.SIGKILL)
        return target
    except ProcessLookupError:
        return None


def simulate_partition(worker_pids: list[int], duration_s: float) -> None:
    """SIGSTOP all workers for `duration_s` seconds, then SIGCONT.

    Simulates a network partition where workers are alive but their
    heartbeats stop landing.
    """
    for pid in worker_pids:
        try:
            os.kill(pid, signal.SIGSTOP)
        except ProcessLookupError:
            pass
    time.sleep(duration_s)
    for pid in worker_pids:
        try:
            os.kill(pid, signal.SIGCONT)
        except ProcessLookupError:
            pass


def start_worker(cmd: list[str]) -> subprocess.Popen:
    """Start a worker subprocess; returns the Popen handle."""
    return subprocess.Popen(cmd)


if __name__ == "__main__":
    print("This module is imported by the grader; not meant to be run directly.")
