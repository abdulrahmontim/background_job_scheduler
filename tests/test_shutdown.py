import os
import signal
import subprocess
import sys

import pytest


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no SIGTERM")
def test_sigterm_stops_the_worker_cleanly(tmp_path):
    env = os.environ | {"DATABASE_URL": f"sqlite+aiosqlite:///{tmp_path}/jobs.db", "PYTHONUNBUFFERED": "1"}
    process = subprocess.Popen(
        [sys.executable, "run_worker.py"], env=env, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    try:
        for line in process.stdout:
            if "listening for jobs" in line:
                break
        process.send_signal(signal.SIGTERM)
        output, _ = process.communicate(timeout=15)
    finally:
        process.kill()

    assert process.returncode == 0
    assert "Worker stopped." in output
