import fcntl
import os
import subprocess
import sys
from pathlib import Path

import pytest

from modelship_worker.lifecycle import DaemonLifetimeError, assert_daemon_alive


def test_daemon_liveness_accepts_matching_locked_instance(tmp_path: Path) -> None:
    lock_path = tmp_path / "daemon.lock"
    with lock_path.open("w+", encoding="utf-8") as lock:
        lock.write("expected")
        lock.flush()
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

        assert_daemon_alive(lock_path, "expected")


def test_daemon_liveness_rejects_changed_instance(tmp_path: Path) -> None:
    lock_path = tmp_path / "daemon.lock"
    with lock_path.open("w+", encoding="utf-8") as lock:
        lock.write("replacement")
        lock.flush()
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)

        with pytest.raises(DaemonLifetimeError, match="instance changed"):
            assert_daemon_alive(lock_path, "expected")


def test_daemon_liveness_rejects_released_lock(tmp_path: Path) -> None:
    lock_path = tmp_path / "daemon.lock"
    lock_path.write_text("expected", encoding="utf-8")

    with pytest.raises(DaemonLifetimeError, match="lock was released"):
        assert_daemon_alive(lock_path, "expected")


def test_watchdog_terminates_worker_after_daemon_lock_release(tmp_path: Path) -> None:
    lock_path = tmp_path / "daemon.lock"
    with lock_path.open("w+", encoding="utf-8") as lock:
        lock.write("expected")
        lock.flush()
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        environment = os.environ.copy()
        environment.update(
            {
                "MODELSHIP_DAEMON_LOCK": str(lock_path),
                "MODELSHIP_DAEMON_INSTANCE": "expected",
            }
        )
        worker = subprocess.Popen(
            [
                sys.executable,
                "-c",
                (
                    "import time; "
                    "from modelship_worker.lifecycle import start_daemon_watchdog; "
                    "start_daemon_watchdog(); print('ready', flush=True); time.sleep(30)"
                ),
            ],
            env=environment,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        try:
            assert worker.stdout is not None
            assert worker.stdout.readline() == "ready\n"
            assert worker.poll() is None
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
            assert worker.wait(timeout=4) != 0
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=2)
