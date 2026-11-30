from __future__ import annotations

import ctypes
import fcntl
import os
import signal
import sys
import threading
import time
from pathlib import Path

DAEMON_LOCK_ENV = "MODELSHIP_DAEMON_LOCK"
DAEMON_INSTANCE_ENV = "MODELSHIP_DAEMON_INSTANCE"
_WATCH_INTERVAL_SECONDS = 1.0
_ORPHAN_EXIT_CODE = 75


class DaemonLifetimeError(RuntimeError):
    pass


def start_daemon_watchdog() -> None:
    lock_value = os.environ.get(DAEMON_LOCK_ENV)
    instance_id = os.environ.get(DAEMON_INSTANCE_ENV)
    if lock_value is None and instance_id is None:
        return
    if not lock_value or not instance_id:
        raise DaemonLifetimeError("daemon lifecycle environment is incomplete")

    _bind_linux_parent_death_signal()
    lock_path = Path(lock_value)
    assert_daemon_alive(lock_path, instance_id)
    watcher = threading.Thread(
        target=_watch_daemon,
        args=(lock_path, instance_id),
        name="modelship-daemon-watchdog",
        daemon=True,
    )
    watcher.start()


def assert_daemon_alive(lock_path: Path, expected_instance: str) -> None:
    try:
        with lock_path.open("r+", encoding="utf-8") as lock:
            current_instance = lock.read().strip()
            if current_instance != expected_instance:
                raise DaemonLifetimeError("daemon instance changed")
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                raise DaemonLifetimeError("daemon lock was released")
    except OSError as error:
        raise DaemonLifetimeError(f"cannot inspect daemon lock: {error}") from error


def _bind_linux_parent_death_signal() -> None:
    if not sys.platform.startswith("linux"):
        return
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGTERM, 0, 0, 0) != 0:
        error_number = ctypes.get_errno()
        raise OSError(error_number, os.strerror(error_number))
    signal.signal(signal.SIGTERM, _terminate_on_signal)


def _watch_daemon(lock_path: Path, expected_instance: str) -> None:
    while True:
        time.sleep(_WATCH_INTERVAL_SECONDS)
        try:
            assert_daemon_alive(lock_path, expected_instance)
        except DaemonLifetimeError:
            _terminate_worker_group()


def _terminate_on_signal(_signal_number: int, _frame: object) -> None:
    _terminate_worker_group()


def _terminate_worker_group() -> None:
    if os.getpgrp() == os.getpid():
        os.killpg(os.getpgrp(), signal.SIGKILL)
    os._exit(_ORPHAN_EXIT_CODE)
