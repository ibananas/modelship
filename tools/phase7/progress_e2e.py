"""P21 real-daemon progress, PTY screen ownership, and complete JSON regression."""

from __future__ import annotations

import codecs
import errno
import fcntl
import json
import os
import pty
import re
import select
import signal
import struct
import subprocess
import termios
import time
import unicodedata
from pathlib import Path
from typing import Any


class Screen:
    """Track the CLI's small ANSI vocabulary, including erasure and cursor movement."""

    def __init__(self) -> None:
        self.rows: list[str] = [""]
        self.row = 0
        self.column = 0
        self.escape = ""
        self.maximum_files = 0
        self.maximum_dynamic_rows = 0
        self.erased_sentinel = False
        self.first_progress_seconds = 0.0
        self.update_latencies: list[float] = []

    def feed(self, text: str) -> None:
        for char in text:
            if self.escape:
                self.escape += char
                if len(self.escape) > 2 and char.isalpha():
                    if char == "A":
                        self.row = max(0, self.row - int(self.escape[2:-1] or "1"))
                    elif char == "K":
                        self.erased_sentinel |= "P21 sentinel" in self.rows[self.row]
                        self.rows[self.row] = ""
                    self.escape = ""
                continue
            if char == "\x1b":
                self.escape = char
            elif char == "\r":
                self.column = 0
            elif char == "\n":
                self.row += 1
                self.column = 0
                while len(self.rows) <= self.row:
                    self.rows.append("")
            else:
                width = (
                    0
                    if unicodedata.combining(char)
                    else 2
                    if unicodedata.east_asian_width(char) in "WF"
                    else 1
                )
                line = self.rows[self.row]
                self.rows[self.row] = (
                    line[: self.column].ljust(self.column)
                    + char
                    + " " * max(0, width - 1)
                    + line[self.column + width :]
                )
                self.column += width
            dynamic = [
                i
                for i, row in enumerate(self.rows)
                if re.match(
                    r"^(downloading|uploading|retrying|failed|copying|verifying|Files:|"
                    r"More file details:|Current file:|Status:|… |"
                    r"[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏] (storing|preparing export|committing))",
                    row,
                )
            ]
            if dynamic:
                self.maximum_dynamic_rows = max(
                    self.maximum_dynamic_rows, dynamic[-1] - dynamic[0] + 1
                )
            self.maximum_files = max(
                self.maximum_files, sum("shard-" in line for line in self.rows)
            )


def fixture(current: Any, count: int = 80, *, delay: float = 0.01) -> None:
    source = {
        "revision": "a17c9d1e4b694d52a9f8d36db597f0123456789ab",
        "files": [
            {
                "relative_path": f"weights/模型/shard-{index:04d}.bin",
                "content": "weights" * 40,
            }
            for index in range(count)
        ],
        "download_delay_seconds": 0.5,
        "download_file_delay_seconds": delay,
    }
    current.fixture.write_text(
        json.dumps({"modelscope": source, "huggingface": source})
    )


def live(
    current: Any,
    args: list[str],
    *,
    resize: bool = False,
    abort: bool = False,
    tiny: bool = False,
    measure: int = 0,
    no_color: bool = False,
    restart: bool = False,
    observer: Any = None,
    expected_exit: int | None = None,
) -> tuple[str, str, Screen]:
    master, slave = pty.openpty()
    dimensions = (5, 20) if tiny else (24, 120)
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", *dimensions, 0, 0))
    os.write(slave, b"P21 sentinel\n")
    environment = current.environment()
    if no_color:
        environment["NO_COLOR"] = "1"
    started = time.monotonic()
    process = subprocess.Popen(
        [str(current.modelship), *args],
        cwd=current.cwd,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=slave,
        start_new_session=True,
    )
    os.close(slave)
    assert process.stdout is not None
    stdout_fd = process.stdout.fileno()
    outputs = {master: bytearray(), stdout_fd: bytearray()}
    streams = set(outputs)
    screen = Screen()
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    deadline = time.monotonic() + 45
    resized = False
    interrupted = False
    restarted = False
    written = 0
    pending: list[tuple[float, float]] = []
    try:
        while streams:
            if time.monotonic() > deadline:
                raise RuntimeError(f"P21 command timed out: {args}")
            for fd in select.select(list(streams), [], [], 0.05)[0]:
                try:
                    chunk = os.read(fd, 65536)
                except OSError as error:
                    if fd == master and error.errno == errno.EIO:
                        streams.remove(fd)
                        continue
                    raise
                if not chunk:
                    streams.remove(fd)
                    continue
                outputs[fd].extend(chunk)
                if fd == master:
                    screen.feed(decoder.decode(chunk))
            if observer is not None:
                observer(screen, outputs[stdout_fd], outputs[master], process)
            progress = outputs[master]
            now = time.monotonic()
            if measure:
                if not screen.first_progress_seconds and re.search(
                    rb"Status:|downloading", progress
                ):
                    screen.first_progress_seconds = now - started
                records = (
                    current.call_log.read_text().splitlines()
                    if current.call_log.exists()
                    else []
                )
                count = sum('"operation":"file_written"' in row for row in records)
                if count > written:
                    pending.append((round(count * 100 / measure, 1), now))
                    written = count
                plain = re.sub(rb"\x1b\[[0-9;]*m", b"", progress)
                percents = [
                    float(p)
                    for p in re.findall(
                        rb"downloading[^\r\n]*? ([0-9]+\.[0-9])%", plain
                    )
                ]
                shown = (
                    100.0
                    if b"storing" in progress or b"verifying" in progress
                    else max(percents, default=-1)
                )
                remaining = []
                for expected, observed_at in pending:
                    if shown >= expected:
                        screen.update_latencies.append(now - observed_at)
                    elif now - observed_at > 1:
                        raise RuntimeError(
                            "P21 v1 progress exceeded one-second visibility limit"
                        )
                    else:
                        remaining.append((expected, observed_at))
                pending = remaining
            if b"Files:" in progress:
                if restart and not restarted:
                    pid = current.daemon_pid()
                    if pid is None:
                        raise RuntimeError("P21 lost the daemon before restart")
                    os.kill(pid, signal.SIGKILL)
                    restarted = True
                if resize and not resized:
                    fcntl.ioctl(
                        master, termios.TIOCSWINSZ, struct.pack("HHHH", 8, 40, 0, 0)
                    )
                    resized = True
                if abort and not interrupted:
                    process.send_signal(signal.SIGINT)
                    interrupted = True
        code = process.wait(timeout=2)
        if code != (
            expected_exit if expected_exit is not None else 130 if abort else 0
        ):
            raise RuntimeError(
                f"P21 exit {code}: {outputs[master].decode(errors='replace')}"
            )
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()
        os.close(master)
        process.stdout.close()
    stderr = outputs[master].decode(errors="replace")
    stdout = outputs[stdout_fd].decode()
    if measure and (
        not 0 < screen.first_progress_seconds <= 1
        or len(screen.update_latencies) < 3
        or pending
    ):
        raise RuntimeError(
            f"P21 insufficient/tardy v1 progress samples: {screen.first_progress_seconds}, "
            f"{screen.update_latencies}"
        )
    if no_color and re.search(r"\x1b\[[0-9;]*m", stderr):
        raise RuntimeError("P21 NO_COLOR leaked styling")
    if (
        not resize
        and not tiny
        and not abort
        and expected_exit in (None, 0)
        and any(
            "shard-" in row
            or "z-upload.bin" in row
            or "storing" in row
            or "waiting for receiver" in row
            for row in screen.rows
        )
    ):
        raise RuntimeError("P21 left stale dynamic file rows after terminal completion")
    if screen.erased_sentinel:
        raise RuntimeError("P21 renderer erased preexisting terminal content")
    if not resize and not tiny and screen.maximum_dynamic_rows > 8:
        raise RuntimeError(
            f"P21 dynamic region used {screen.maximum_dynamic_rows} rows"
        )
    if not resize and screen.maximum_files > 5:
        raise RuntimeError(f"P21 displayed {screen.maximum_files} file rows")
    if (
        not abort
        and expected_exit in (None, 0)
        and "--json" not in args
        and re.sub(r"\x1b\[[0-9;]*m", "", stderr).count("✓ Success: Task completed:")
        != 1
    ):
        raise RuntimeError(f"P21 terminal summary was not unique: {stderr}")
    if tiny and re.search(r"\x1b\[[0-9;]*[A-HJK]", stderr):
        raise RuntimeError("P21 tiny-terminal Plain fallback leaked ANSI")
    return stdout, stderr, screen


def task_id(text: str) -> str:
    match = re.search(r"tsk_[0-9A-Z]{26}", text)
    if match is None:
        raise RuntimeError(f"missing complete task ID: {text}")
    return match.group()


def test_p21_progress(harness: tuple[Path, Path, Path], scenario: Any) -> None:
    with scenario(harness) as current:
        fixture(current)
        _, output, _ = live(current, ["pull", "fixture/many"])
        if "80 total" not in output or "downloading" not in output:
            raise RuntimeError("P21 pull omitted manifest counts/aggregate progress")
        # Reusing the actual task verifies the static full manifest and terminal watch JSON.
        listing = json.loads(
            current.run("modelship task --state completed --json").stdout
        )
        selected = listing["data"]["items"][0]["task_id"]
        detail = json.loads(
            current.run(f"modelship show --task-id {selected} --json").stdout
        )
        if len(detail["data"]["task"]["files"]) != 80:
            raise RuntimeError("P21 filtered the full task detail")
        terminal = current.run(f"modelship task --task-id {selected} --watch --json")
        if (
            len(json.loads(terminal.stdout.splitlines()[-1])["data"]["task"]["files"])
            != 80
        ):
            raise RuntimeError("P21 filtered terminal JSONL")

    with scenario(harness) as current:
        fixture(current)
        background = current.run("modelship pull fixture/watch --background")
        selected = task_id(background.stdout)
        _, output, _ = live(
            current,
            ["task", "--task-id", selected, "--watch"],
            resize=True,
            no_color=True,
        )
        if output.count("Task:") != 1 or "Files:" not in output:
            raise RuntimeError("P21 standalone watch identity/resize output missing")

    with scenario(harness) as current:
        fixture(current, delay=0.03)
        _, output, _ = live(current, ["pull", "fixture/retry"], abort=True)
        selected = task_id(output)
        current.run(f"modelship task --task-id {selected} --cancel")
        fixture(current)
        _, output, _ = live(current, ["task", "--task-id", selected, "--retry"])
        if "Files:" not in output:
            raise RuntimeError("P21 retry did not use unified progress")

    with scenario(harness) as current:
        model = current.create_local_model()
        for index in range(78):
            (model / f"shard-{index:04d}.bin").write_bytes(b"x" * (2 * 1024 * 1024))
        _, output, _ = live(current, ["import", str(model), "--copy"])
        if "Current file:" not in output or "verified" not in output:
            raise RuntimeError("P21 copy-import omitted aggregate verification")

    with scenario(harness) as current:
        fixture(current)
        _, _, _ = live(current, ["pull", "fixture/restart"], restart=True)

    with scenario(harness) as current:
        fixture(current)
        result = current.run_tty("modelship pull fixture/json --json")
        documents = [json.loads(line) for line in result.stdout.splitlines()]
        snapshots = [
            d["data"]["task"]
            for d in documents
            if d["type"] in ("task_snapshot", "task_completed")
        ]
        full = [t for t in snapshots if t["files"]]
        if not full or any(len(t["files"]) != 80 for t in full):
            raise RuntimeError("P21 active JSONL lost manifest files")
        if any(
            f["relative_path"] != f"weights/模型/shard-{i:04d}.bin"
            for i, f in enumerate(full[-1]["files"])
        ):
            raise RuntimeError("P21 JSONL changed original Unicode paths")
        if result.stderr or "\x1b" in result.stdout or "storing" in result.stdout:
            raise RuntimeError("P21 JSON+TTY leaked presentation output")
        versions = [t["state_version"] for t in snapshots]
        if versions != sorted(set(versions)):
            raise RuntimeError("P21 JSONL versions were duplicated or reordered")
        selected = full[-1]["task_id"]
        reader, writer = os.pipe()
        os.close(reader)
        try:
            command = subprocess.run(
                [str(current.modelship), "task", "--task-id", selected, "--watch"],
                cwd=current.cwd,
                env=current.environment(),
                stdout=subprocess.PIPE,
                stderr=writer,
                timeout=3,
                check=False,
            )
        finally:
            os.close(writer)
        if command.returncode != 0:
            raise RuntimeError("P21 watch broken pipe did not stop cleanly")

    with scenario(harness) as current:
        fixture(current, delay=0.001)
        _, output, _ = live(current, ["pull", "fixture/tiny"], tiny=True)
        if output.count("shard-") > 2:
            raise RuntimeError("P21 Plain fallback printed normal file events")

    print(
        "PASS  P21 four entrypoints, 80-file PTY bounds, resize ownership, restart, "
        "detach, closed pipe, Plain and full JSON"
    )


def measure_v1_progress(
    harness: tuple[Path, Path, Path], scenario: Any
) -> tuple[float, float, int]:
    with scenario(harness) as current:
        fixture(current, 1000, delay=0.002)
        _, _, screen = live(current, ["pull", "fixture/thousand"], measure=1000)
        return (
            screen.first_progress_seconds,
            max(screen.update_latencies),
            len(screen.update_latencies),
        )
