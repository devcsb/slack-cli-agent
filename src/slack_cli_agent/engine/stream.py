"""Runs an engine subprocess, optionally handing each stdout line to a callback.

Every engine run goes through here, with or without the callback. The
callback is for engines that write their own progress events to stdout
(Engine.streams_progress); the deadline below is why the runs without one
come here too. subprocess.run() enforces its limit through
Popen.wait(timeout=), and it leaves the engine's own tool subprocesses
untouched.

Both pipes are drained by reader threads. Doing stdout in this thread and
stderr nowhere would deadlock as soon as an engine fills the stderr pipe
buffer, and waiting on the process before draining would deadlock on
stdout -- the same reason subprocess.run() uses communicate().
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import threading
from collections.abc import Callable, Mapping
from typing import IO, TYPE_CHECKING

if TYPE_CHECKING:
    from .turn_feed import TurnFeed

log = logging.getLogger(__name__)

#: Reader threads end when their pipes close; this only keeps a stuck
#: thread from holding the request.
_DRAIN_TIMEOUT_SEC = 5.0


def _kill_group(process: subprocess.Popen[str]) -> None:
    """SIGKILL the whole session the engine was started in.

    A deadline timer owned by this module does not depend on wait()
    waking up, and killing the group rather than the child reaches the
    tool subprocesses the engine spawned.
    """
    try:
        os.killpg(os.getpgid(process.pid), signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        # Fall back to the child alone so a group that cannot be reached
        # still loses its leader.
        try:
            process.kill()
        except ProcessLookupError:
            return


def _drain(stream: IO[str], chunks: list[str], on_line: Callable[[str], None] | None) -> None:
    with stream:
        for line in stream:
            chunks.append(line)
            if on_line is None:
                continue
            try:
                on_line(line)
            except Exception:  # noqa: BLE001 - progress display must not change the answer
                continue


#: How often the wait checks for an early answer.
_EARLY_POLL_SEC = 0.1


def _wait(process: subprocess.Popen[str], early: threading.Event | None) -> int | None:
    """The exit code, or None once `early` is set first."""
    if early is None:
        return process.wait()
    while True:
        try:
            return process.wait(timeout=_EARLY_POLL_SEC)
        except subprocess.TimeoutExpired:
            if early.is_set():
                return None


def run_streaming(
    cmd: list[str],
    cwd: str,
    timeout: float,
    env: Mapping[str, str] | None,
    on_stdout_line: Callable[[str], None] | None = None,
) -> subprocess.CompletedProcess[str]:
    """subprocess.run() with an optional per-line callback on stdout.

    Raises TimeoutExpired like subprocess.run() does, but on a timer of its
    own rather than on wait(timeout=).
    """
    process = subprocess.Popen(
        cmd,
        cwd=cwd,
        # Engine CLIs read stdin before the prompt argument; an inherited open
        # stdin never gives EOF and the call hangs until timeout.
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=dict(env) if env is not None else None,
        # Puts the engine and everything it spawns in their own group, so the
        # deadline below can reach the tool subprocesses too.
        start_new_session=True,
    )
    return _collect(cmd, process, timeout, on_stdout_line)


def run_streaming_fed(
    cmd: list[str],
    cwd: str,
    timeout: float,
    env: Mapping[str, str] | None,
    feed: TurnFeed,
    first_input: str,
    on_stdout_line: Callable[[str], None] | None = None,
) -> subprocess.CompletedProcess[str]:
    """run_streaming() with stdin kept open for `feed`.

    The engine reads `first_input` as its first stream-json message and any
    message the feed writes after it. The feed closes stdin once nothing it
    wrote is left untaken; the engine does not exit before that.
    """
    process = subprocess.Popen(
        cmd,
        cwd=cwd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=dict(env) if env is not None else None,
        start_new_session=True,
    )
    stdin = process.stdin
    assert stdin is not None

    def write(line: str) -> None:
        stdin.write(line)
        stdin.flush()

    def on_line(line: str) -> None:
        feed.on_line(line)
        if on_stdout_line is not None:
            on_stdout_line(line)

    try:
        feed.attach(first_input, write, stdin.close)
    except (BrokenPipeError, OSError) as exc:
        log.warning("엔진 입력에 첫 질문을 쓰지 못했다 : %s", type(exc).__name__)
    early = feed.early_ready if feed.followup else None
    handed_over = False
    try:
        completed = _collect(cmd, process, timeout, on_line, early=early)
        handed_over = process.poll() is None
        return completed
    finally:
        feed.close()
        if handed_over:
            feed.hand_over(lambda: _kill_group(process))
            threading.Thread(target=_mark_exit, args=(process, feed), daemon=True).start()
        else:
            feed.mark_exited()


def _mark_exit(process: subprocess.Popen[str], feed: TurnFeed) -> None:
    process.wait()
    feed.mark_exited()


def _collect(
    cmd: list[str],
    process: subprocess.Popen[str],
    timeout: float,
    on_stdout_line: Callable[[str], None] | None,
    early: threading.Event | None = None,
) -> subprocess.CompletedProcess[str]:
    """Waits for the process, or only until `early` is set. In the latter
    case the process keeps running and its readers keep draining; the
    result holds the output so far."""
    out_chunks: list[str] = []
    err_chunks: list[str] = []
    readers = [
        threading.Thread(target=_drain, args=(process.stdout, out_chunks, on_stdout_line), daemon=True),
        threading.Thread(target=_drain, args=(process.stderr, err_chunks, None), daemon=True),
    ]
    for reader in readers:
        reader.start()
    expired = threading.Event()

    def _on_deadline() -> None:
        expired.set()
        log.warning("제한 %.0f초를 넘겨 엔진 프로세스 그룹을 강제 종료한다 : pid=%d", timeout, process.pid)
        _kill_group(process)

    # The enforcer, not a backstop: this timer is what actually ends the turn.
    deadline = threading.Timer(timeout, _on_deadline)
    deadline.daemon = True
    deadline.start()
    try:
        returncode = _wait(process, early)
    finally:
        deadline.cancel()
    if returncode is None:
        return subprocess.CompletedProcess(cmd, 0, "".join(out_chunks), "".join(err_chunks))
    if expired.is_set():
        # Reported the same way subprocess.run() would, so the runner's
        # existing timeout branch handles it.
        for reader in readers:
            reader.join(_DRAIN_TIMEOUT_SEC)
        raise subprocess.TimeoutExpired(
            cmd, timeout, output="".join(out_chunks), stderr="".join(err_chunks)
        )
    for reader in readers:
        reader.join(_DRAIN_TIMEOUT_SEC)
    return subprocess.CompletedProcess(cmd, returncode, "".join(out_chunks), "".join(err_chunks))
