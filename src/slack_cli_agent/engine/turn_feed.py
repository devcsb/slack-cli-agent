"""Messages written into an engine turn that is still running.

The claude CLI in stream-json input mode reads further user messages from
stdin while a turn runs and takes each one in at its next tool boundary. This
object tracks one process's side of that exchange: what was written, which of
it the CLI echoed back as taken in, and when stdin may close.

It does no I/O of its own. The stream runner attaches a writer and a closer
when the process starts and feeds it every stdout line.

With `followup` set it also carries the turn past its first answer: when the
answer comes while background tasks still run, `early_ready` lets the runner
return that answer at once, and the results of the turns the CLI starts when
those tasks end are read with `wait_followup`.
"""

from __future__ import annotations

import contextlib
import json
import logging
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

log = logging.getLogger(__name__)

#: `origin.kind` on a result the CLI produced for a finished background task
#: rather than for a user message.
TASK_NOTIFICATION_ORIGIN = "task-notification"


def user_message_line(text: str) -> str:
    """One stream-json input line carrying `text` as a user message."""
    message = {"role": "user", "content": [{"type": "text", "text": text}]}
    return json.dumps({"type": "user", "message": message}, ensure_ascii=False) + "\n"


def _is_notification_result(event: Mapping[str, Any]) -> bool:
    origin = event.get("origin")
    return isinstance(origin, Mapping) and origin.get("kind") == TASK_NOTIFICATION_ORIGIN


def _echoed_text(event: Mapping[str, Any]) -> str:
    message = event.get("message")
    content = message.get("content") if isinstance(message, Mapping) else None
    if isinstance(content, str):
        return content.strip()
    if not isinstance(content, list):
        return ""
    return "\n".join(
        str(block.get("text") or "") for block in content
        if isinstance(block, Mapping) and block.get("type") == "text"
    ).strip()


@dataclass
class _Pending:
    tag: str
    text: str


@dataclass
class TurnFeed:
    """One engine process's injected messages.

    `offer` is called from the worker's thread, `on_line` from the stdout
    reader, so every state change happens under one lock.
    """

    followup: bool = False
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _write: Callable[[str], None] | None = field(default=None, repr=False)
    _close: Callable[[], None] | None = field(default=None, repr=False)
    _initial: str = ""
    _closed: bool = False
    _used: bool = False
    _pending: list[_Pending] = field(default_factory=list)
    _consumed: list[str] = field(default_factory=list)
    _results: list[Mapping[str, Any]] = field(default_factory=list)
    _unconsumed_at_result: list[int] = field(default_factory=list)
    _background: int = 0
    _early: threading.Event = field(default_factory=threading.Event, repr=False)
    _followups: list[Mapping[str, Any]] = field(default_factory=list)
    _exited: bool = False
    _exit_callbacks: list[Callable[[], None]] = field(default_factory=list, repr=False)
    _kill: Callable[[], None] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        self._changed = threading.Condition(self._lock)

    @property
    def used(self) -> bool:
        """Whether a process was ever attached. A feed serves one process only."""
        return self._used

    def attach(self, initial: str, write: Callable[[str], None], close: Callable[[], None]) -> None:
        with self._lock:
            if self._used:
                raise RuntimeError("이 주입 창구는 이미 다른 엔진 프로세스에 붙었다")
            self._used = True
            self._initial = initial.strip()
            self._write = write
            self._close = close
            write(user_message_line(initial))

    def offer(self, tag: str, text: str) -> bool:
        """Writes `text` into the running turn. False when it cannot be taken
        in any more, in which case nothing was written."""
        with self._lock:
            if self._write is None or self._closed:
                return False
            try:
                self._write(user_message_line(text))
            except (BrokenPipeError, OSError, ValueError):
                log.info("엔진 입력이 이미 닫혀 주입하지 못했다 : %s", tag)
                self._closed = True
                return False
            self._pending.append(_Pending(tag=tag, text=text.strip()))
            return True

    def on_line(self, line: str) -> None:
        try:
            event = json.loads(line)
        except (json.JSONDecodeError, TypeError, ValueError):
            return
        if not isinstance(event, Mapping):
            return
        kind = event.get("type")
        with self._lock:
            if kind == "user" and event.get("isReplay"):
                self._mark_consumed(_echoed_text(event))
            elif kind == "system" and event.get("subtype") == "background_tasks_changed":
                tasks = event.get("tasks")
                self._background = len(tasks) if isinstance(tasks, list) else 0
            elif kind == "result" and _is_notification_result(event):
                self._followups.append(event)
                self._changed.notify_all()
            elif kind == "result":
                self._results.append(event)
                self._unconsumed_at_result.append(len(self._pending))
                if not self._pending:
                    self._close_locked()
                    if self.followup and self._background > 0:
                        self._early.set()

    def _mark_consumed(self, text: str) -> None:
        if not text or text == self._initial:
            return
        for index, pending in enumerate(self._pending):
            if pending.text == text:
                self._consumed.append(pending.tag)
                del self._pending[index]
                return

    def close(self) -> None:
        with self._lock:
            self._close_locked()

    def _close_locked(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._close is not None:
            with contextlib.suppress(OSError):
                self._close()

    def discard(self) -> None:
        """Forgets what was taken in: the attempt that took it produced no answer."""
        with self._lock:
            self._consumed.clear()
            self._pending.clear()
            self._close_locked()

    @property
    def consumed(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self._consumed)

    @property
    def background_running(self) -> int:
        with self._lock:
            return self._background

    def results(self) -> tuple[Mapping[str, Any], ...]:
        with self._lock:
            return tuple(self._results)

    @property
    def early_ready(self) -> threading.Event:
        """Set once the turn has its answer and only background tasks are
        left running."""
        return self._early

    def hand_over(self, kill: Callable[[], None]) -> None:
        """Called by the runner when it returns before the process ends."""
        with self._lock:
            self._kill = kill

    @property
    def handed_over(self) -> bool:
        with self._lock:
            return self._kill is not None

    @property
    def exited(self) -> bool:
        with self._lock:
            return self._exited

    def kill(self) -> None:
        with self._lock:
            kill = None if self._exited else self._kill
        if kill is not None:
            kill()

    def wait_followup(self, timeout: float) -> tuple[Mapping[str, Any] | None, str]:
        """The next background-notification result. The state is "result",
        "exited" when the process ended with none left, or "timeout"."""
        with self._changed:
            self._changed.wait_for(lambda: bool(self._followups) or self._exited, max(0.0, timeout))
            if self._followups:
                return self._followups.pop(0), "result"
            return None, "exited" if self._exited else "timeout"

    def mark_exited(self) -> None:
        with self._changed:
            self._exited = True
            callbacks = list(self._exit_callbacks)
            self._exit_callbacks.clear()
            self._changed.notify_all()
        for callback in callbacks:
            try:
                callback()
            except Exception:  # noqa: BLE001 -- one failed cleanup must not skip the rest
                log.warning("엔진 종료 뒤 정리 실패", exc_info=True)

    def on_exit(self, callback: Callable[[], None]) -> None:
        """Runs `callback` once the process has ended; at once if it has."""
        with self._lock:
            if not self._exited:
                self._exit_callbacks.append(callback)
                return
        callback()

    def unconsumed_at_results(self) -> tuple[int, ...]:
        """For each result so far, how many written messages were still not
        taken in when it arrived. Nonzero means the next user-turn result
        rewrites that one."""
        with self._lock:
            return tuple(self._unconsumed_at_result)


__all__ = ["TASK_NOTIFICATION_ORIGIN", "TurnFeed", "user_message_line"]
