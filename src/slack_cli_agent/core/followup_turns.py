"""Engine sessions whose process outlives its answer.

With follow-up results on, a turn that answers while background tasks still
run keeps its process: the CLI resumes the turn itself as each task ends. No
other call may resume that session meanwhile. The pipeline's own reruns for
the same request would wait on a process that is waiting on them, so they
fail at once and the first answer stands; another request on the session
waits for the process to end.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Protocol

from ..engine.base import CallOrigin, EngineRequest, EngineResponse
from ..engine.runner import EngineInvoker

SESSION_BUSY = "session_busy"


@dataclass(frozen=True)
class FollowupPolicy:
    wait_sec: float
    max_posts: int


class _Exits(Protocol):
    def on_exit(self, callback: Callable[[], None]) -> None: ...


@dataclass
class _Held:
    owner: int
    ended: threading.Event


class LiveSessions:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._held: dict[str, _Held] = {}

    def hold(self, session_ids: Iterable[str], process: _Exits) -> None:
        """Marks `session_ids` busy for the calling thread until `process` ends."""
        held = _Held(owner=threading.get_ident(), ended=threading.Event())
        ids = [sid for sid in dict.fromkeys(session_ids) if sid]
        with self._lock:
            for sid in ids:
                self._held[sid] = held

        def release() -> None:
            held.ended.set()
            with self._lock:
                for sid in ids:
                    if self._held.get(sid) is held:
                        del self._held[sid]

        process.on_exit(release)

    def busy(self, session_id: str, wait_sec: float) -> bool:
        with self._lock:
            held = self._held.get(session_id)
        if held is None:
            return False
        if held.owner == threading.get_ident():
            return True
        return not held.ended.wait(wait_sec)


class AnsweredRequests:
    """Requests whose answer is posted while the pipeline still waits on
    follow-up results. Shared with the worker: on shutdown such a request
    is finished, since requeueing it would answer it a second time."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._keys: set[tuple[str, str]] = set()

    def mark(self, channel: str, ts: str) -> None:
        with self._lock:
            self._keys.add((channel, ts))

    def discard(self, channel: str, ts: str) -> None:
        with self._lock:
            self._keys.discard((channel, ts))

    def answered(self, channel: str, ts: str) -> bool:
        with self._lock:
            return (channel, ts) in self._keys


class GatedInvoker(EngineInvoker):
    def __init__(self, inner: EngineInvoker, live: LiveSessions, wait_sec: float) -> None:
        self._inner = inner
        self._live = live
        self._wait_sec = wait_sec

    def invoke(self, request: EngineRequest, origin: CallOrigin = CallOrigin.INTERACTIVE) -> EngineResponse:
        if request.session_id and self._live.busy(request.session_id, self._wait_sec):
            return EngineResponse(
                ok=False, body="", session_id=None, model_actual=None, elapsed=0.0, turns=None, usage=None,
                failure_reason=SESSION_BUSY,
            )
        return self._inner.invoke(request, origin)

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


__all__ = ["SESSION_BUSY", "AnsweredRequests", "FollowupPolicy", "GatedInvoker", "LiveSessions"]
