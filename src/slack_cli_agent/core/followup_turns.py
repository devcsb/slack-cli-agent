"""Engine sessions whose process outlives its answer.

With follow-up results on, a turn that answers while background tasks still
run keeps its process: the CLI resumes the turn itself as each task ends. No
other call may resume that session meanwhile. The pipeline's own reruns for
the same request would wait on a process that is waiting on them, so they
fail at once and the first answer stands; another request on the session
waits for the process to end.

The follow-up results are posted from a thread of their own, so the worker
slot frees with the first answer. Requests are told apart by `CURRENT_REQUEST`
rather than by thread: the worker reuses threads, and the posting thread
works for the request that started it.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Protocol

from ..engine.base import CallOrigin, EngineRequest, EngineResponse
from ..engine.runner import EngineInvoker

from ..session.manager import SESSION_BUSY_REASON as SESSION_BUSY

#: (channel, ts) of the request the current thread works for.
CURRENT_REQUEST: ContextVar[tuple[str, str] | None] = ContextVar("followup_request", default=None)


@dataclass(frozen=True)
class FollowupPolicy:
    wait_sec: float
    max_posts: int
    #: Posting threads alive at once; past it the process is ended at the first answer.
    max_live: int = 8


class _Exits(Protocol):
    def on_exit(self, callback: Callable[[], None]) -> None: ...


@dataclass
class _Held:
    owner: tuple[str, str] | None
    ended: threading.Event


class LiveSessions:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._held: dict[str, _Held] = {}
        self._closing = False

    def close(self) -> None:
        """From here on a held session stays busy even once its process ends,
        so a request that waited on it does not start an engine on shutdown."""
        with self._lock:
            self._closing = True

    def hold(self, session_ids: Iterable[str], process: _Exits) -> None:
        """Marks `session_ids` busy for the current request until `process` ends."""
        held = _Held(owner=CURRENT_REQUEST.get(), ended=threading.Event())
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
        if held.owner is not None and held.owner == CURRENT_REQUEST.get():
            return True
        if not held.ended.wait(wait_sec):
            return True
        with self._lock:
            return self._closing


@dataclass(frozen=True)
class DrainScope:
    """Where a request's session lives. `thread_ts` None: the whole channel
    shares one session, as in a DM."""

    channel: str
    thread_ts: str | None


@dataclass
class _Drain:
    scope: DrainScope
    kill: Callable[[], None]
    thread: threading.Thread


class FollowupDrains:
    """The threads posting follow-up results, one per request."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._lock = threading.Lock()
        self._live: dict[tuple[str, str], _Drain] = {}
        self._closed = False

    def start(
        self, owner: tuple[str, str], scope: DrainScope, run: Callable[[], None], kill: Callable[[], None],
    ) -> bool:
        """Runs `run` on its own thread as `owner`. False, with nothing
        started, past the limit or once closed."""

        def body() -> None:
            CURRENT_REQUEST.set(owner)
            try:
                run()
            finally:
                with self._lock:
                    self._live.pop(owner, None)

        with self._lock:
            if self._closed or len(self._live) >= self._limit:
                return False
            thread = threading.Thread(target=body, name=f"followup-{owner[1]}", daemon=True)
            self._live[owner] = _Drain(scope=scope, kill=kill, thread=thread)
            thread.start()
        return True

    def busy_scopes(self) -> tuple[frozenset[str], frozenset[str]]:
        """Threads and whole channels whose session is still held."""
        with self._lock:
            scopes = [drain.scope for drain in self._live.values()]
        threads = frozenset(s.thread_ts for s in scopes if s.thread_ts is not None)
        channels = frozenset(s.channel for s in scopes if s.thread_ts is None)
        return threads, channels

    def join(self, timeout: float) -> bool:
        """True once every posting thread has ended within `timeout`."""
        with self._lock:
            threads = [drain.thread for drain in self._live.values()]
        for thread in threads:
            thread.join(timeout)
        with self._lock:
            return not self._live

    def close_all(self, timeout: float) -> list[tuple[str, str]]:
        """Ends every live process and its thread. Returns whose they were."""
        with self._lock:
            self._closed = True
            live = list(self._live.items())
        for _, drain in live:
            drain.kill()
        self.join(timeout)
        return [owner for owner, _ in live]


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


__all__ = [
    "CURRENT_REQUEST", "SESSION_BUSY", "DrainScope", "FollowupDrains", "FollowupPolicy", "GatedInvoker",
    "LiveSessions",
]
