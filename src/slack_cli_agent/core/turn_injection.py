"""Hands requests that arrive on a busy thread to the engine turn already
running there.

The pipeline opens a thread here for the length of its first engine call;
the worker offers that thread's newly queued requests. After the call the
pipeline closes it and learns which requests the turn took in; the worker
takes the same list to close those jobs instead of answering each again.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass, field

from ..engine.turn_feed import TurnFeed
from .context import RequestContext

_ThreadKey = tuple[str, str]


@dataclass
class _OpenTurn:
    feed: TurnFeed
    accept: Callable[[RequestContext], bool]
    render: Callable[[RequestContext], str]
    offered: dict[str, RequestContext] = field(default_factory=dict)


class TurnInjection:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._open: dict[_ThreadKey, _OpenTurn] = {}
        self._settled: dict[_ThreadKey, list[RequestContext]] = {}

    def open(
        self,
        channel: str,
        thread_ts: str,
        feed: TurnFeed,
        accept: Callable[[RequestContext], bool],
        render: Callable[[RequestContext], str],
    ) -> None:
        with self._lock:
            self._open[(channel, thread_ts)] = _OpenTurn(feed=feed, accept=accept, render=render)
            self._settled.pop((channel, thread_ts), None)

    def offer(self, ctx: RequestContext) -> bool:
        """Writes `ctx` into the turn running on its thread. False when no
        turn is open there, the turn does not take this kind of request, or
        it has stopped reading."""
        with self._lock:
            turn = self._open.get((ctx.channel, ctx.thread_ts))
        if turn is None or not turn.accept(ctx):
            return False
        # Recorded before the write: the echo can arrive, and close() can map
        # it, before offer() returns.
        with self._lock:
            turn.offered[ctx.ts] = ctx
        if turn.feed.offer(ctx.ts, turn.render(ctx)):
            return True
        with self._lock:
            turn.offered.pop(ctx.ts, None)
        return False

    def close(self, channel: str, thread_ts: str) -> list[RequestContext]:
        """Stops taking requests for this thread and returns the ones its
        turn took in, oldest first."""
        with self._lock:
            turn = self._open.pop((channel, thread_ts), None)
            if turn is None:
                return []
            taken = [turn.offered[tag] for tag in turn.feed.consumed]
            taken.sort(key=lambda c: float(c.ts))
            self._settled[(channel, thread_ts)] = taken
            return list(taken)

    def take_consumed(self, channel: str, thread_ts: str) -> list[RequestContext]:
        with self._lock:
            return self._settled.pop((channel, thread_ts), [])


__all__ = ["TurnInjection"]
