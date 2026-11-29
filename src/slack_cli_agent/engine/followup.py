"""The rest of an engine process that answered while its background tasks
were still running.

The CLI starts a turn of its own each time such a task ends; each of those
turns ends in a result this reads as one more answer to the same request.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .base import EngineResponse
    from .turn_feed import TurnFeed


class FollowupStream:
    def __init__(self, feed: TurnFeed, parse: Callable[[str], EngineResponse]) -> None:
        self._feed = feed
        self._parse = parse
        self.timed_out = False

    def next(self, timeout: float) -> EngineResponse | None:
        """The next answer, or None when the process ended with none left
        or `timeout` passed first (then `timed_out` is set)."""
        event, state = self._feed.wait_followup(timeout)
        if state == "timeout":
            self.timed_out = True
        if event is None:
            return None
        return self._parse(_as_output(event))

    @property
    def running(self) -> bool:
        return not self._feed.exited

    @property
    def background_running(self) -> int:
        return self._feed.background_running

    def on_exit(self, callback: Callable[[], None]) -> None:
        self._feed.on_exit(callback)

    def close(self) -> None:
        """Ends the process if it is still running."""
        self._feed.kill()


def _as_output(event: Mapping[str, Any]) -> str:
    # One result object is the shape `--output-format json` prints, which the
    # engine's parser already reads.
    return json.dumps(event, ensure_ascii=False)


__all__ = ["FollowupStream"]
