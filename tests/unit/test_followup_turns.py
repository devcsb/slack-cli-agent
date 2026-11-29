"""답 뒤에도 살아 있는 엔진 세션: 같은 처리 안의 재실행은 바로 막고, 다른 처리는 끝날 때까지 기다린다."""

from __future__ import annotations

import threading
import time
from pathlib import Path

from slack_cli_agent.auth.principal import TrustLevel
from slack_cli_agent.core.followup_turns import SESSION_BUSY, GatedInvoker, LiveSessions
from slack_cli_agent.engine.base import EngineRequest, EngineResponse
from slack_cli_agent.engine.runner import EngineInvoker
from slack_cli_agent.engine.tool_selection import ToolSelection


class _Inner(EngineInvoker):
    def __init__(self) -> None:
        self.calls: list[EngineRequest] = []

    def invoke(self, request, origin=None):  # type: ignore[override]
        self.calls.append(request)
        return EngineResponse(ok=True, body="답", session_id=request.session_id, model_actual=None,
                              elapsed=0.0, turns=1, usage=None)


def _request(session_id: str = "s1") -> EngineRequest:
    return EngineRequest(
        prompt="다시", system_prompt="", session_id=session_id, resume=True, model="m", effort="low",
        workdir=Path("/tmp"), tools=ToolSelection.allow(["Read"]), trust_level=TrustLevel.GENERAL,
    )


class _Exit:
    def __init__(self) -> None:
        self.callbacks: list = []

    def on_exit(self, callback) -> None:
        self.callbacks.append(callback)

    def end(self) -> None:
        for callback in self.callbacks:
            callback()


def test_살아_있는_세션을_같은_처리에서_다시_부르면_바로_실패로_돌려준다() -> None:
    live, inner, process = LiveSessions(), _Inner(), _Exit()
    live.hold(["s1"], process)
    started = time.monotonic()
    response = GatedInvoker(inner, live, wait_sec=5).invoke(_request())
    assert time.monotonic() - started < 1
    assert not response.ok and response.failure_reason == SESSION_BUSY
    assert inner.calls == []


def test_다른_세션은_그대로_부른다() -> None:
    live, inner = LiveSessions(), _Inner()
    live.hold(["s1"], _Exit())
    assert GatedInvoker(inner, live, wait_sec=5).invoke(_request("s2")).ok


def test_끝난_세션은_다시_부를_수_있다() -> None:
    live, inner, process = LiveSessions(), _Inner(), _Exit()
    live.hold(["s1"], process)
    process.end()
    assert GatedInvoker(inner, live, wait_sec=5).invoke(_request()).ok


def test_다른_처리는_세션이_끝날_때까지_기다렸다가_부른다() -> None:
    live, inner, process = LiveSessions(), _Inner(), _Exit()
    live.hold(["s1"], process)
    got: list[EngineResponse] = []
    other = threading.Thread(target=lambda: got.append(GatedInvoker(inner, live, wait_sec=5).invoke(_request())))
    other.start()
    other.join(0.2)
    assert got == []
    process.end()
    other.join(5)
    assert got[0].ok and len(inner.calls) == 1


def test_다른_처리도_기한까지_안_끝나면_실패로_돌려준다() -> None:
    live, inner = LiveSessions(), _Inner()
    live.hold(["s1"], _Exit())
    got: list[EngineResponse] = []
    other = threading.Thread(target=lambda: got.append(GatedInvoker(inner, live, wait_sec=0.1).invoke(_request())))
    other.start()
    other.join(5)
    assert got[0].failure_reason == SESSION_BUSY
    assert inner.calls == []
