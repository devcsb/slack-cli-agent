"""답 뒤에도 살아 있는 엔진 세션: 같은 요청의 재실행은 바로 막고, 다른 요청은 끝날 때까지 기다린다.
후속 결과 게시는 워커 슬롯 밖의 스레드에서 돈다."""

from __future__ import annotations

import threading
import time
from pathlib import Path

from slack_cli_agent.auth.principal import TrustLevel
from slack_cli_agent.core.followup_turns import (
    CURRENT_REQUEST,
    SESSION_BUSY,
    DrainScope,
    FollowupDrains,
    GatedInvoker,
    LiveSessions,
)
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


def _as(owner: tuple[str, str] | None):
    CURRENT_REQUEST.set(owner)


def _in_thread(owner: tuple[str, str] | None, call) -> list:
    got: list = []

    def run() -> None:
        _as(owner)
        got.append(call())

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(5)
    return got


def test_살아_있는_세션을_같은_요청에서_다시_부르면_바로_실패로_돌려준다() -> None:
    live, inner, process = LiveSessions(), _Inner(), _Exit()
    _as(("C1", "1"))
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


def test_같은_요청이면_다른_스레드에서_불러도_바로_실패로_돌려준다() -> None:
    live, inner = LiveSessions(), _Inner()
    _as(("C1", "1"))
    live.hold(["s1"], _Exit())
    started = time.monotonic()
    got = _in_thread(("C1", "1"), lambda: GatedInvoker(inner, live, wait_sec=5).invoke(_request()))
    assert time.monotonic() - started < 1
    assert got[0].failure_reason == SESSION_BUSY


def test_같은_스레드라도_다른_요청이면_기다린다() -> None:
    live, inner = LiveSessions(), _Inner()
    _as(("C1", "1"))
    live.hold(["s1"], _Exit())
    _as(("C1", "2"))
    started = time.monotonic()
    response = GatedInvoker(inner, live, wait_sec=0.3).invoke(_request())
    assert time.monotonic() - started >= 0.3
    assert response.failure_reason == SESSION_BUSY


def test_닫은_뒤에는_기다리던_요청도_엔진을_띄우지_않는다() -> None:
    live, inner, process = LiveSessions(), _Inner(), _Exit()
    _as(("C1", "1"))
    live.hold(["s1"], process)
    got: list[EngineResponse] = []

    def other() -> None:
        _as(("C1", "2"))
        got.append(GatedInvoker(inner, live, wait_sec=5).invoke(_request()))

    thread = threading.Thread(target=other)
    thread.start()
    thread.join(0.2)
    live.close()
    process.end()
    thread.join(5)
    assert got[0].failure_reason == SESSION_BUSY
    assert inner.calls == []


def test_다른_요청은_세션이_끝날_때까지_기다렸다가_부른다() -> None:
    live, inner, process = LiveSessions(), _Inner(), _Exit()
    _as(("C1", "1"))
    live.hold(["s1"], process)
    got: list[EngineResponse] = []

    def call() -> None:
        _as(("C1", "2"))
        got.append(GatedInvoker(inner, live, wait_sec=5).invoke(_request()))

    other = threading.Thread(target=call)
    other.start()
    other.join(0.2)
    assert got == []
    process.end()
    other.join(5)
    assert got[0].ok and len(inner.calls) == 1


def test_다른_요청도_기한까지_안_끝나면_실패로_돌려준다() -> None:
    live, inner = LiveSessions(), _Inner()
    _as(("C1", "1"))
    live.hold(["s1"], _Exit())
    got = _in_thread(("C1", "2"), lambda: GatedInvoker(inner, live, wait_sec=0.1).invoke(_request()))
    assert got[0].failure_reason == SESSION_BUSY
    assert inner.calls == []


class Test후속_게시_스레드:
    def test_시작하면_바로_돌아오고_끝나면_목록에서_빠진다(self) -> None:
        drains = FollowupDrains(limit=2)
        release = threading.Event()
        owners: list = []

        def run() -> None:
            owners.append(CURRENT_REQUEST.get())
            release.wait(5)

        assert drains.start(("C1", "1"), DrainScope("C1", "1"), run, release.set)
        assert drains.busy_scopes() == (frozenset({"1"}), frozenset())
        release.set()
        assert drains.join(5)
        assert owners == [("C1", "1")]
        assert drains.busy_scopes() == (frozenset(), frozenset())

    def test_세션이_채널_단위면_채널을_통째로_비운다(self) -> None:
        drains = FollowupDrains(limit=2)
        release = threading.Event()
        assert drains.start(("D1", "1"), DrainScope("D1", None), lambda: release.wait(5), release.set)
        assert drains.busy_scopes() == (frozenset(), frozenset({"D1"}))
        release.set()
        drains.join(5)

    def test_상한을_넘으면_받지_않는다(self) -> None:
        drains = FollowupDrains(limit=1)
        release = threading.Event()
        assert drains.start(("C1", "1"), DrainScope("C1", "1"), lambda: release.wait(5), release.set)
        assert not drains.start(("C1", "2"), DrainScope("C1", "2"), lambda: None, lambda: None)
        release.set()
        drains.join(5)

    def test_모두_닫으면_프로세스를_끝내고_돌던_요청을_돌려준다(self) -> None:
        drains = FollowupDrains(limit=2)
        release = threading.Event()
        assert drains.start(("C1", "1"), DrainScope("C1", "1"), lambda: release.wait(5), release.set)
        started = time.monotonic()
        assert drains.close_all(5) == [("C1", "1")]
        assert time.monotonic() - started < 1
        assert drains.busy_scopes() == (frozenset(), frozenset())
        assert not drains.start(("C1", "2"), DrainScope("C1", "2"), lambda: None, lambda: None)


def test_세션이_바쁘다는_실패에는_새_세션으로_다시_하지_않는다() -> None:
    from slack_cli_agent.session.manager import NO_RETRY_REASONS

    assert SESSION_BUSY in NO_RETRY_REASONS
