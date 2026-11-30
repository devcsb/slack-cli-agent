"""백그라운드 작업이 남은 채 나온 첫 답은 바로 올리고, 작업이 끝나 엔진이 이어 쓴 결과를 같은 스레드에 따로 올린다."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import replace
from typing import Any, ClassVar

from test_pipeline import build_pipeline, make_ctx, ok_response

from slack_cli_agent.config.settings import RuntimeSettings
from slack_cli_agent.core.followup_turns import CURRENT_REQUEST, FollowupPolicy
from slack_cli_agent.core.pipeline import NOTICE_FOLLOWUP_TIMEOUT
from slack_cli_agent.engine.base import Engine, EngineRequest, EngineResponse
from slack_cli_agent.engine.followup import FollowupStream
from slack_cli_agent.engine.turn_feed import TurnFeed
from slack_cli_agent.guard.base import GuardContext, GuardResult, OutputGuard, RerunRequest
from slack_cli_agent.guard.watch import WatchPromiseGuard
from slack_cli_agent.observability.audit import IncidentKind
from slack_cli_agent.prompt.sections import SILENT_MARK


def _notice(text: str) -> str:
    return json.dumps({"type": "result", "result": text, "origin": {"kind": "task-notification"}},
                      ensure_ascii=False)


def _parse(output: str) -> EngineResponse:
    return ok_response(json.loads(output)["result"])


class _BackgroundRunner:
    """Answers the first call with a process left running: the follow-up
    results in `later` are already waiting, and the process ends after them
    only when `ends` is set."""

    def __init__(self, first: str, later: list[str], ends: bool = True) -> None:
        self.first = first
        self.later = later
        self.ends = ends
        self.calls: list[EngineRequest] = []
        self.feeds: list[TurnFeed] = []

    def run(self, engine: Engine, request: EngineRequest) -> EngineResponse:
        self.calls.append(request)
        feed = request.turn_feed
        if feed is None:
            return ok_response("다시 쓴 답")
        self.feeds.append(feed)
        feed.attach(request.prompt, lambda _l: None, lambda: None)
        feed.hand_over(feed.mark_exited)
        for text in self.later:
            feed.on_line(_notice(text))
        if self.ends:
            feed.mark_exited()
        return replace(ok_response(self.first), followups=FollowupStream(feed, _parse))


def _build(runner: _BackgroundRunner, policy: FollowupPolicy | None = None, **kwargs: Any):
    pipeline, parts = build_pipeline(
        responses=[], followup=policy or FollowupPolicy(wait_sec=2.0, max_posts=3), **kwargs,
    )
    pipeline._invoker._inner._runner = runner
    return pipeline, parts


def _run(pipeline: Any) -> Any:
    """Handles one request and lets its follow-up thread finish."""
    outcome = pipeline.handle(make_ctx())
    assert pipeline._drains.join(5)
    return outcome


def _texts(parts: dict[str, Any]) -> list[str]:
    return [post["text"] for post in parts["publisher"].posted]


def _kinds(parts: dict[str, Any]) -> list[str]:
    return [entry["kind"] for entry in parts["audit"].incidents]


def test_첫_답을_올린_뒤_작업이_끝나_나온_결과를_이어서_올린다() -> None:
    runner = _BackgroundRunner("착수했습니다", ["작업 결과입니다"])
    pipeline, parts = _build(runner)
    outcome = _run(pipeline)
    assert outcome.ok
    assert runner.calls[0].turn_feed is not None and runner.calls[0].turn_feed.followup
    assert _texts(parts) == ["착수했습니다", "작업 결과입니다"]


def test_꺼져_있으면_창구를_붙이지_않는다() -> None:
    pipeline, parts = build_pipeline(responses=[ok_response("답")])
    pipeline.handle(make_ctx())
    assert parts["runner"].calls[0].turn_feed is None


class _AlwaysRerun(OutputGuard):
    name: ClassVar[str] = "always_rerun"

    def apply(self, body: str, ctx: GuardContext) -> GuardResult:
        if ctx.is_rewrite_retry:
            return GuardResult(body=body, changed=False)
        return GuardResult(body=body, changed=False, rerun=RerunRequest(
            reason="test", rewrite_prompt="다시 써", guard_name=self.name,
        ))


def test_프로세스가_살아_있는_동안_같은_세션_재실행은_엔진에_가지_않는다() -> None:
    runner = _BackgroundRunner("착수했습니다", ["작업 결과입니다"], ends=False)
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=2.0, max_posts=1), guards=[_AlwaysRerun()])
    _run(pipeline)
    assert len(runner.calls) == 1
    assert _texts(parts) == ["착수했습니다", "작업 결과입니다"]


def test_결과를_보고하겠다는_첫_답은_자르지_않는다() -> None:
    promise = "백그라운드로 확인 중입니다. 완료되면 결과와 함께 보고할게요."
    runner = _BackgroundRunner(promise, ["작업 결과입니다"])
    pipeline, parts = _build(runner, guards=[WatchPromiseGuard()])
    _run(pipeline)
    assert _texts(parts)[0] == promise
    assert IncidentKind.PROMISE_WITHOUT_WATCH.value not in _kinds(parts)


def test_기한까지_결과가_없으면_프로세스를_끝내고_안내를_올린다() -> None:
    runner = _BackgroundRunner("착수했습니다", [], ends=False)
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=0.1, max_posts=3))
    _run(pipeline)
    assert runner.feeds[0].exited
    assert _texts(parts) == ["착수했습니다", NOTICE_FOLLOWUP_TIMEOUT]
    assert IncidentKind.FOLLOWUP_TIMEOUT.value in _kinds(parts)


def test_게시_상한에_닿으면_프로세스를_끝낸다() -> None:
    runner = _BackgroundRunner("착수했습니다", ["첫 결과", "둘째 결과"], ends=False)
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=2.0, max_posts=1))
    _run(pipeline)
    assert _texts(parts) == ["착수했습니다", "첫 결과"]
    assert runner.feeds[0].exited


def test_침묵인_결과는_올리지_않는다() -> None:
    runner = _BackgroundRunner("착수했습니다", [SILENT_MARK])
    pipeline, parts = _build(runner)
    _run(pipeline)
    assert _texts(parts) == ["착수했습니다"]
    notes = [e for e in parts["audit"].incidents if e["kind"] == IncidentKind.FOLLOWUP_RESULT.value]
    assert [(e["posted"], e["reason"]) for e in notes] == [(False, "silent")]


class _BrokenPublisher:
    def __getattr__(self, name: str) -> Any:
        def fail(*_args: Any, **_kwargs: Any) -> Any:
            raise RuntimeError("게시 실패")
        return fail


def test_처리_중_예외가_나면_남은_프로세스를_끝낸다() -> None:
    runner = _BackgroundRunner("착수했습니다", [], ends=False)
    pipeline, _ = _build(runner, publisher=_BrokenPublisher())
    outcome = _run(pipeline)
    assert not outcome.ok
    assert runner.feeds[0].exited


def test_켜져_있으면_지침에_대기_한도를_분으로_넘긴다() -> None:
    runner = _BackgroundRunner("답", [])
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=1800.0, max_posts=3))
    _run(pipeline)
    assert {c.followup_wait_min for c in parts["composer"].contexts} == {30}


def test_꺼져_있으면_지침에_넘기지_않는다() -> None:
    pipeline, parts = build_pipeline(responses=[ok_response("답")])
    pipeline.handle(make_ctx())
    assert {c.followup_wait_min for c in parts["composer"].contexts} == {0}


def test_기본_대기_시간은_CLI_의_백그라운드_대기_상한보다_짧다() -> None:
    """After stdin closes the claude CLI waits on background tasks for at most
    CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS, 600000 by default. A longer wait here
    only sees the CLI stop the tasks first."""
    assert RuntimeSettings().followup_wait_sec < 600


def test_첫_답을_올리면_후속을_기다리지_않고_돌아온다() -> None:
    runner = _BackgroundRunner("착수했습니다", [], ends=False)
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=5.0, max_posts=3))
    started = time.monotonic()
    assert pipeline.handle(make_ctx()).ok
    assert time.monotonic() - started < 1
    assert _texts(parts) == ["착수했습니다"]
    assert pipeline.followup_busy_scopes() == (frozenset({make_ctx().thread_ts}), frozenset())
    runner.feeds[0].on_line(_notice("늦은 결과"))
    runner.feeds[0].mark_exited()
    assert pipeline._drains.join(5)
    assert _texts(parts) == ["착수했습니다", "늦은 결과"]
    assert pipeline.followup_busy_scopes() == (frozenset(), frozenset())


def test_닫으면_남은_프로세스를_끝내고_기록한다() -> None:
    runner = _BackgroundRunner("착수했습니다", [], ends=False)
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=5.0, max_posts=3))
    pipeline.handle(make_ctx())
    started = time.monotonic()
    pipeline.close_followups()
    assert time.monotonic() - started < 2
    assert runner.feeds[0].exited
    assert IncidentKind.FOLLOWUP_CLOSED.value in _kinds(parts)


def test_후속_스레드가_상한이면_첫_답에서_프로세스를_끝낸다() -> None:
    runner = _BackgroundRunner("착수했습니다", ["작업 결과입니다"], ends=False)
    pipeline, parts = _build(runner, FollowupPolicy(wait_sec=5.0, max_posts=3, max_live=0))
    assert pipeline.handle(make_ctx()).ok
    assert runner.feeds[0].exited
    assert _texts(parts) == ["착수했습니다"]
    assert IncidentKind.FOLLOWUP_REFUSED.value in _kinds(parts)


def test_꺼져_있으면_비울_스레드가_없다() -> None:
    pipeline, _ = build_pipeline(responses=[ok_response("답")])
    assert pipeline.followup_busy_scopes() == (frozenset(), frozenset())
    pipeline.close_followups()


def test_DM_은_채널_전체를_비운다() -> None:
    runner = _BackgroundRunner("착수했습니다", [], ends=False)
    pipeline, _ = _build(runner, FollowupPolicy(wait_sec=5.0, max_posts=3))
    pipeline.handle(make_ctx(channel="D0AAA"))
    try:
        assert pipeline.followup_busy_scopes() == (frozenset(), frozenset({"D0AAA"}))
    finally:
        pipeline.close_followups()


def test_닫는_중에_세션을_기다리던_요청은_엔진을_띄우지_않는다() -> None:
    runner = _BackgroundRunner("착수했습니다", [], ends=False)
    pipeline, _ = _build(runner, FollowupPolicy(wait_sec=5.0, max_posts=3))
    pipeline.handle(make_ctx())
    results: list[bool] = []

    def wait() -> None:
        CURRENT_REQUEST.set(("C1", "1700000009.000100"))
        results.append(pipeline._live_sessions.busy("sess-1", 5.0))

    waiter = threading.Thread(target=wait)
    waiter.start()
    time.sleep(0.2)
    pipeline.close_followups()
    waiter.join(5)
    assert results == [True]
