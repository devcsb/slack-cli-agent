"""파이프라인이 첫 엔진 호출 동안만 그 스레드를 주입 등록부에 열고, 받아들인 말을 답의 기준으로 삼는다."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any, ClassVar

from test_pipeline import Fake늦은추가말, build_pipeline, make_ctx, ok_response

from slack_cli_agent.core.context import RequestContext
from slack_cli_agent.core.turn_injection import TurnInjection
from slack_cli_agent.engine.base import Engine, EngineRequest, EngineResponse
from slack_cli_agent.guard.base import GuardContext, GuardResult, OutputGuard
from slack_cli_agent.prompt.sections import MIDTURN_MESSAGE_TITLE

THREAD = "1700000001.000100"


def _later(ts: str, user: str = "U1", **extra: Any) -> RequestContext:
    return make_ctx(ts=ts, user=user, text="이것도 봐 줘", **extra)


class _Recorder(OutputGuard):
    name: ClassVar[str] = "recorder"

    def __init__(self) -> None:
        self.previous: list[str | None] = []

    def apply(self, body: str, ctx: GuardContext) -> GuardResult:
        self.previous.append(ctx.previous_body)
        return GuardResult(body=body, changed=False)


class _InjectingRunner:
    """Takes the feed the way the stream runner does, lets the injection
    offer `later` while the turn runs, and echoes it as taken in."""

    def __init__(self, injection: TurnInjection, later: list[RequestContext], response: EngineResponse) -> None:
        self.injection = injection
        self.later = later
        self.response = response
        self.calls: list[EngineRequest] = []
        self.offered: list[bool] = []
        self.lines: list[str] = []

    def run(self, engine: Engine, request: EngineRequest) -> EngineResponse:
        self.calls.append(request)
        feed = request.turn_feed
        if feed is None:
            return self.response
        feed.attach(request.prompt, self.lines.append, lambda: None)
        for message in self.later:
            accepted = self.injection.offer(message)
            self.offered.append(accepted)
            if accepted:
                text = json.loads(self.lines[-1])["message"]["content"][0]["text"]
                feed.on_line(json.dumps({"type": "user", "isReplay": True,
                                         "message": {"content": [{"type": "text", "text": text}]}}))
        return self.response


def _build(later: list[RequestContext], response: EngineResponse | None = None, **kwargs: Any):
    pipeline, parts = build_pipeline(responses=[], **kwargs)
    injection = TurnInjection()
    runner = _InjectingRunner(injection, later, response or ok_response("답"))
    pipeline._invoker._runner = runner
    pipeline._turn_injection = injection
    return pipeline, parts, injection, runner


def test_꺼져_있으면_창구를_붙이지_않는다() -> None:
    pipeline, _, _, runner = _build([])
    pipeline._turn_injection = None
    pipeline.handle(make_ctx())
    assert runner.calls[0].turn_feed is None


def test_같은_사람의_새_말을_표식과_함께_넘기고_워커가_가져갈_수_있다() -> None:
    pipeline, _, injection, runner = _build([_later("1700000005.000000")])
    outcome = pipeline.handle(make_ctx())
    assert outcome.ok
    assert runner.offered == [True]
    assert MIDTURN_MESSAGE_TITLE in runner.lines[-1]
    assert "이것도 봐 줘" in runner.lines[-1]
    assert [c.ts for c in injection.take_consumed("C1", THREAD)] == ["1700000005.000000"]


def test_다른_사람_봇_첨부는_넘기지_않는다() -> None:
    later = [
        _later("1700000005.000000", user="U2"),
        _later("1700000006.000000", from_bot=True),
        _later("1700000007.000000", files=({"id": "F1"},)),
    ]
    pipeline, _, _, runner = _build(later)
    pipeline.handle(make_ctx())
    assert runner.offered == [False, False, False]


def test_발송_전_재확인은_받아들인_말_뒤부터_본다() -> None:
    checker = Fake늦은추가말()
    pipeline, _, _, _ = _build([_later("1700000005.000000")], late_addendum=checker)
    pipeline.handle(make_ctx())
    assert checker.calls[0][2] == "1700000005.000000"


def test_다시_쓴_답이면_앞_답을_이전_답으로_가드에_넘긴다() -> None:
    recorder = _Recorder()
    response = replace(ok_response("다시 쓴 답"), superseded_body="앞 답")
    pipeline, parts, _, _ = _build([_later("1700000005.000000")], response=response, guards=[recorder])
    pipeline.handle(make_ctx())
    assert recorder.previous == ["앞 답"]
    assert parts["publisher"].posted[-1]["text"] == "다시 쓴 답"


def test_첫_호출이_끝나면_더_받지_않는다() -> None:
    pipeline, _, injection, _ = _build([])
    pipeline.handle(make_ctx())
    assert injection.offer(_later("1700000009.000000")) is False
